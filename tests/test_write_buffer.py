"""Буфер повторних спроб запису: що відбувається, коли шард або вся база тимчасово недоступні."""
import threading
import time
import unittest
import zlib

from pymongo.errors import AutoReconnect, BulkWriteError, NotPrimaryError, OperationFailure

from command_service import report_store as rs
from command_service.report_store import ReportStore, WriteFailed
from command_service.traffic import EventLog, PlayerPool, WriteGenerator

PLAYERS = [{"player_id": i, "name": f"Name{i}", "position": "Attack"} for i in range(1, 200)]


def shard_of(doc):
    return zlib.crc32(doc["_id"].encode()) % 3


class ShardedStore:
    """Три шарди. Документ іде на шард за хешем _id. Недоступний шард не приймає свої документи (як mongos
    з unordered insert: решту пакета приймають живі шарди), `mongos_down` ламає все."""

    def __init__(self, delay=0.0):
        self.docs, self.down, self.mongos_down, self.delay = {}, set(), False, delay
        self.lock = threading.Lock()
        self.attempts = []                 # скільки документів у кожній спробі

    def ensure(self):
        return "тест"

    def sample_players(self, size=3000):
        return PLAYERS

    def insert_many(self, docs, concern="majority"):
        if self.delay:
            time.sleep(self.delay)
        with self.lock:
            self.attempts.append(len(docs))
            if self.mongos_down:
                raise WriteFailed("mongos недоступний", retry_docs=list(docs), cause=ConnectionError("down"))
            inserted = dup = 0
            failed = []
            for d in docs:
                if shard_of(d) in self.down:
                    failed.append(d)
                elif d["_id"] in self.docs:
                    dup += 1
                else:
                    self.docs[d["_id"]] = d
                    inserted += 1
        if failed:
            raise WriteFailed("шард недоступний", inserted=inserted, duplicates=dup, retry_docs=failed,
                              cause=AutoReconnect("shard down"))
        return inserted, dup

    def on_down(self, docs):
        return sum(1 for d in docs if shard_of(d) in self.down)


def make(store, **kw):
    kw.setdefault("base_backoff_sec", 0.05)
    kw.setdefault("max_backoff_sec", 0.2)
    kw.setdefault("seed", 1)
    log = EventLog()
    return WriteGenerator(store, PlayerPool(store.sample_players), log, **kw), log


def until(predicate, timeout=8.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.02)
    return False


class ShardOutageTests(unittest.TestCase):
    def test_nothing_is_lost_when_a_shard_goes_down_and_comes_back(self):
        store = ShardedStore()
        gen, log = make(store, writers=2)
        store.down = {1}
        gen.start(300)
        self.assertTrue(until(lambda: gen.snapshot()["retry"]["pending_docs"] > 20))      # документи шарда 1 чекають у буфері
        snap = gen.snapshot()
        self.assertLess(gen.saved, gen.generated)
        self.assertEqual(snap["failed"], 0)
        store.down = set()                                                                 # шард повернувся
        self.assertTrue(until(lambda: gen.snapshot()["retry"]["pending_docs"] == 0))
        gen.stop(); gen.wait(5)
        self.assertEqual(gen.failed, 0)
        self.assertEqual(gen.saved, gen.generated)
        self.assertEqual(len(store.docs), gen.generated)               # у базі рівно стільки, скільки згенеровано
        self.assertGreater(gen.recovered, 0)
        self.assertEqual(gen.recovered, gen.retried_docs)              # кожен документ із буфера зрештою записано

    def test_only_documents_of_the_dead_shard_are_retried(self):
        store = ShardedStore()
        gen, _ = make(store, writers=1)
        store.down = {2}
        gen.start(200)
        time.sleep(0.8)
        store.down = set()
        self.assertTrue(until(lambda: gen.snapshot()["retry"]["pending_docs"] == 0))
        gen.stop(); gen.wait(5)
        share = gen.retried_docs / gen.generated
        self.assertTrue(0.1 < share < 0.6, share)                       # приблизно третина: решту прийняли живі шарди
        self.assertEqual(len(store.docs), gen.generated)

    def test_whole_database_outage_is_survived_without_loss(self):
        store = ShardedStore()
        gen, _ = make(store, writers=2)
        store.mongos_down = True
        gen.start(100)
        time.sleep(0.6)
        self.assertEqual(len(store.docs), 0)
        self.assertGreater(gen.snapshot()["retry"]["pending_docs"], 0)
        store.mongos_down = False
        self.assertTrue(until(lambda: gen.snapshot()["retry"]["pending_docs"] == 0))
        gen.stop(); gen.wait(5)
        self.assertEqual((gen.failed, len(store.docs)), (0, gen.generated))

    def test_documents_are_lost_only_after_the_retry_window_and_are_counted(self):
        store = ShardedStore()
        gen, log = make(store, writers=1, retry_window_sec=0.5)
        store.down = {0}
        gen.start(150)
        time.sleep(1.5)
        gen.stop(); gen.wait(5)
        self.assertGreater(gen.failed, 0)
        self.assertEqual(gen.saved + gen.failed, gen.generated)         # ні тихих втрат, ні подвійного обліку
        self.assertEqual(gen.saved, len(store.docs))
        self.assertTrue(any("не записано" in r["message"] for r in log.since(0)))

    def test_stop_during_outage_abandons_what_cannot_be_written_and_counts_it(self):
        store = ShardedStore()
        gen, _ = make(store, writers=1, drain_sec=0.4)
        store.down = {1}
        gen.start(200)
        time.sleep(0.5)
        gen.stop()
        gen.wait(5)
        self.assertFalse(gen.running)
        self.assertEqual(gen.saved + gen.failed, gen.generated)
        self.assertEqual(gen.snapshot()["retry"]["pending_docs"], 0)

    def test_stop_with_recovery_during_drain_writes_everything(self):
        store = ShardedStore()
        gen, _ = make(store, writers=1, drain_sec=5)
        store.down = {1}
        gen.start(100)
        time.sleep(0.4)
        gen.stop()
        store.down = set()
        gen.wait(6)
        self.assertEqual((gen.failed, len(store.docs)), (0, gen.generated))


class BackpressureTests(unittest.TestCase):
    def test_slow_database_slows_the_generator_instead_of_dropping(self):
        store = ShardedStore(delay=0.15)
        gen, log = make(store, writers=1, queue_limit=3)
        gen.start(2000)
        time.sleep(1.2)
        gen.stop(); gen.wait(8)
        snap = gen.snapshot()
        self.assertEqual((snap["dropped_batches"], snap["dropped_docs"], gen.failed), (0, 0, 0))
        self.assertGreater(snap["backpressure"]["events"], 0)
        self.assertGreater(snap["backpressure"]["wait_sec"], 0.2)
        self.assertEqual(gen.saved, len(store.docs))
        self.assertEqual(gen.saved, gen.generated)                      # усе згенероване дійшло до бази
        self.assertTrue(any("притримано" in r["message"] for r in log.since(0)))

    def test_generator_does_not_catch_up_in_a_burst_after_waiting(self):
        store = ShardedStore(delay=0.2)
        gen, _ = make(store, writers=1, queue_limit=2)
        gen.start(1000)
        time.sleep(1.5)
        gen.stop(); gen.wait(8)
        self.assertLess(gen.generated, 1000 * 1.5)                      # не більше за задану швидкість

    def test_full_retry_buffer_blocks_writers_and_throttles_instead_of_growing(self):
        store = ShardedStore()
        gen, _ = make(store, writers=2, retry_limit_docs=60, queue_limit=4)
        store.down = {1}
        gen.start(500)
        peak = 0
        for _ in range(30):
            time.sleep(0.03)
            peak = max(peak, gen._retry_docs)
        self.assertLessEqual(peak, 60)                                  # буфер не росте безмежно
        self.assertGreater(gen.snapshot()["backpressure"]["events"], 0)
        store.down = set()
        self.assertTrue(until(lambda: gen.snapshot()["retry"]["pending_docs"] == 0))
        gen.stop(); gen.wait(5)
        self.assertEqual((gen.failed, len(store.docs)), (0, gen.generated))


class SemanticsTests(unittest.TestCase):
    def test_ambiguous_failure_is_retried_and_duplicates_count_as_saved(self):
        """Запис дійшов до бази, а відповідь загубилась: повтор отримує дублікати, але документи не подвоюються."""
        class Ambiguous(ShardedStore):
            first = True

            def insert_many(self, docs, concern="majority"):
                if self.first:
                    self.first = False
                    with self.lock:
                        for d in docs:
                            self.docs[d["_id"]] = d
                    raise WriteFailed("відповідь загубилась", retry_docs=list(docs), cause=ConnectionError("x"))
                return super().insert_many(docs, concern)

        store = Ambiguous()
        gen, _ = make(store, writers=1)
        gen.start(100)
        time.sleep(0.5)
        gen.stop(); gen.wait(5)
        self.assertEqual(len(store.docs), gen.generated)
        self.assertEqual(gen.saved, gen.generated)                      # дублікати збережених теж «збережені»
        self.assertGreater(gen.duplicates, 0)
        self.assertEqual(gen.failed, 0)

    def test_permanent_rejection_is_not_retried(self):
        class Rejecting(ShardedStore):
            def insert_many(self, docs, concern="majority"):
                self.attempts.append(len(docs))
                raise WriteFailed("відхилено", lost_docs=len(docs), cause=OperationFailure("bad", 121))

        store = Rejecting()
        gen, log = make(store, writers=1)
        gen.start(50)
        time.sleep(0.5)
        gen.stop(); gen.wait(5)
        self.assertEqual(gen.failed, gen.generated)
        self.assertEqual(sum(store.attempts), gen.generated)            # кожен документ пробували рівно один раз
        self.assertEqual(gen.snapshot()["retry"]["retried_docs"], 0)

    def test_snapshot_reports_retry_metrics(self):
        store = ShardedStore()
        gen, _ = make(store, writers=1)
        store.down = {1}
        gen.start(100)
        self.assertTrue(until(lambda: gen.snapshot()["retry"]["pending_docs"] > 0))
        retry = gen.snapshot()["retry"]
        self.assertGreater(retry["retried_docs"], 0)
        self.assertIsNotNone(retry["oldest_wait_sec"] if retry["pending_docs"] else 0)
        self.assertEqual(gen.snapshot()["last_error"], "AutoReconnect")
        store.down = set()
        gen.stop(); gen.wait(8)


class ReportStoreClassificationTests(unittest.TestCase):
    """Як ReportStore розкладає помилки драйвера на «повторити» і «втрачено»."""

    def make_store(self, error):
        store = ReportStore(lambda: None)
        store._ready = True

        class Coll:
            def insert_many(self, docs, ordered=False):
                raise error

        store._collection = lambda concern: Coll()
        return store

    def docs(self, n=5):
        return [{"_id": str(i)} for i in range(n)]

    def test_partial_bulk_error_splits_duplicates_retry_and_lost(self):
        details = {"nInserted": 2, "writeErrors": [
            {"index": 0, "code": 11000, "errmsg": "dup"}, {"index": 1, "code": 6, "errmsg": "host unreachable"},
            {"index": 3, "code": 133, "errmsg": "no primary"}, {"index": 4, "code": 121, "errmsg": "validation"}]}
        store = self.make_store(BulkWriteError(details))
        with self.assertRaises(WriteFailed) as ctx:
            store.insert_many(self.docs())
        exc = ctx.exception
        self.assertEqual((exc.inserted, exc.duplicates, exc.lost_docs), (2, 1, 1))
        self.assertEqual([d["_id"] for d in exc.retry_docs], ["1", "3"])

    def test_only_duplicates_is_success(self):
        store = self.make_store(BulkWriteError({"nInserted": 3, "writeErrors": [
            {"index": 0, "code": 11000}, {"index": 1, "code": 11000}]}))
        self.assertEqual(store.insert_many(self.docs()), (3, 2))

    def test_connection_errors_retry_the_whole_batch(self):
        for error in (AutoReconnect("x"), NotPrimaryError("not primary"), OperationFailure("shutdown", 91),
                      OperationFailure("unknown transient", 50)):
            with self.subTest(error=type(error).__name__):
                with self.assertRaises(WriteFailed) as ctx:
                    self.make_store(error).insert_many(self.docs())
                self.assertEqual(len(ctx.exception.retry_docs), 5)
                self.assertEqual(ctx.exception.lost_docs, 0)

    def test_permanent_errors_are_not_retried(self):
        with self.assertRaises(WriteFailed) as ctx:
            self.make_store(OperationFailure("doc validation failed", 121)).insert_many(self.docs())
        self.assertEqual((ctx.exception.lost_docs, ctx.exception.retry_docs), (5, None))

    def test_driver_timeouts_cover_an_election(self):
        self.assertGreater(rs.SERVER_SELECTION_TIMEOUT_MS, 12000)          # вибори primary тривають ~10-12 с


if __name__ == "__main__":
    unittest.main()
