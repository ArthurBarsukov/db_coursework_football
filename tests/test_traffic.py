"""Навантаження: генератор запису, демон читання, сховище звітів і вкладка «Навантаження»."""
import threading
import time
import unittest
from collections import Counter
from datetime import datetime

import fakeredis
import mongomock

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.adapters.outbound.redis_adapter import RedisAdapter
from command_service.application.dossier_cache import DossierCache
from command_service.report_store import COLLECTION, ReportStore
from command_service.traffic import (
    EventLog, PlayerPool, QueryMaker, ReadDaemon, ReportFactory, TrafficError, TrafficHub, WriteGenerator,
    percentile, validate_rate,
)
from web_app import create_app

def _word(i):
    return "".join(chr(97 + (i // 26 ** k) % 26) for k in range(4))


PLAYERS = [{"player_id": i, "name": f"{_word(i).title()}son {_word(i + 7).title()}ov", "position": "Attack", "citizenship": "Spain" if i % 2 else "Brazil"}
           for i in range(1, 400)]


class FakeStore:
    """Підставна база: рахує вставлене, вміє затримуватись і падати."""

    def __init__(self, delay=0.0, fail_first=0, always_fail=False):
        self.docs, self.delay, self.fail_first, self.always_fail = {}, delay, fail_first, always_fail
        self.calls, self.cleared, self._lock = 0, 0, threading.Lock()

    def ensure(self):
        return "тестова колекція"

    def insert_many(self, docs, concern="majority"):
        with self._lock:
            self.calls += 1
            n = self.calls
        if self.delay:
            time.sleep(self.delay)
        if self.always_fail or n <= self.fail_first:
            raise ConnectionError("shard down")
        inserted = dup = 0
        with self._lock:
            for d in docs:
                if d["_id"] in self.docs:
                    dup += 1
                else:
                    self.docs[d["_id"]] = d
                    inserted += 1
        return inserted, dup

    def count(self):
        return len(self.docs)

    def clear(self):
        self.docs.clear()
        self.cleared += 1

    def sample_players(self, size=3000):
        return PLAYERS


class FakeRequester:
    def __init__(self, ms=4.0, status=200, cache="HIT", delay=0.0):   # сайт віддає X-Cache великими літерами
        self.ms, self.status, self.cache, self.delay = ms, status, cache, delay
        self.paths, self._lock = [], threading.Lock()

    def __call__(self, path):
        with self._lock:
            self.paths.append(path)
        if self.delay:
            time.sleep(self.delay)
        return self.status, self.cache if "/api/players/" in path.split("?")[0] else None, self.ms


def until(predicate, timeout=8.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.05)
    return False


class RateValidationTests(unittest.TestCase):
    def test_accepts_numbers_and_numeric_strings(self):
        self.assertEqual(validate_rate(100, 10, 5000), 100)
        self.assertEqual(validate_rate("250", 10, 5000), 250)
        self.assertEqual(validate_rate(10.0, 10, 5000), 10)

    def test_rejects_bad_values_and_names_the_field(self):
        for bad in (None, True, "abc", 9, 5001, 1.5, [], {}, ""):
            with self.assertRaises(TrafficError, msg=repr(bad)) as ctx:
                validate_rate(bad, 10, 5000)
            self.assertEqual(ctx.exception.field, "rate")

    def test_percentile(self):
        data = list(range(1, 101))
        self.assertEqual((percentile(data, 50), percentile(data, 95), percentile(data, 100)), (50, 95, 100))
        self.assertIsNone(percentile([], 95))


class FactoryTests(unittest.TestCase):
    def test_documents_have_unique_ids_and_expected_fields(self):
        batch = ReportFactory(PLAYERS, seed=1).make(500)
        self.assertEqual(len({d["_id"] for d in batch}), 500)
        d = batch[0]
        self.assertEqual({"_id", "player_id", "player_name", "position", "scout", "rating", "potential", "summary",
                          "tags", "created_at", "seq"}, set(d))
        self.assertTrue(all(1 <= x["rating"] <= 10 and x["rating"] <= x["potential"] <= 10 for x in batch))
        self.assertTrue({x["player_id"] for x in batch} <= {p["player_id"] for p in PLAYERS})


class WriteGeneratorTests(unittest.TestCase):
    def make(self, store, **kw):
        log = EventLog()
        return WriteGenerator(store, PlayerPool(store.sample_players), log, **kw), log

    def test_rate_is_close_to_target_and_everything_is_saved(self):
        store = FakeStore()
        gen, _ = self.make(store, seed=1)
        gen.start(400, "majority")
        time.sleep(2.0)
        gen.stop(); gen.wait()
        self.assertTrue(600 <= gen.generated <= 1000, gen.generated)          # 400/с × 2 с ± планувальник
        self.assertEqual(gen.saved, len(store.docs))
        self.assertEqual(gen.saved + gen.dropped_docs + gen.failed, gen.generated)   # нічого не зникає непомітно
        self.assertFalse(gen.running)

    def test_rate_can_be_changed_on_the_fly(self):
        store = FakeStore()
        gen, log = self.make(store)
        gen.start(50)
        time.sleep(1.0)
        first = gen.generated
        gen.set_rate(1000)
        time.sleep(1.0)
        gen.stop(); gen.wait()
        self.assertLess(first, 120)
        self.assertGreater(gen.generated - first, 600)
        self.assertTrue(any("змінено" in r["message"] for r in log.since(0)))

    def test_full_queue_drops_batches_and_counts_them(self):
        store = FakeStore(delay=0.3)
        gen, log = self.make(store, writers=1, queue_limit=3, drop_when_full=True)
        gen.start(2000)
        time.sleep(1.5)
        gen.stop(); gen.wait(8)
        self.assertGreater(gen.dropped_batches, 5)
        self.assertGreater(gen.dropped_docs, 0)
        self.assertEqual(gen.saved + gen.dropped_docs + gen.failed, gen.generated)
        self.assertTrue(any(r["level"] == "WARNING" for r in log.since(0)))

    def test_failed_batches_are_retried_and_not_duplicated(self):
        store = FakeStore(fail_first=2)
        gen, _ = self.make(store, writers=1)
        gen.start(100)
        time.sleep(1.0)
        gen.stop(); gen.wait()
        self.assertGreaterEqual(gen.errors, 2)
        self.assertEqual(gen.failed, 0)                                       # повтор вдався
        self.assertEqual(gen.saved, len(store.docs))
        self.assertEqual(gen.duplicates, 0)

    def test_permanent_failure_is_reported_as_failed_documents(self):
        store = FakeStore(always_fail=True)
        gen, log = self.make(store, writers=1, retry_window_sec=0.6, max_backoff_sec=0.2)
        gen.start(100)
        time.sleep(1.8)
        gen.stop(); gen.wait()
        self.assertEqual(gen.saved, 0)
        self.assertGreater(gen.failed, 0)
        self.assertEqual(gen.last_error if hasattr(gen, "last_error") else gen.snapshot()["last_error"], "ConnectionError")
        self.assertTrue(any(r["level"] == "ERROR" for r in log.since(0)))

    def test_retrying_same_batch_is_idempotent(self):
        store = FakeStore()
        batch = ReportFactory(PLAYERS, seed=2).make(20)
        self.assertEqual(store.insert_many(batch), (20, 0))
        self.assertEqual(store.insert_many(batch), (0, 20))
        self.assertEqual(len(store.docs), 20)

    def test_start_while_running_only_changes_rate(self):
        gen, _ = self.make(FakeStore())
        gen.start(20)
        threads = list(gen._threads)
        gen.start(30)
        self.assertEqual(gen._threads, threads)
        self.assertEqual(gen.snapshot()["rate"], 30)
        gen.stop(); gen.wait()

    def test_no_players_stops_with_error(self):
        store = FakeStore()
        store.sample_players = lambda size=3000: []
        gen, log = self.make(store)
        gen.start(50)
        self.assertTrue(until(lambda: any(r["level"] == "ERROR" for r in log.since(0))))
        gen.wait(3)


class QueryMakerTests(unittest.TestCase):
    def test_mix_is_40_40_20_and_repeats_stay_within_20_percent(self):
        big = [{"player_id": i, "name": f"{_word(i).title()}son {_word(i + 9000).title()}ov", "citizenship": "Spain"}
               for i in range(1, 6001)]
        maker = QueryMaker(big, seed=3)
        paths, repeats = [], 0
        for _ in range(4000):
            path, repeat = maker.next()
            paths.append(path)
            repeats += repeat
        kinds = Counter("id" if p.startswith("/api/players/") else "name" if "name=" in p else "filter" for p in paths)
        self.assertAlmostEqual(kinds["id"] / 4000, 0.4, delta=0.08)
        self.assertAlmostEqual(kinds["name"] / 4000, 0.4, delta=0.08)
        self.assertAlmostEqual(kinds["filter"] / 4000, 0.2, delta=0.08)
        self.assertLessEqual(repeats / 4000, 0.22)
        self.assertGreater(repeats / 4000, 0.08)

    def test_paths_use_only_parameters_the_site_accepts(self):
        allowed = {"name", "position", "citizenship", "min_market_value_eur", "limit", "offset"}
        maker = QueryMaker(PLAYERS, seed=4)
        for _ in range(500):
            path, _ = maker.next()
            if "?" in path and not path.startswith("/api/players/"):
                query = path.split("?", 1)[1]
                self.assertTrue({kv.split("=")[0] for kv in query.split("&")} <= allowed, path)


class ReadDaemonTests(unittest.TestCase):
    def make(self, requester, **kw):
        log = EventLog()
        return ReadDaemon(PlayerPool(lambda: PLAYERS), log, workers=8, seed=5, **kw), log

    def test_rate_stats_and_cache_ratio(self):
        daemon, _ = self.make(None)
        requester = FakeRequester(ms=7.0)
        daemon.start(100, requester)
        time.sleep(2.0)
        daemon.stop(); daemon.wait()
        snap = daemon.snapshot()
        self.assertTrue(120 <= snap["requests"] <= 260, snap["requests"])
        self.assertEqual((snap["errors"], snap["dropped"]), (0, 0))
        self.assertEqual((snap["avg_ms"], snap["p95_ms"]), (7.0, 7.0))
        self.assertEqual(snap["cache_hit_pct"], 100)
        self.assertLessEqual(snap["repeat_pct"], 30)

    def test_errors_are_counted_and_logged(self):
        daemon, log = self.make(None)
        daemon.start(60, FakeRequester(status=503))
        time.sleep(1.0)
        daemon.stop(); daemon.wait()
        snap = daemon.snapshot()
        self.assertGreater(snap["errors"], 20)
        self.assertEqual(snap["ok"], 0)
        self.assertEqual(snap["codes"], {"503": snap["requests"]})
        self.assertTrue(any("HTTP 503" in r["message"] for r in log.since(0)))

    def test_saturation_drops_requests(self):
        daemon = ReadDaemon(PlayerPool(lambda: PLAYERS), EventLog(), workers=1, seed=6)
        daemon.start(500, FakeRequester(delay=0.05))
        time.sleep(1.5)
        daemon.stop(); daemon.wait(5)
        self.assertGreater(daemon.snapshot()["dropped"], 100)


class HubTests(unittest.TestCase):
    def test_timeline_and_clear(self):
        store = FakeStore()
        hub = TrafficHub(store, players_loader=store.sample_players, read_workers=4)
        hub.set_write(True, 300, "majority")
        hub.set_read(True, 40, FakeRequester())
        self.assertTrue(until(lambda: len(hub.status()["timeline"]) >= 2, 6))
        status = hub.status()
        self.assertTrue(status["write"]["running"] and status["read"]["running"])
        self.assertGreater(status["timeline"][-1]["write"], 100)
        with self.assertRaises(RuntimeError):
            hub.clear()                                                       # під час роботи не очищаємо
        hub.stop_all()
        hub.writer.wait(); hub.reader.wait()
        hub.clear()
        self.assertEqual((store.cleared, len(store.docs)), (1, 0))
        self.assertEqual(hub.status()["write"]["saved"], 0)
        self.assertEqual(hub.status()["timeline"], [])

    def test_database_down_refuses_to_start_writing(self):
        class Down(FakeStore):
            def ensure(self):
                raise ConnectionError("no db")
        hub = TrafficHub(Down(), players_loader=PLAYERS.copy)
        with self.assertRaises(TrafficError):
            hub.set_write(True, 100, "majority")
        self.assertFalse(hub.writer.running)


class ReportStoreTests(unittest.TestCase):
    def setUp(self):
        self.db = mongomock.MongoClient().football_scouting
        self.db.players.insert_many([dict(p) for p in PLAYERS])
        self.store = ReportStore(lambda: self.db)

    def test_insert_duplicates_clear_and_sample(self):
        self.assertIn("без шардингу", self.store.ensure())
        batch = ReportFactory(PLAYERS, seed=7).make(30)
        self.assertEqual(self.store.insert_many(batch), (30, 0))
        self.assertEqual(self.store.insert_many(batch), (0, 30))             # повтор не множить документи
        self.assertEqual(self.db[COLLECTION].count_documents({}), 30)
        sample = self.store.sample_players(50)
        self.assertEqual(len(sample), 50)
        self.assertTrue({"player_id", "name"} <= set(sample[0]))
        self.store.clear()
        self.assertEqual(self.db[COLLECTION].count_documents({}), 0)
        self.assertEqual(self.store.insert_many(batch[:5], "1"), (5, 0))      # після очищення працює далі


class WebTests(unittest.TestCase):
    def setUp(self):
        self.db = mongomock.MongoClient().football_scouting
        self.db.players.insert_many([
            {"player_id": i, "name": f"Player {i}", "position": "Attack", "total_matches": 1,
             "appearances": [{"appearance_id": str(i), "date": datetime(2025, 5, 10), "competition_id": "IT1"}]}
            for i in (1, 2)])
        self.store = FakeStore()
        self.hub = TrafficHub(self.store, players_loader=self.store.sample_players, read_workers=4)
        self.hub.reader_requester = FakeRequester()
        self.app = create_app(MongoAdapter(self.db), traffic=self.hub,
                              dossier_cache=DossierCache(RedisAdapter(fakeredis.FakeRedis(decode_responses=True))))
        self.client = self.app.test_client()

    def tearDown(self):
        self.hub.stop_all()
        self.hub.writer.wait(); self.hub.reader.wait()

    def test_tab_order_and_pages(self):
        html = self.client.get("/load").text
        order = [html.index(f">{name}</a>") for name in ("Каталог", "Spark", "Панель", "Кластер", "Здоров&#39;я", "Навантаження", "Журнал подій")]
        self.assertEqual(order, sorted(order))
        self.assertEqual(html.count('class="tab-sep"'), 1)
        self.assertEqual(html.count('data-group="tech"'), 5)
        self.assertLess(html.index(">Spark</a>"), html.index('class="tab-sep"'))
        self.assertLess(html.index('class="tab-sep"'), html.index(">Панель</a>"))
        for marker in ("write-slider", "read-slider", "clear-btn", "tWriteNow", "chart", "tRecovered", "tHold"):
            self.assertIn(marker, html)
        self.assertEqual(self.client.get("/dashboard").status_code, 200)

    def test_validation(self):
        bad = [("write", {"running": True, "rate": 5}, "rate"), ("write", {"running": True, "rate": 5001}, "rate"),
               ("write", {"running": "yes", "rate": 100}, "running"), ("write", {"running": True, "rate": 100, "write_concern": "0"}, "write_concern"),
               ("read", {"running": True, "rate": 501}, "rate"), ("read", {"running": True, "rate": 0}, "rate"),
               ("read", {"rate": 10}, "running")]
        for kind, payload, field in bad:
            r = self.client.post(f"/api/load/{kind}", json=payload)
            self.assertEqual((r.status_code, r.json["field"]), (400, field), payload)
        self.assertEqual(self.client.post("/api/load/write", data="не json").status_code, 400)

    def test_write_start_change_rate_stop(self):
        r = self.client.post("/api/load/write", json={"running": True, "rate": 200, "write_concern": "1"})
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json["data"]["write"]["running"])
        self.assertTrue(until(lambda: self.store.docs, 5))
        self.client.post("/api/load/write", json={"running": True, "rate": 900})
        self.assertEqual(self.client.get("/api/load/status").json["data"]["write"]["rate"], 900)
        self.client.post("/api/load/write", json={"running": False, "rate": 900})
        self.hub.writer.wait()
        data = self.client.get("/api/load/status").json["data"]
        self.assertFalse(data["write"]["running"])
        self.assertEqual(data["write"]["saved"], len(self.store.docs))
        self.assertEqual(data["in_collection"], len(self.store.docs))

    def test_read_start_stop(self):
        self.client.post("/api/load/read", json={"running": True, "rate": 50})
        self.assertTrue(until(lambda: self.hub.reader.snapshot()["requests"] > 20, 5))
        self.client.post("/api/load/read", json={"running": False, "rate": 50})
        self.hub.reader.wait()
        self.assertFalse(self.client.get("/api/load/status").json["data"]["read"]["running"])

    def test_clear_refused_while_running_and_works_after(self):
        self.client.post("/api/load/write", json={"running": True, "rate": 100})
        self.assertTrue(until(lambda: self.store.docs, 5))
        self.assertEqual(self.client.post("/api/load/clear").status_code, 409)
        self.client.post("/api/load/stop")
        self.hub.writer.wait()
        r = self.client.post("/api/load/clear")
        self.assertEqual((r.status_code, len(self.store.docs)), (200, 0))
        self.assertEqual(r.json["data"]["write"]["saved"], 0)

    def test_log_is_incremental(self):
        self.client.post("/api/load/write", json={"running": True, "rate": 50})
        first = self.client.get("/api/load/status").json["data"]
        self.assertTrue(any("Запис запущено" in row["message"] for row in first["log"]))
        again = self.client.get(f"/api/load/status?since={first['log_last']}").json["data"]
        self.assertEqual(again["log"], [])

    def test_load_requests_are_not_in_event_journal(self):
        journal = self.app.extensions["scouting_log"].handlers[0]
        before = len(journal.entries)
        for _ in range(5):
            self.client.get("/api/players/1", headers={"X-Load-Test": "1"})
        self.assertEqual(len(journal.entries), before)

    def test_unavailable_without_database(self):
        app = create_app(MongoAdapter(self.db))
        self.assertEqual(app.test_client().get("/api/load/status").status_code, 503)


if __name__ == "__main__":
    unittest.main()
