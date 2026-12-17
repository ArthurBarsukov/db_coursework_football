"""Кеш досьє в Redis: адаптер (fakeredis), шар кешу, інтеграція з сайтом."""
import json
import threading
import time
import unittest
from datetime import datetime

import fakeredis
import mongomock

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.adapters.outbound.redis_adapter import RedisAdapter
from command_service.application.dossier_cache import DossierCache, Loaded
from command_service.application.services import AppearanceService
from command_service.dto import AppearanceDTO, SaveResult
from web_app import create_app


def make_store():
    return RedisAdapter(fakeredis.FakeRedis(decode_responses=True))


class BrokenRedis:
    """Клієнт, що завжди падає, ніби Redis вимкнено."""
    calls = 0

    def __getattr__(self, name):
        def fail(*a, **k):
            BrokenRedis.calls += 1
            raise ConnectionError("redis is down")
        return fail


class RedisAdapterTests(unittest.TestCase):
    def test_set_get_and_expiry_is_set(self):
        store = make_store()
        store.set_dossier(7, "l20o0", '{"a":1}', 15)
        self.assertEqual(store.get_dossier(7, "l20o0"), '{"a":1}')
        self.assertIsNone(store.get_dossier(7, "l20o20"))
        ttl = store._r.ttl("dossier:v1:7:l20o0")
        self.assertTrue(0 < ttl <= 15)

    def test_zero_ttl_is_not_stored(self):
        store = make_store()
        store.set_dossier(7, "v", "x", 0)
        self.assertIsNone(store.get_dossier(7, "v"))

    def test_invalidate_drops_every_variant_of_one_player(self):
        store = make_store()
        for v in ("l20o0", "l20o20"):
            store.set_dossier(7, v, "x", 30)
        store.set_dossier(8, "l20o0", "y", 30)
        self.assertEqual(store.invalidate_player(7), 2)
        self.assertIsNone(store.get_dossier(7, "l20o0"))
        self.assertEqual(store.get_dossier(8, "l20o0"), "y")

    def test_lock_is_exclusive_and_not_released_by_stranger(self):
        store = make_store()
        token = store.acquire_lock(1, "v")
        self.assertIsNotNone(token)
        self.assertIsNone(store.acquire_lock(1, "v"))
        store.release_lock(1, "v", "чужий-токен")
        self.assertIsNone(store.acquire_lock(1, "v"))
        store.release_lock(1, "v", token)
        self.assertIsNotNone(store.acquire_lock(1, "v"))

    def test_stats_and_clear(self):
        store = make_store()
        store.set_dossier(1, "v", "x", 30)
        store.record("hit"); store.record("hit"); store.record("miss")
        stats = store.stats()
        self.assertEqual((stats["up"], stats["hits"], stats["misses"], stats["keys"]), (True, 2, 1, 1))
        self.assertEqual(store.clear(), 2)          # ключ досьє й індекс гравця
        self.assertEqual(store.stats()["keys"], 0)

    def test_redis_down_never_raises_and_backs_off(self):
        BrokenRedis.calls = 0
        now = [0.0]
        store = RedisAdapter(BrokenRedis(), clock=lambda: now[0])
        self.assertIsNone(store.get_dossier(1, "v"))
        store.set_dossier(1, "v", "x", 15)
        self.assertEqual(store.acquire_lock(1, "v"), "redis-down")
        self.assertFalse(store.stats()["up"])
        first = BrokenRedis.calls
        for _ in range(20):                          # у паузу після збою Redis не чіпаємо
            store.get_dossier(1, "v")
        self.assertEqual(BrokenRedis.calls, first)
        now[0] = 10.0                                # пауза минула: пробуємо знову
        store.get_dossier(1, "v")
        self.assertGreater(BrokenRedis.calls, first)


class DossierCacheTests(unittest.TestCase):
    def cache(self, **kw):
        return DossierCache(make_store(), default_ttl=15, **kw)

    def test_second_request_is_served_from_cache(self):
        cache, calls = self.cache(), []
        loader = lambda: calls.append(1) or Loaded('{"x":1}', True)
        self.assertEqual(cache.get_or_load(1, "v", loader), ('{"x":1}', "miss"))
        self.assertEqual(cache.get_or_load(1, "v", loader), ('{"x":1}', "hit"))
        self.assertEqual(len(calls), 1)
        status = cache.status()
        self.assertEqual((status["hits"], status["misses"], status["hit_rate_pct"]), (1, 1, 50.0))

    def test_other_user_gets_cached_result_of_first_user(self):
        # той самий спільний Redis, два «користувачі» (два екземпляри кешу)
        store = make_store()
        first, second, calls = DossierCache(store, 15), DossierCache(store, 15), []
        loader = lambda: calls.append(1) or Loaded("data", True)
        first.get_or_load(5, "v", loader)
        self.assertEqual(second.get_or_load(5, "v", loader)[1], "hit")
        self.assertEqual(len(calls), 1)

    def test_different_variants_are_cached_separately(self):
        cache = self.cache()
        cache.get_or_load(1, "l20o0", lambda: Loaded("p0", True))
        self.assertEqual(cache.get_or_load(1, "l20o20", lambda: Loaded("p1", True)), ("p1", "miss"))

    def test_not_cacheable_result_is_not_stored(self):
        cache, calls = self.cache(), []
        loader = lambda: calls.append(1) or Loaded("partial", False)
        cache.get_or_load(1, "v", loader)
        cache.get_or_load(1, "v", loader)
        self.assertEqual(len(calls), 2)

    def test_zero_ttl_disables_cache_and_ttl_is_shared_and_clamped(self):
        store, calls = make_store(), []
        a, b = DossierCache(store, 15), DossierCache(store, 15)
        loader = lambda: calls.append(1) or Loaded("d", True)
        a.set_ttl(0)
        b._ttl_cache = (0.0, 15)                     # інший екземпляр бере TTL зі спільного Redis
        self.assertEqual(b.ttl(), 0)
        self.assertEqual(b.get_or_load(1, "v", loader)[1], "off")
        self.assertEqual(b.get_or_load(1, "v", loader)[1], "off")
        self.assertEqual(len(calls), 2)
        self.assertEqual(a.set_ttl(99999), 3600)
        self.assertEqual(a.set_ttl(-5), 0)

    def test_without_redis_cache_is_off(self):
        cache = DossierCache(None, 15)
        self.assertEqual(cache.get_or_load(1, "v", lambda: Loaded("d", True)), ("d", "off"))
        self.assertFalse(cache.status()["configured"])

    def test_redis_down_does_not_wait_and_serves_from_database(self):
        cache = DossierCache(RedisAdapter(BrokenRedis()), 15, lock_wait_sec=5.0)
        started = time.perf_counter()
        self.assertEqual(cache.get_or_load(1, "v", lambda: Loaded("db", True)), ("db", "off"))
        self.assertLess(time.perf_counter() - started, 1.0)

    def test_stampede_only_one_request_reaches_the_database(self):
        cache, calls, results = self.cache(lock_wait_sec=3.0, poll_sec=0.01), [], []

        def slow_loader():
            calls.append(1)
            time.sleep(0.3)
            return Loaded("db-result", True)

        def worker():
            results.append(cache.get_or_load(1, "v", slow_loader))

        threads = [threading.Thread(target=worker) for _ in range(10)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(len(calls), 1)
        self.assertEqual({r[0] for r in results}, {"db-result"})
        self.assertEqual(sorted(r[1] for r in results).count("miss"), 1)

    def test_waiter_loads_itself_if_lock_holder_never_finishes(self):
        cache = self.cache(lock_wait_sec=0.2, poll_sec=0.01)
        cache.store.acquire_lock(1, "v", ttl_ms=60000)           # «завислий» утримувач блокування
        self.assertEqual(cache.get_or_load(1, "v", lambda: Loaded("own", True)), ("own", "miss"))

    def test_invalidate_player(self):
        cache = self.cache()
        cache.get_or_load(1, "v", lambda: Loaded("old", True))
        self.assertEqual(cache.invalidate_player(1), 1)
        self.assertEqual(cache.get_or_load(1, "v", lambda: Loaded("new", True)), ("new", "miss"))


class AppearanceInvalidationTests(unittest.TestCase):
    def dto(self, app_id="a-1"):
        return AppearanceDTO(appearance_id=app_id, game_id=1, player_id=7, player_club_id=1,
                             competition_id="IT1", date=datetime(2025, 5, 10), goals=1, assists=0,
                             minutes_played=90, yellow_cards=0, red_cards=0)

    def setUp(self):
        # mongomock не вміє pipeline-оновлення ($sortArray), тож репозиторій підмінено простим подвійником
        class FakeRepository:
            def __init__(self):
                self.ids = set()

            def save_appearance(self, appearance):
                if appearance.appearance_id in self.ids:
                    return SaveResult.DUPLICATE
                self.ids.add(appearance.appearance_id)
                return SaveResult.SAVED

        self.repository = FakeRepository()
        self.seen = []
        self.service = AppearanceService(self.repository, on_saved=self.seen.append)

    def test_saved_appearance_triggers_invalidation_once(self):
        self.assertIs(self.service.record_appearance(self.dto()), SaveResult.SAVED)
        self.assertEqual(self.seen, [7])
        self.assertIs(self.service.record_appearance(self.dto()), SaveResult.DUPLICATE)
        self.assertEqual(self.seen, [7])                 # дубліката немає: кеш не чіпаємо

    def test_cache_failure_does_not_break_saved_write(self):
        def boom(_player_id):
            raise RuntimeError("cache down")
        service = AppearanceService(self.repository, on_saved=boom)
        self.assertIs(service.record_appearance(self.dto("a-2")), SaveResult.SAVED)
        self.assertIn("a-2", self.repository.ids)


class WebCacheTests(unittest.TestCase):
    def setUp(self):
        self.db = mongomock.MongoClient().football_scouting
        self.db.players.insert_many([
            {"player_id": i, "name": f"Player {i}", "position": "Attack", "total_matches": 1,
             "current_club_id": 398,
             "appearances": [{"appearance_id": str(i), "date": datetime(2025, 5, 10),
                              "competition_id": "IT1", "goals": 1}]} for i in (1, 2)])
        self.db.clubs.insert_one({"club_id": 398, "club_name": "Lazio"})
        self.db.competitions.insert_one({"competition_id": "IT1", "competition_name": "Serie A"})
        self.cache = DossierCache(make_store(), default_ttl=15)
        self.client = create_app(MongoAdapter(self.db), dossier_cache=self.cache).test_client()

    def test_miss_then_hit_with_identical_body(self):
        first = self.client.get("/api/players/1")
        second = self.client.get("/api/players/1")
        self.assertEqual((first.headers["X-Cache"], second.headers["X-Cache"]), ("MISS", "HIT"))
        self.assertEqual((first.json["cache"], second.json["cache"]), ("miss", "hit"))
        a, b = dict(first.json), dict(second.json)
        a.pop("cache"); b.pop("cache")
        self.assertEqual(a, b)
        self.assertEqual(second.json["data"]["club"]["club_name"], "Lazio")

    def test_database_change_is_not_visible_until_ttl_or_invalidation(self):
        self.client.get("/api/players/1")
        self.db.players.update_one({"player_id": 1}, {"$set": {"name": "Renamed"}})
        self.assertEqual(self.client.get("/api/players/1").json["data"]["name"], "Player 1")
        self.cache.invalidate_player(1)
        self.assertEqual(self.client.get("/api/players/1").json["data"]["name"], "Renamed")

    def test_other_page_and_other_player_are_separate_entries(self):
        self.client.get("/api/players/1")
        self.assertEqual(self.client.get("/api/players/1?appearances_offset=20").headers["X-Cache"], "MISS")
        self.assertEqual(self.client.get("/api/players/2").headers["X-Cache"], "MISS")

    def test_not_found_and_bad_params_are_not_cached(self):
        for _ in range(2):
            response = self.client.get("/api/players/999")
            self.assertEqual((response.status_code, response.headers["X-Cache"]), (404, "MISS"))
        self.assertEqual(self.client.get("/api/players/1?bogus=1").status_code, 400)

    def test_cache_api_status_ttl_clear_and_validation(self):
        self.client.get("/api/players/1"); self.client.get("/api/players/1")
        status = self.client.get("/api/cache").json["data"]
        self.assertEqual((status["configured"], status["up"], status["ttl"], status["hits"], status["misses"]),
                         (True, True, 15, 1, 1))
        self.assertEqual(self.client.post("/api/cache", json={"ttl": 5}).json["data"]["ttl"], 5)
        for bad in ({"ttl": "abc"}, {"ttl": -1}, {"ttl": 3601}, {"ttl": True}, {"ttl": 2.5}, {}):
            self.assertEqual(self.client.post("/api/cache", json=bad).status_code, 400, bad)
        self.assertEqual(self.client.post("/api/cache", json={"clear": True}).json["data"]["keys"], 0)
        self.client.post("/api/cache", json={"ttl": 0})
        self.assertEqual(self.client.get("/api/players/1").headers["X-Cache"], "OFF")
        self.client.post("/api/cache", json={"reset_stats": True})
        self.assertEqual(self.client.get("/api/cache").json["data"]["hits"], 0)

    def test_degraded_cluster_response_is_not_cached(self):
        live = mongomock.MongoClient().shard2RS
        live.players.insert_one({"player_id": 5, "name": "Live", "total_matches": 0, "appearances": []})
        member = lambda host, state: {"host": host, "state": state}
        shards = [
            {"name": "shard1RS", "healthy": False, "members": [member("s1a:27018", "UNREACHABLE"), member("s1b:27018", "UNREACHABLE")]},
            {"name": "shard2RS", "healthy": True, "members": [member("s2a:27018", "PRIMARY"), member("s2b:27018", "SECONDARY")]},
        ]
        client = create_app(MongoAdapter(self.db), dossier_cache=self.cache,
                            cluster_probe=lambda: {"mode": "sharded", "shards": shards},
                            shard_db_factory=lambda shard, hosts: live).test_client()
        for _ in range(2):                           # відповідь із живого шарда є, але вона неповна й у кеш не йде
            response = client.get("/api/players/5")
            self.assertEqual((response.status_code, response.headers["X-Cache"]), (200, "MISS"))
        self.assertEqual(self.cache.status()["keys"], 0)

    def test_without_redis_site_works_and_ttl_change_is_refused(self):
        client = create_app(MongoAdapter(self.db), dossier_cache=DossierCache(None)).test_client()
        response = client.get("/api/players/1")
        self.assertEqual((response.status_code, response.headers["X-Cache"]), (200, "OFF"))
        self.assertEqual(client.post("/api/cache", json={"ttl": 5}).status_code, 503)
        self.assertFalse(client.get("/api/cache").json["data"]["configured"])

    def test_cache_pages_and_journal(self):
        self.assertIn("cache-form", self.client.get("/cluster").text)
        self.client.get("/api/players/1"); self.client.get("/api/players/1")


if __name__ == "__main__":
    unittest.main()
