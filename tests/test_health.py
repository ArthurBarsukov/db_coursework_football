"""Зведення «Здоров'я»: статуси компонентів, що не працює й що працює, breaker, ендпоїнт /api/health."""
import unittest

import mongomock

from command_service import health
from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.application.dossier_cache import DossierCache
from command_service.circuit_breaker import CircuitBreaker
from command_service.traffic import EventLog
from web_app import create_app


def members(*states, prefix="n"):
    return [{"host": f"{prefix}{i}:27018", "state": s} for i, s in enumerate(states)]


P, S, U = "PRIMARY", "SECONDARY", "UNREACHABLE"


def shard(name, *states):
    return {"name": name, "docs": None, "members": members(*states, prefix=name)}


def by_key(report):
    return {c["key"]: c for c in report["components"]}


REDIS_OK = {"configured": True, "up": True, "ttl": 15, "hits": 8, "misses": 2, "hit_rate_pct": 80.0, "keys": 4, "used_memory": "1M"}
WRITER = {"running": True, "queue": 1, "queue_limit": 50, "failed": 0, "dropped_docs": 0,
          "retry": {"pending_docs": 0, "retried_docs": 0, "recovered_docs": 0, "oldest_wait_sec": None, "window_sec": 60, "limit_docs": 100000},
          "backpressure": {"events": 0, "wait_sec": 0}}


def build(shards, **kw):
    base = dict(cluster={"mode": "sharded", "shards": shards, "config_servers": members(P, S, S, prefix="c")},
                redis=REDIS_OK, elastic={"up": True, "index_exists": True, "docs": 50000},
                graph={"up": True, "players": 50000, "clubs": 900}, spark_ok=True, writer=WRITER)
    base.update(kw)
    return health.build(**base)


class ShardTests(unittest.TestCase):
    def test_healthy_shard(self):
        c = health.shard_card(shard("shard1RS", P, S, S))
        self.assertEqual(c["status"], "ok")
        self.assertIn(("Вузлів живих", "3 з 3"), [(d["label"], d["value"]) for d in c["details"]])

    def test_one_node_down_is_degraded_but_writable(self):
        c = health.shard_card(shard("shard1RS", P, S, U))
        self.assertEqual(c["status"], "degraded")
        details = {d["label"]: d["value"] for d in c["details"]}
        self.assertEqual((details["Вузлів живих"], details["Доступний для запису"]), ("2 з 3", "так"))

    def test_primary_down_with_majority_means_election(self):
        c = health.shard_card(shard("shard1RS", U, S, S))
        details = {d["label"]: d["value"] for d in c["details"]}
        self.assertEqual(c["status"], "degraded")
        self.assertEqual((details["Primary"], details["Вибори primary"], details["Доступний для запису"]), ("немає", "так, тривають", "ні"))
        self.assertIn("вибори", c["summary"])
        self.assertTrue(any("буфер" in line for line in c["impact"]))

    def test_no_majority_means_no_election_possible(self):
        c = health.shard_card(shard("shard1RS", U, U, S))
        details = {d["label"]: d["value"] for d in c["details"]}
        self.assertEqual(details["Вибори primary"], "ні")
        self.assertIn("вибори неможливі", c["summary"])

    def test_whole_shard_down(self):
        c = health.shard_card(shard("shard2RS", U, U, U))
        self.assertEqual(c["status"], "down")
        self.assertEqual(c["label"], "Вимкнено")
        self.assertTrue(c["impact"] and c["works"])


class ConfigTests(unittest.TestCase):
    def test_states(self):
        self.assertEqual(health.config_card(members(P, S, S))["status"], "ok")
        self.assertEqual(health.config_card(members(P, S, U))["status"], "degraded")
        self.assertEqual(health.config_card(members(U, U, S))["status"], "down")
        self.assertIsNone(health.config_card([]))


class ComponentTests(unittest.TestCase):
    def test_everything_ok(self):
        report = build([shard("shard1RS", P, S, S), shard("shard2RS", P, S, S), shard("shard3RS", P, S, S)])
        self.assertEqual(report["overall"]["status"], "ok")
        self.assertTrue(all(c["status"] == "ok" for c in report["components"]), [(c["key"], c["status"]) for c in report["components"]])
        self.assertTrue(all(f["status"] == "ok" for f in report["features"]))
        keys = list(by_key(report))
        self.assertEqual(keys[:1] + [k for k in keys if k.startswith("shard:")], ["mongos", "shard:shard1RS", "shard:shard2RS", "shard:shard3RS"])

    def test_redis_open_breaker_is_down_and_explains(self):
        breaker = CircuitBreaker("redis")
        for _ in range(3):
            breaker.record_failure(ConnectionError("refused"))
        report = build([shard("shard1RS", P, S, S)], redis={**REDIS_OK, "up": False}, redis_breaker=breaker.snapshot())
        card = by_key(report)["redis"]
        self.assertEqual((card["status"], card["breaker"]["state"], card["breaker"]["consecutive_failures"]), ("down", "open", 3))
        self.assertIn("breaker", card["summary"])
        self.assertEqual(card["breaker"]["last_error"], "ConnectionError")
        feats = {f["title"]: f for f in report["features"]}
        self.assertEqual(feats["Досьє гравця"]["status"], "degraded")
        self.assertEqual(feats["Пошук і каталог"]["status"], "ok")          # інше працює

    def test_redis_hit_rate_shown(self):
        card = by_key(build([shard("shard1RS", P, S, S)]))["redis"]
        self.assertIn(("Влучення в кеш, %", 80.0), [(d["label"], d["value"]) for d in card["details"]])

    def test_elasticsearch_states(self):
        for info, expected in (({"up": False, "index_exists": False, "docs": 0}, "down"),
                               ({"up": True, "index_exists": False, "docs": 0}, "degraded"),
                               ({"up": True, "index_exists": True, "docs": 5}, "ok")):
            with self.subTest(expected=expected):
                card = health.elastic_card(info, None)
                self.assertEqual(card["status"], expected)
        self.assertEqual(health.elastic_card(None, None)["status"], "unconfigured")
        down = build([shard("shard1RS", P, S, S)], elastic={"up": False, "index_exists": False, "docs": 0})
        feats = {f["title"]: f for f in down["features"]}
        self.assertEqual(feats["Пошук і каталог"]["status"], "degraded")
        self.assertIn("MongoDB", feats["Пошук і каталог"]["text"])           # пошук продовжує працювати

    def test_neo4j_states_and_counts(self):
        down = health.neo4j_card({"up": False}, {"state": "open"})
        self.assertEqual(down["status"], "down")
        self.assertTrue(any("аналог" in line for line in down["impact"]))
        ok = health.neo4j_card({"up": True, "players": 123, "clubs": 5}, {"state": "closed"})
        self.assertIn(("Гравців у графі", 123), [(d["label"], d["value"]) for d in ok["details"]])
        self.assertEqual(health.neo4j_card({"up": True, "players": 0}, None)["status"], "degraded")

    def test_spark(self):
        self.assertEqual(health.spark_card(True)["status"], "ok")
        self.assertEqual(health.spark_card(False, "timeout")["status"], "down")

    def test_dead_shard_keeps_search_working_with_remaining_data(self):
        report = build([shard("shard1RS", P, S, S), shard("shard2RS", U, U, U), shard("shard3RS", P, S, S)])
        feats = {f["title"]: f for f in report["features"]}
        self.assertEqual(report["overall"]["status"], "down")
        self.assertEqual(feats["Пошук і каталог"]["status"], "degraded")
        self.assertIn("shard2RS", feats["Пошук і каталог"]["text"])
        self.assertEqual(feats["Запис звітів"]["status"], "degraded")
        self.assertIn("буфері", feats["Запис звітів"]["text"])

    def test_election_marks_write_degraded(self):
        report = build([shard("shard1RS", U, S, S), shard("shard2RS", P, S, S)])
        feats = {f["title"]: f for f in report["features"]}
        self.assertEqual(feats["Запис звітів"]["status"], "degraded")
        self.assertEqual(feats["Пошук і каталог"]["status"], "ok")

    def test_mongos_down_cards(self):
        report = health.build(cluster=None, cluster_error="ServerSelectionTimeoutError", redis=REDIS_OK, spark_ok=True, writer=WRITER)
        self.assertEqual(by_key(report)["mongos"]["status"], "down")
        self.assertFalse([k for k in by_key(report) if k.startswith("shard:")])
        feats = {f["title"]: f for f in report["features"]}
        self.assertEqual((feats["Пошук і каталог"]["status"], feats["Запис звітів"]["status"]), ("down", "down"))

    def test_writer_card(self):
        pending = {**WRITER, "retry": {**WRITER["retry"], "pending_docs": 40, "oldest_wait_sec": 3.2}}
        self.assertEqual(health.writer_card(pending)["status"], "degraded")
        lost = {**WRITER, "failed": 7}
        self.assertEqual(health.writer_card(lost)["status"], "degraded")
        self.assertIn("7", health.writer_card(lost)["summary"])
        self.assertEqual(health.writer_card(WRITER)["status"], "ok")
        self.assertIsNone(health.writer_card(None))


class NodesTests(unittest.TestCase):
    def test_every_node_of_shard_and_config_is_listed_with_its_state(self):
        report = build([shard("shard1RS", P, S, U)], cluster={"mode": "sharded", "shards": [shard("shard1RS", P, S, U)],
                                                              "config_servers": members(U, S, S, prefix="cfg")})
        comps = by_key(report)
        self.assertEqual([n["state"] for n in comps["shard:shard1RS"]["nodes"]], [P, S, U])
        self.assertEqual([n["state"] for n in comps["config"]["nodes"]], [U, S, S])
        self.assertEqual(comps["config"]["status"], "degraded")            # один config-сервер вимкнено: 2 з 3

    def test_writer_card_shows_attempt_time(self):
        card = health.writer_card({**WRITER, "attempt_ms": 9800})
        self.assertIn(("Середня тривалість запису пакета, мс", 9800), [(d["label"], d["value"]) for d in card["details"]])


class HealthEndpointTests(unittest.TestCase):
    def make_client(self, cache=None, **kw):
        shards = [shard("shard1RS", P, S, S), shard("shard2RS", U, S, S)]
        app = create_app(MongoAdapter(mongomock.MongoClient().football_scouting),
                         cluster_probe=lambda: {"mode": "sharded", "shards": shards, "config_servers": members(P, S, S)},
                         dossier_cache=cache or DossierCache(None), spark_api_url="http://127.0.0.1:9", **kw)
        return app, app.test_client()

    def test_health_page_and_api(self):
        app, client = self.make_client()
        page = client.get("/health")
        self.assertEqual(page.status_code, 200)
        self.assertIn("health.js", page.text)
        body = client.get("/api/health").get_json()
        self.assertEqual(body["status"], "success")
        data = body["data"]
        comps = by_key(data)
        self.assertEqual(comps["shard:shard2RS"]["status"], "degraded")        # вибори
        self.assertEqual(comps["shard:shard1RS"]["status"], "ok")
        self.assertEqual(comps["config"]["status"], "ok")
        self.assertEqual(comps["redis"]["status"], "unconfigured")
        self.assertEqual(comps["spark"]["status"], "down")                     # порт 9 нічого не слухає
        self.assertIn("checked_at", data)
        self.assertIn("overall", data)

    def test_breaker_transitions_are_written_to_the_journal(self):
        class Store:
            breaker = CircuitBreaker("redis")

            def stats(self):
                return {"up": False}

            def get_ttl(self):
                return None

        store = Store()
        app, client = self.make_client(cache=DossierCache(store))
        for _ in range(3):
            store.breaker.record_failure(ConnectionError("down"))
        data = client.get("/api/health").get_json()["data"]
        card = by_key(data)["redis"]
        self.assertEqual(card["breaker"]["state"], "open")
        self.assertEqual(card["status"], "down")
        messages = [e["message"] for e in app.extensions["scouting_log"].handlers[0].entries]
        self.assertTrue(any("Circuit breaker «redis»" in m and "відкрито" in m and "збоїв поспіль: 3" in m for m in messages), messages)
        store.breaker.record_success()
        messages = [e["message"] for e in app.extensions["scouting_log"].handlers[0].entries]
        self.assertTrue(any("закрито" in m for m in messages) or store.breaker.snapshot()["state"] == "open")


if __name__ == "__main__":
    unittest.main()
