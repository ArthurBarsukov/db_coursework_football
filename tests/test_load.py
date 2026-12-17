"""Тест навантаження: налаштування, рушій (з підставним запитувачем) і сторінки сайту."""
import threading
import time
import unittest
from datetime import datetime

import fakeredis
import mongomock

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.adapters.outbound.redis_adapter import RedisAdapter
from command_service.application.dossier_cache import DossierCache
from command_service.load_test import (
    LoadRunner, LoadSettings, LoadValidationError, percentile,
)
from web_app import create_app


class FakeRequester:
    def __init__(self, ms=5.0, status=200, cache="HIT", delay=0.0, fail_every=0):
        self.ms, self.status, self.cache, self.delay, self.fail_every = ms, status, cache, delay, fail_every
        self.calls, self.paths, self._lock = 0, [], threading.Lock()

    def __call__(self, path):
        with self._lock:
            self.calls += 1
            n = self.calls
            self.paths.append(path)
        if self.delay:
            time.sleep(self.delay)
        status = 500 if self.fail_every and n % self.fail_every == 0 else self.status
        return status, self.cache, self.ms


POOL = lambda _requester: {"ids": list(range(1, 60)), "countries": ["Brazil", "Spain"]}


def run_to_end(runner, settings, timeout=30):
    runner.start(settings)
    runner.wait(timeout)
    return runner.status()


class SettingsTests(unittest.TestCase):
    def test_defaults_and_string_numbers(self):
        s = LoadSettings.from_payload({"rps": "120", "duration": "10"})
        self.assertEqual((s.scenario, s.mode, s.rps, s.duration, s.hot_ratio), ("dossier", "constant", 120, 10, 80))

    def test_invalid_values_name_the_field(self):
        bad = [({"rps": 0}, "rps"), ({"rps": 2001}, "rps"), ({"rps": "abc"}, "rps"), ({"rps": True}, "rps"),
               ({"rps": 1.5}, "rps"), ({"duration": 2}, "duration"), ({"duration": 601}, "duration"),
               ({"scenario": "drop"}, "scenario"), ({"mode": "chaos"}, "mode"), ({"workers": 129}, "workers"),
               ({"hot_ratio": 101}, "hot_ratio"), ({"mode": "ramp"}, "end_rps"),
               ({"mode": "ramp", "end_rps": 100, "steps": 1}, "steps")]
        for payload, field in bad:
            with self.assertRaises(LoadValidationError, msg=payload) as ctx:
                LoadSettings.from_payload(payload)
            self.assertEqual(ctx.exception.field, field, payload)

    def test_rate_at_constant_and_ramp(self):
        constant = LoadSettings(rps=70, duration=10)
        self.assertEqual({constant.rate_at(t) for t in (0, 5, 9.9)}, {70.0})
        ramp = LoadSettings(mode="ramp", rps=100, end_rps=500, steps=5, duration=50)
        self.assertEqual([ramp.rate_at(t) for t in (0, 9.9, 10, 25, 49.9)], [100, 100, 200, 300, 500])
        down = LoadSettings(mode="ramp", rps=300, end_rps=100, steps=3, duration=30)
        self.assertEqual([down.rate_at(t) for t in (0, 10, 20)], [300, 200, 100])

    def test_worker_count_auto_and_manual(self):
        self.assertEqual(LoadSettings(rps=10).worker_count(), 4)
        self.assertEqual(LoadSettings(rps=400).worker_count(), 50)
        self.assertEqual(LoadSettings(rps=2000).worker_count(), 64)
        self.assertEqual(LoadSettings(rps=10, workers=7).worker_count(), 7)

    def test_percentile(self):
        data = list(range(1, 101))
        self.assertEqual((percentile(data, 50), percentile(data, 95), percentile(data, 99), percentile(data, 100)),
                         (50, 95, 99, 100))
        self.assertIsNone(percentile([], 50))


class RunnerTests(unittest.TestCase):
    def runner(self, requester, **kw):
        return LoadRunner(requester, POOL, **kw)

    def test_constant_rate_is_close_to_target_and_summary_is_filled(self):
        requester = FakeRequester(ms=5)
        d = run_to_end(self.runner(requester), LoadSettings(rps=60, duration=2))
        self.assertEqual(d["state"], "finished")
        self.assertTrue(80 <= requester.calls <= 160, requester.calls)         # 60/с × 2 с = 120 ± похибка планувальника
        self.assertEqual(len(d["timeline"]), 2)
        s = d["summary"]
        self.assertEqual((s["errors"], s["dropped"], s["p95"], s["cache_hit_pct"]), (0, 0, 5.0, 100.0))
        self.assertIsNone(s["slow_from_rps"])
        self.assertIsNone(s["fail_from_rps"])
        self.assertEqual(s["requests"], requester.calls)

    def test_errors_are_counted_and_first_failure_is_reported(self):
        d = run_to_end(self.runner(FakeRequester(fail_every=4)), LoadSettings(rps=60, duration=2))
        s = d["summary"]
        self.assertGreater(s["errors"], 10)
        self.assertEqual(s["ok"] + s["errors"], s["requests"])
        self.assertIn("500", s["status_codes"])
        self.assertEqual(s["fail_from_rps"], 60.0)

    def test_slow_responses_are_detected(self):
        d = run_to_end(self.runner(FakeRequester(ms=250)), LoadSettings(rps=40, duration=2))
        self.assertEqual(d["summary"]["slow_from_rps"], 40.0)
        self.assertTrue(any("перевищив 100 мс" in row["message"] for row in d["log"]))

    def test_saturation_drops_requests_instead_of_growing_forever(self):
        slow = FakeRequester(delay=0.05)
        d = run_to_end(self.runner(slow), LoadSettings(rps=300, duration=2, workers=1))
        s = d["summary"]
        self.assertGreater(s["dropped"], 100)                       # одна нитка виконує ~20 запитів/с
        self.assertLessEqual(slow.calls, 300)
        self.assertTrue(any(row["level"] == "WARNING" for row in d["log"]))

    def test_ramp_reports_the_rate_where_things_degrade(self):
        class Degrading(FakeRequester):
            def __call__(self, path):
                status, cache, ms = super().__call__(path)
                return status, cache, 250.0 if self.calls > 90 else 5.0
        d = run_to_end(self.runner(Degrading()), LoadSettings(mode="ramp", rps=20, end_rps=80, steps=3, duration=3))
        targets = [e["target"] for e in d["timeline"]]
        self.assertEqual(targets, [20.0, 50.0, 80.0])
        self.assertIsNotNone(d["summary"]["slow_from_rps"])

    def test_stop_ends_early(self):
        runner = self.runner(FakeRequester())
        runner.start(LoadSettings(rps=20, duration=60))
        time.sleep(0.4)
        self.assertTrue(runner.running)
        self.assertTrue(runner.stop())
        runner.wait(10)
        status = runner.status()
        self.assertEqual(status["state"], "finished")
        self.assertTrue(status["summary"]["stopped_early"])
        self.assertFalse(runner.stop())                             # зупиняти нічого

    def test_only_one_test_at_a_time(self):
        runner = self.runner(FakeRequester())
        runner.start(LoadSettings(rps=10, duration=30))
        with self.assertRaises(RuntimeError):
            runner.start(LoadSettings(rps=10, duration=3))
        runner.stop(); runner.wait(10)

    def test_empty_catalog_fails_with_message(self):
        runner = LoadRunner(FakeRequester(), lambda _r: {"ids": [], "countries": []})
        d = run_to_end(runner, LoadSettings(rps=10, duration=3))
        self.assertEqual(d["state"], "failed")
        self.assertIn("немає гравців", d["message"])
        # пошук не потребує id гравців
        d = run_to_end(runner, LoadSettings(scenario="search", rps=20, duration=1))
        self.assertEqual(d["state"], "finished")

    def test_scenarios_build_expected_paths_and_hot_ratio(self):
        requester = FakeRequester()
        run_to_end(LoadRunner(requester, POOL, seed=1), LoadSettings(rps=100, duration=2, hot_ratio=100))
        ids = {int(p.split("/")[3].split("?")[0]) for p in requester.paths}
        self.assertTrue(ids <= set(range(1, 21)), ids)               # лише 20 «гарячих»
        requester = FakeRequester()
        run_to_end(LoadRunner(requester, POOL, seed=2), LoadSettings(scenario="search", rps=60, duration=2))
        self.assertTrue(all(p.startswith("/api/players?") and "limit=20" in p for p in requester.paths))
        requester = FakeRequester()
        run_to_end(LoadRunner(requester, POOL, seed=3), LoadSettings(scenario="mixed", rps=100, duration=2))
        kinds = {p.startswith("/api/players?") for p in requester.paths}
        self.assertEqual(kinds, {True, False})

    def test_log_is_incremental_and_cleared_on_new_run(self):
        runner = self.runner(FakeRequester())
        first = run_to_end(runner, LoadSettings(rps=20, duration=1))
        self.assertGreaterEqual(len(first["log"]), 3)
        after = runner.status(since=first["log_last"])
        self.assertEqual(after["log"], [])
        second = run_to_end(runner, LoadSettings(rps=20, duration=1))
        self.assertEqual(second["log"][0]["id"], 1)                  # лог попереднього тесту не лишається


class WebTests(unittest.TestCase):
    def setUp(self):
        self.db = mongomock.MongoClient().football_scouting
        self.db.players.insert_many([
            {"player_id": i, "name": f"Player {i}", "position": "Attack", "total_matches": 1,
             "appearances": [{"appearance_id": str(i), "date": datetime(2025, 5, 10), "competition_id": "IT1"}]}
            for i in (1, 2)])
        self.requester = FakeRequester()
        self.runner = LoadRunner(self.requester, POOL)
        self.app = create_app(MongoAdapter(self.db), load_runner=self.runner,
                              dossier_cache=DossierCache(RedisAdapter(fakeredis.FakeRedis(decode_responses=True))))
        self.client = self.app.test_client()

    def test_pages_and_tabs(self):
        for url, marker in (("/load", "load-form"), ("/dashboard", "d-cluster-status")):
            response = self.client.get(url)
            self.assertEqual(response.status_code, 200, url)
            self.assertIn(marker, response.text)
            for tab in ("Панель", "Навантаження", "Журнал подій", "Кластер", "Spark", "Каталог"):
                self.assertIn(f">{tab}</a>", response.text)
        self.assertIn('aria-current="page"', self.client.get("/load").text)

    def test_start_validation_and_status(self):
        bad = self.client.post("/api/load/start", json={"rps": 99999})
        self.assertEqual((bad.status_code, bad.json["field"]), (400, "rps"))
        self.assertEqual(self.client.post("/api/load/start", data="не json").status_code, 400)
        idle = self.client.get("/api/load/status").json["data"]
        self.assertEqual((idle["state"], idle["running"]), ("idle", False))

    def test_start_stop_roundtrip(self):
        started = self.client.post("/api/load/start", json={"rps": 20, "duration": 30})
        self.assertEqual(started.status_code, 202)
        self.assertEqual(self.client.post("/api/load/start", json={"rps": 20, "duration": 30}).status_code, 409)
        time.sleep(1.3)
        status = self.client.get("/api/load/status").json["data"]
        self.assertTrue(status["running"])
        self.assertGreaterEqual(len(status["timeline"]), 1)
        stopped = self.client.post("/api/load/stop")
        self.assertEqual(stopped.json["status"], "success")
        self.runner.wait(10)
        self.assertEqual(self.client.get("/api/load/status").json["data"]["state"], "finished")
        self.assertEqual(self.client.post("/api/load/stop").json["status"], "idle")

    def test_load_requests_do_not_flood_the_event_journal(self):
        journal = self.app.extensions["scouting_log"].handlers[0]
        before = len(journal.entries)
        for _ in range(5):
            self.client.get("/api/players/1", headers={"X-Load-Test": "1"})
        self.assertEqual(len(journal.entries), before)
        self.client.get("/api/players/1")
        self.assertEqual(len(journal.entries), before + 1)


if __name__ == "__main__":
    unittest.main()
