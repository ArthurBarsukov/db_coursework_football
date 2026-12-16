import json
import unittest
from unittest.mock import patch

import mongomock

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from web_app import create_app


class JournalTests(unittest.TestCase):
    def setUp(self):
        self.repo = MongoAdapter(mongomock.MongoClient().football_scouting)
        self.app = create_app(self.repo)
        self.client = self.app.test_client()

    def level(self, value):
        return self.client.post("/api/logs/level", json={"level": value})

    def snapshot(self):
        with self.client.get("/api/logs/stream", buffered=False) as stream:
            self.assertEqual(stream.mimetype, "text/event-stream")
            return json.loads(next(iter(stream.response))[6:])

    def test_rating_and_position(self):
        html = self.client.get("/").text
        self.assertIn('<option value="Goalkeeper">Воротар</option>', html)
        self.assertIn('name="min_avg_score" type="text"', html)
        for score in ("100000", "-1", "nan", "abc"):
            response = self.client.get("/api/players", query_string={"min_avg_score": score})
            self.assertEqual(response.status_code, 400)
            row = self.snapshot()["entries"][-1]
            self.assertEqual(row["level"], "WARNING")
            self.assertIn("Рейтинг має бути в межах від 0 до 10.", row["message"])
            self.assertIn(response.json["message"], row["message"])
        for score in ("0", "8,5", "10"):
            self.assertEqual(self.client.get("/api/players?min_avg_score=" + score).status_code, 200)
        self.assertIn("Гравців не знайдено", self.snapshot()["entries"][-1]["message"])

    def test_bad_filter_logs(self):
        for key, value in [("citizenship", "123"), ("name", "@#$%"),
                           ("foot", "up"), ("position", "other"),
                           ("min_market_value_eur", "-1"), ("max_market_value_eur", "abc")]:
            with self.subTest(key=key):
                result = self.client.get("/api/players", query_string={key: value})
                self.assertEqual(result.status_code, 400)
                self.assertEqual(result.json["field"], key)
                row = self.snapshot()["entries"][-1]
                self.assertEqual(row["level"], "WARNING")
                self.assertIn(result.json["message"], row["message"])

    def test_assets(self):
        self.assertIn('href="/logs"', self.client.get("/").text)
        self.assertIn("Журнал подій", self.client.get("/logs").text)
        for ext in ("css", "js"):
            with self.client.get("/static/logs." + ext) as asset:
                self.assertEqual(asset.status_code, 200)

    def test_safe_messages(self):
        self.level("DEBUG")
        self.client.get("/api/players?name=private_value")
        self.client.get("/api/players/999")
        self.client.get("/api/players?limit=0")
        with patch.object(self.repo, "filter_players", side_effect=RuntimeError("secret URI")):
            self.client.get("/api/players")
        rows = self.snapshot()["entries"]
        self.assertNotIn("secret", str(rows))
        self.assertNotIn("private_value", str(rows))
        self.assertEqual([(r["status"], r["level"]) for r in rows if r["status"]],
                         [(200, "INFO"), (404, "WARNING"), (400, "WARNING"), (503, "ERROR")])
        self.assertEqual(sum(r["level"] == "DEBUG" for r in rows), 4)

    def test_threshold_and_validation(self):
        self.assertEqual(self.level("WARNING").status_code, 200)
        for bad in (None, [], "TRACE", 123):
            self.assertEqual(self.level(bad).status_code, 400)
        self.client.get("/")
        self.client.get("/api/players?limit=0")
        self.level("ERROR")
        self.client.get("/api/players?limit=0")
        self.assertEqual([r["level"] for r in self.snapshot()["entries"]], ["INFO", "WARNING"])

    def test_live_updates_and_reconnect(self):
        with self.client.get("/api/logs/stream", buffered=False) as stream:
            chunks = iter(stream.response)
            self.assertTrue(json.loads(next(chunks)[6:])["reset"])
            self.level("DEBUG")
            self.assertEqual(json.loads(next(chunks)[6:])["level"], "DEBUG")
            self.client.get("/")
            update = json.loads(next(chunks)[6:])
            self.assertFalse(update["reset"])
            self.assertEqual(len(update["entries"]), 1)
            self.assertEqual(update["entries"][0]["status"], 200)
        self.assertEqual(len(self.snapshot()["entries"]), 2)

    def test_buffer_is_bounded_and_isolated(self):
        for i in range(505):
            self.app.extensions["scouting_log"].info("event %d", i)
        rows = self.snapshot()["entries"]
        self.assertEqual(len(rows), 500)
        self.assertEqual(rows[0]["message"], "event 5")
        other = create_app(self.repo)
        self.client = other.test_client()
        self.assertEqual(len(self.snapshot()["entries"]), 1)
