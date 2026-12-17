"""Тести за вимогами до роботи: запис у БД (серіалізація, ключ шардування, шард), пошук (позитивний і негативний),
статистика пошуку. Без MongoDB працюють на mongomock; перевірка реального шарда вмикається змінною
STAGE12_TEST_MONGO_URI (адреса mongos)."""
import os
import unittest
import uuid
from datetime import datetime, timezone
from unittest.mock import patch

import bson
import mongomock
from pymongo import MongoClient

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.report_store import COLLECTION, ReportStore
from command_service.search_stats import SearchStats, classify, describe
from command_service.traffic import PlayerPool, ReportFactory
from web_app import create_app

PLAYERS = [{"player_id": i, "name": f"Name{i}", "position": "Attack"} for i in range(1, 30)]


class WriteToDatabaseTests(unittest.TestCase):
    """1. Запис в БД: серіалізація, ключ шардування, відсутність втрат."""

    def setUp(self):
        self.db = mongomock.MongoClient().football_scouting
        self.store = ReportStore(lambda: self.db)

    def test_document_survives_bson_serialization_unchanged(self):
        doc = ReportFactory(PLAYERS, seed=1).make(1)[0]
        restored = bson.decode(bson.encode(doc))
        self.assertEqual(restored["_id"], doc["_id"])
        self.assertEqual({k: v for k, v in restored.items() if k != "created_at"}, {k: v for k, v in doc.items() if k != "created_at"})
        self.assertEqual(restored["created_at"].replace(tzinfo=timezone.utc), doc["created_at"].replace(microsecond=doc["created_at"].microsecond // 1000 * 1000))
        self.assertIsInstance(doc["_id"], str)
        self.assertEqual(len(doc["_id"]), 32)                               # uuid4 hex: рівномірно хешується

    def test_collection_is_sharded_by_hashed_id(self):
        calls = []

        class Admin:
            def command(self, *args, **kwargs):
                calls.append((args, kwargs))

        class Client:
            admin = Admin()

        class Db:
            name = "football_scouting"
            client = Client()

            def list_collection_names(self):
                return [COLLECTION]

        ReportStore(lambda: Db()).ensure()
        (args, kwargs), = calls
        self.assertEqual(args, ("shardCollection", f"football_scouting.{COLLECTION}"))
        self.assertEqual(kwargs["key"], {"_id": "hashed"})               # шард визначається хешем _id

    def test_batch_is_written_without_loss_and_matches_what_was_generated(self):
        docs = ReportFactory(PLAYERS, seed=2).make(500)
        inserted, duplicates = self.store.insert_many(docs)
        self.assertEqual((inserted, duplicates), (500, 0))
        stored = {d["_id"]: d for d in self.db[COLLECTION].find()}
        self.assertEqual(set(stored), {d["_id"] for d in docs})
        for doc in docs:
            for field in ("player_id", "player_name", "scout", "rating", "potential", "summary", "tags", "seq"):
                self.assertEqual(stored[doc["_id"]][field], doc[field], field)
            self.assertIsInstance(stored[doc["_id"]]["created_at"], datetime)

    def test_repeating_a_write_does_not_duplicate_documents(self):
        docs = ReportFactory(PLAYERS, seed=3).make(50)
        self.store.insert_many(docs)
        self.assertEqual(self.store.insert_many(docs), (0, 50))
        self.assertEqual(self.db[COLLECTION].count_documents({}), 50)

    @unittest.skipUnless(os.getenv("STAGE12_TEST_MONGO_URI"), "Перевірка реального кластера вмикається змінною STAGE12_TEST_MONGO_URI")
    def test_live_document_lands_on_exactly_one_shard(self):
        client = MongoClient(os.environ["STAGE12_TEST_MONGO_URI"], serverSelectionTimeoutMS=8000)
        db = client[os.environ.get("STAGE12_TEST_DB", "football_scouting")]
        store = ReportStore(lambda: db)
        store.ensure()
        marker = uuid.uuid4().hex
        try:
            doc = {"_id": marker, "player_id": 1, "player_name": "marker-test", "rating": 7, "created_at": datetime.utcnow()}
            self.assertEqual(store.insert_many([doc]), (1, 0))
            self.assertEqual(db[COLLECTION].find_one({"_id": marker})["player_name"], "marker-test")       # через mongos
            holders = []
            for shard in client.admin.command("listShards")["shards"]:
                hosts = shard["host"].partition("/")[2]
                direct = MongoClient(f"mongodb://{hosts}/?replicaSet={shard['host'].partition('/')[0]}", serverSelectionTimeoutMS=8000)
                try:
                    if direct[db.name][COLLECTION].count_documents({"_id": marker}):
                        holders.append(shard["_id"])
                finally:
                    direct.close()
            self.assertEqual(len(holders), 1, holders)                          # рівно один шард, без копій
        finally:
            db[COLLECTION].delete_one({"_id": marker})
            client.close()


class SearchTests(unittest.TestCase):
    """2. Пошук: позитивний (унікальний маркер знайдено) і негативний (нема маркера: порожньо, не 500)."""

    def setUp(self):
        self.db = mongomock.MongoClient().football_scouting
        self.db.players.insert_many([{"player_id": i, "name": f"Player {i:02}", "position": "Attack", "total_matches": 0,
                                      "appearances": []} for i in range(1, 6)])
        self.app = create_app(MongoAdapter(self.db))
        self.client = self.app.test_client()

    def test_positive_unique_marker_is_found(self):
        marker = "Zq" + uuid.uuid4().hex[:10]
        self.db.players.insert_one({"player_id": 999, "name": f"Test {marker} Marker", "position": "Attack",
                                    "total_matches": 0, "appearances": []})
        response = self.client.get("/api/players", query_string={"name": marker})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["status"], "success")
        self.assertEqual([p["player_id"] for p in response.json["data"]], [999])
        self.assertEqual(self.app.extensions["search_stats"].snapshot()["recent"][0]["status"], "found")

    def test_negative_missing_marker_returns_empty_result_not_error(self):
        marker = "Nope" + uuid.uuid4().hex[:10]
        response = self.client.get("/api/players", query_string={"name": marker})
        self.assertEqual(response.status_code, 200)                         # не 500
        self.assertEqual(response.json["status"], "success")
        self.assertEqual((response.json["data"], response.json["count"]), ([], 0))     # і не випадкові дані
        self.assertEqual(response.json["pagination"]["total"], 0)
        self.assertEqual(self.app.extensions["search_stats"].snapshot()["recent"][0]["status"], "empty")

    def test_unique_marker_written_through_report_store_is_findable_in_reports(self):
        marker = "M" + uuid.uuid4().hex
        store = ReportStore(lambda: self.db)
        store.insert_many([{"_id": uuid.uuid4().hex, "player_id": 1, "player_name": marker, "rating": 5}])
        self.assertEqual(self.db[COLLECTION].count_documents({"player_name": marker}), 1)
        self.assertEqual(self.db[COLLECTION].count_documents({"player_name": marker + "x"}), 0)


class SearchStatisticsTests(unittest.TestCase):
    def setUp(self):
        self.db = mongomock.MongoClient().football_scouting
        self.db.players.insert_many([{"player_id": 1, "name": "Alpha", "position": "Attack", "total_matches": 0, "appearances": []}])
        self.app = create_app(MongoAdapter(self.db))
        self.client = self.app.test_client()

    def test_recent_queries_with_status_and_counters(self):
        self.client.get("/api/players?name=Alpha")
        self.client.get("/api/players?name=Missing")
        self.client.get("/api/players?name=123")            # некоректне ім'я: 400
        self.client.get("/api/players?bogus=1")             # невідомий параметр: 400
        data = self.client.get("/api/search-stats").json["data"]
        self.assertEqual((data["total"], data["found"], data["empty"], data["invalid"], data["error"]), (4, 1, 1, 2, 0))
        self.assertEqual([r["status"] for r in data["recent"]], ["invalid", "invalid", "empty", "found"])     # нові зверху
        self.assertEqual(data["recent"][3]["query"], "name=Alpha")
        self.assertEqual(data["recent"][3]["total"], 1)
        self.assertIsNotNone(data["avg_ms"])

    def test_load_test_traffic_and_dossier_requests_are_not_counted(self):
        self.client.get("/api/players?name=Alpha", headers={"X-Load-Test": "1"})
        self.client.get("/api/players/1")
        self.assertEqual(self.client.get("/api/search-stats").json["data"]["total"], 0)

    def test_database_failure_is_recorded_as_error(self):
        from pymongo.errors import PyMongoError

        with patch.object(MongoAdapter, "filter_players", side_effect=PyMongoError("down")):
            response = self.client.get("/api/players?name=Alpha")
        self.assertEqual(response.status_code, 503)
        data = self.client.get("/api/search-stats").json["data"]
        self.assertEqual((data["error"], data["recent"][0]["status"]), (1, "error"))

    def test_endpoint_validation_reset_and_limit(self):
        for i in range(30):
            self.client.get(f"/api/players?name=Alpha{i}")
        self.assertEqual(len(self.client.get("/api/search-stats?limit=5").json["data"]["recent"]), 5)
        self.assertEqual(self.client.get("/api/search-stats?limit=0").status_code, 400)
        self.assertEqual(self.client.post("/api/search-stats/reset").json["data"]["total"], 0)

    def test_describe_and_classify(self):
        self.assertEqual(describe({"name": "Messi", "limit": "20", "position": "", "offset": "0"}), "name=Messi")
        self.assertEqual(describe({"limit": "20"}), "усі гравці")
        self.assertEqual([classify(200, 3), classify(200, 0), classify(400, None), classify(503, None)],
                         ["found", "empty", "invalid", "error"])

    def test_dashboard_has_the_search_section(self):
        html = self.client.get("/dashboard").text
        for marker in ("s-rows", "sFound", "sEmpty", "s-reset"):
            self.assertIn(marker, html)


if __name__ == "__main__":
    unittest.main()
