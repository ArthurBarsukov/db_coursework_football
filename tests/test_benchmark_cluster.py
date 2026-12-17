import unittest
from unittest import mock
from pathlib import Path
from types import SimpleNamespace

import mongomock

from tests import benchmark_cluster as bc


class BenchmarkHelpersTests(unittest.TestCase):
    def test_hosts_of(self):
        shard = {"_id": "shard1RS", "host": "shard1RS/fs-s1a:27018,fs-s1b:27018,fs-s1c:27018"}
        self.assertEqual(len(bc.hosts_of(shard)), 3)
        self.assertEqual(bc.hosts_of({"host": "single:27017"}), ["single:27017"])

    def test_chunk_list(self):
        self.assertEqual([len(c) for c in bc.chunk_list(list(range(25)), 10)], [10, 10, 5])

    def test_write_concern(self):
        self.assertEqual(bc.write_concern("majority").document, {"w": "majority", "j": True})
        self.assertEqual(bc.write_concern("1").document, {"w": 1})

    def test_real_seed_file_has_shard_key(self):
        path = Path("data/stage12-seed/players.bson")
        if not path.exists():
            self.skipTest("seed не знайдено")
        docs = bc.load_documents(path, limit=50)
        self.assertEqual(len(docs), 50)
        self.assertIn("player_id", docs[0])

    def test_run_inserts_and_no_loss(self):
        col = mongomock.MongoClient().db.c
        docs = [{"_id": i, "player_id": i, "appearances": [{}] * 2} for i in range(2500)]
        m = bc.run_inserts(col, bc.chunk_list(docs, 1000), workers=4)
        self.assertEqual((m["docs"], m["appearances"]), (2500, 5000))
        self.assertEqual(col.count_documents({}), 2500)

    def test_bench_collection_verifies_count(self):
        client = mongomock.MongoClient()
        args = SimpleNamespace(w="1", workers=2, batch=500, runs=2, initial_chunks=6)
        docs = [{"_id": i, "player_id": i} for i in range(1200)]
        # mongomock не вміє shard-команди, тож підміняємо лише підготовку й розподіл
        with mock.patch.object(bc, "prepare_collection", lambda c, d, n, s, k: c[d].drop_collection(n)), \
                mock.patch.object(bc, "distribution", lambda *a: []):
            r = bc.bench_collection(client, "db", "bench_x", False, docs, args)
        self.assertEqual(len(r["runs"]), 2)
        self.assertTrue(all(x["verified_count"] == 1200 for x in r["runs"]))


if __name__ == "__main__":
    unittest.main()
