"""Єдиний сайт: вкладки, проксі до Spark, вкладка «Кластер», структура compose."""
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

import mongomock

from command_service import cluster_status
from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from web_app import create_app

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class FakeSpark(BaseHTTPRequestHandler):
    """Імітація контейнера Spark: запам'ятовує тіло запуску."""
    received = []

    def _send(self, code, body):
        raw = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/api/spark/status":
            self._send(200, {"status": "idle", "has_result": False, "now": 1, "started_at": None})
        else:
            self._send(404, {"error": "Результату ще немає."})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])) or b"{}")
        FakeSpark.received.append(body)
        self._send(202, {"status": "running"})

    def log_message(self, *args):
        pass


class SiteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), FakeSpark)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        FakeSpark.received.clear()
        db = mongomock.MongoClient().football_scouting
        db.players.insert_many([
            {"player_id": 1, "name": "Ivan Test", "position": "Attack", "citizenship": "Ukraine",
             "market_value_eur": 5_000_000, "total_matches": 0, "appearances": []},
            {"player_id": 2, "name": "Hans Test", "position": "Defender", "citizenship": "Germany",
             "market_value_eur": 100_000, "total_matches": 0, "appearances": []},
        ])
        self.client = create_app(MongoAdapter(db), spark_api_url=self.url,
                                 cluster_probe=lambda: {"mode": "sharded", "shards": []}).test_client()

    def test_every_page_has_same_tabs_and_marks_active(self):
        for path, title in (("/", "Каталог"), ("/spark", "Spark"), ("/cluster", "Кластер"), ("/logs", "Журнал подій")):
            html = self.client.get(path).text
            for href in ('href="/"', 'href="/spark"', 'href="/cluster"', 'href="/logs"'):
                self.assertIn(href, html, (path, href))
            self.assertRegex(html, r'class="tab active" href="%s" aria-current="page"' % path)
            self.assertIn(title, html)

    def test_catalog_search_still_works_in_tab(self):
        data = self.client.get("/api/players", query_string={"citizenship": "ukraine"}).json
        self.assertEqual([p["player_id"] for p in data["data"]], [1])
        data = self.client.get("/api/players", query_string={"name": "Test", "position": "Defender"}).json
        self.assertEqual([p["player_id"] for p in data["data"]], [2])
        html = self.client.get("/").text
        for name in ("name", "position", "foot", "citizenship", "min_market_value_eur", "min_avg_score"):
            self.assertIn(f'name="{name}"', html)
        self.assertIn('id="dossier"', html)
        self.assertIn("/static/app.js", html)

    def test_spark_countries_come_from_site_database(self):
        data = self.client.get("/api/spark/countries").json
        self.assertTrue(data["available"])
        self.assertEqual(data["countries"], ["Germany", "Ukraine"])

    def test_spark_run_canonicalizes_country_and_proxies(self):
        response = self.client.post("/api/spark/run", json={"country": " ukraine ", "min_value": "0", "max_value": "1000000"})
        self.assertEqual(response.status_code, 202)
        self.assertEqual(FakeSpark.received[0]["country"], "Ukraine")
        self.assertEqual(FakeSpark.received[0]["max_value"], "1000000")

    def test_spark_run_rejects_unknown_country_without_calling_spark(self):
        response = self.client.post("/api/spark/run", json={"country": "Atlantis"})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.json["field"], "country")
        self.assertEqual(FakeSpark.received, [])

    def test_spark_status_and_result_pass_through(self):
        self.assertEqual(self.client.get("/api/spark/status").json["status"], "idle")
        self.assertEqual(self.client.get("/api/spark/result").status_code, 404)

    def test_spark_unavailable_is_reported_not_crashed(self):
        db = mongomock.MongoClient().football_scouting
        client = create_app(MongoAdapter(db), spark_api_url="http://127.0.0.1:9").test_client()
        response = client.get("/api/spark/status")
        self.assertEqual(response.status_code, 502)
        self.assertIn("Spark недоступний", response.json["message"])

    def test_cluster_api(self):
        data = self.client.get("/api/cluster").json
        self.assertEqual(data["status"], "success")
        self.assertEqual(data["data"]["mode"], "sharded")

    def test_cluster_api_error_hides_driver_text(self):
        from pymongo.errors import ServerSelectionTimeoutError

        def boom():
            raise ServerSelectionTimeoutError("secret-host:27017 refused")
        client = create_app(MongoAdapter(mongomock.MongoClient().football_scouting), cluster_probe=boom).test_client()
        response = client.get("/api/cluster")
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("secret-host", response.text)


def shard(name, states):
    return {"name": name, "docs": None, "healthy": True,
            "members": [{"host": f"{name}-{i}:27018", "state": st} for i, st in enumerate(states)]}


def hosts_shard(name, states):
    return shard(name, states)


class DegradedCatalogTests(unittest.TestCase):
    """
    Один шард повністю недоступний: каталог читає живі шарди напряму й попереджає.
    Кожен «шард» у тесті - окрема mongomock-база із власними гравцями.
    """

    @staticmethod
    def player(pid, value, country="Ukraine", score=5.0):
        return {"player_id": pid, "name": f"Player {pid}", "position": "Attack", "citizenship": country,
                "market_value_eur": value, "avg_performance_score": score, "total_matches": 0,
                "total_goals": 0, "appearances": [], "current_club_id": 7}

    def setUp(self):
        client = mongomock.MongoClient()
        self.dbs = {name: client[name] for name in ("shard1RS", "shard2RS", "shard3RS")}
        self.dbs["shard1RS"].players.insert_many([self.player(1, 900), self.player(2, 100, "Germany"), self.player(3, None)])
        self.dbs["shard2RS"].players.insert_many([self.player(4, 500), self.player(5, 700, "Germany"), self.player(6, 300)])
        self.dbs["shard3RS"].players.insert_one(self.player(7, 800))        # цей шард «вимкнений»
        self.dbs["shard1RS"].clubs.insert_one({"club_id": 7, "club_name": "Club Seven"})
        self.main = mongomock.MongoClient().football_scouting             # «mongos»: у тесті його не повинні чіпати
        self.main.players.insert_one(self.player(99, 1))
        self.states = None
        self.touched = []

    def factory(self, shard_name, hosts):
        self.touched.append(shard_name)
        return self.dbs[shard_name]

    def make_client(self, shards):
        self.states = shards
        probe = lambda: {"mode": "sharded", "shards": self.states}
        app = create_app(MongoAdapter(self.main), cluster_probe=probe, shard_db_factory=self.factory)
        return app.test_client()

    def three(self, third):
        return [shard("shard1RS", ["PRIMARY", "SECONDARY", "SECONDARY"]),
                shard("shard2RS", ["PRIMARY", "SECONDARY", "SECONDARY"]),
                shard("shard3RS", third)]

    def test_lists_players_from_live_shards_sorted(self):
        client = self.make_client(self.three(["UNREACHABLE"] * 3))
        data = client.get("/api/players", query_string={"sort_by": "market_value_eur"}).json
        self.assertEqual([p["player_id"] for p in data["data"]], [1, 5, 4, 6, 2, 3])   # без 7 (мертвий шард) і без 99 (mongos)
        self.assertEqual(data["degraded"], {"unavailable": ["shard3RS"], "read_only": []})
        self.assertNotIn("shard3RS", self.touched)

    def test_pagination_across_shards(self):
        client = self.make_client(self.three(["UNREACHABLE"] * 3))
        page1 = client.get("/api/players", query_string={"limit": "2", "offset": "0"}).json
        page2 = client.get("/api/players", query_string={"limit": "2", "offset": "2"}).json
        self.assertEqual([p["player_id"] for p in page1["data"]], [1, 5])
        self.assertTrue(page1["pagination"]["has_more"])
        self.assertEqual([p["player_id"] for p in page2["data"]], [4, 6])

    def test_filters_and_total_use_live_shards(self):
        client = self.make_client(self.three(["UNREACHABLE"] * 3))
        data = client.get("/api/players", query_string={"citizenship": "germany"}).json
        self.assertEqual(sorted(p["player_id"] for p in data["data"]), [2, 5])
        self.assertEqual(data["pagination"]["total"], 2)

    def test_dossier_and_club_from_live_shard(self):
        client = self.make_client(self.three(["UNREACHABLE"] * 3))
        self.assertEqual(client.get("/api/players/4").status_code, 200)
        self.assertEqual(client.get("/api/players/7").status_code, 404)      # лежить на мертвому шарді

    def test_countries_from_live_shards(self):
        client = self.make_client(self.three(["UNREACHABLE"] * 3))
        self.assertEqual(client.get("/api/spark/countries").json["countries"], ["Germany", "Ukraine"])

    def test_two_shards_down_only_one_left(self):
        client = self.make_client([shard("shard1RS", ["PRIMARY", "SECONDARY", "SECONDARY"]),
                                   shard("shard2RS", ["UNREACHABLE"] * 3), shard("shard3RS", ["UNREACHABLE"] * 3)])
        data = client.get("/api/players").json
        self.assertEqual(sorted(p["player_id"] for p in data["data"]), [1, 2, 3])
        self.assertEqual(data["degraded"]["unavailable"], ["shard2RS", "shard3RS"])

    def test_healthy_cluster_uses_main_connection(self):
        client = self.make_client(self.three(["PRIMARY", "SECONDARY", "SECONDARY"]))
        data = client.get("/api/players").json
        self.assertEqual([p["player_id"] for p in data["data"]], [99])
        self.assertNotIn("degraded", data)
        self.assertEqual(self.touched, [])

    def test_read_only_shard_warns_but_reads_via_main(self):
        client = self.make_client(self.three(["SECONDARY", "UNREACHABLE", "UNREACHABLE"]))
        data = client.get("/api/players").json
        self.assertEqual(data["degraded"]["read_only"], ["shard3RS"])
        self.assertEqual([p["player_id"] for p in data["data"]], [99])

    def test_duplicate_orphans_are_removed(self):
        self.dbs["shard2RS"].players.insert_one(self.player(1, 900))     # тимчасова копія після перенесення чанка
        client = self.make_client(self.three(["UNREACHABLE"] * 3))
        ids = [p["player_id"] for p in client.get("/api/players").json["data"]]
        self.assertEqual(ids.count(1), 1)

    def test_main_failure_switches_to_live_shards(self):
        """mongos ще не помітив збій і віддає помилку: перевіряємо стан наново й читаємо живі шарди."""
        from unittest.mock import patch
        from pymongo.errors import AutoReconnect

        client = self.make_client(self.three(["PRIMARY", "SECONDARY", "SECONDARY"]))
        original = MongoAdapter.filter_players

        self.states[2] = shard("shard3RS", ["UNREACHABLE"] * 3)    # тепер шард «впав»
        with patch.object(MongoAdapter, "filter_players", autospec=True,
                          side_effect=lambda s, c, **kw: (_ for _ in ()).throw(AutoReconnect("x")) if s._players_read.database is self.main else original(s, c, **kw)):
            data = client.get("/api/players").json
        self.assertEqual(data["status"], "success")
        self.assertIn(1, [p["player_id"] for p in data["data"]])


class ClusterStatusTests(unittest.TestCase):
    def test_degraded_classification(self):
        data = {"mode": "sharded", "shards": [
            shard("a", ["PRIMARY", "SECONDARY", "SECONDARY"]),
            shard("b", ["UNREACHABLE"] * 3),
            shard("c", ["SECONDARY", "UNREACHABLE", "UNREACHABLE"])]}
        self.assertEqual(cluster_status.degraded(data), {"unavailable": ["b"], "read_only": ["c"]})
        self.assertEqual(cluster_status.degraded({"mode": "replica_set", "shards": data["shards"]}),
                         {"unavailable": [], "read_only": []})

    def test_split_hosts(self):
        self.assertEqual(cluster_status.split_hosts("shard1RS/s1a:27018,s1b:27018"), ("shard1RS", ["s1a:27018", "s1b:27018"]))

    def test_collect_sharded_with_fake_client(self):
        class Admin:
            def command(self, name, *a, **k):
                if name == "hello":
                    return {"msg": "isdbgrid"}
                return {"shards": [
                    {"_id": f"shard{i}RS", "host": f"shard{i}RS/s{i}a:27018,s{i}b:27018,s{i}c:27018"} for i in (1, 2, 3)]}

        class Coll:
            def find_one(self, *a, **k):
                return {"key": {"player_id": "hashed"}}

            def aggregate(self, pipeline, **kwargs):
                return [{"shard": f"shard{i}RS", "storageStats": {"count": 100 * i}} for i in (1, 2, 3)]

        class AdminDb:
            command = Admin.command

            def aggregate(self, pipeline, **kwargs):
                # shard3RS у відповіді відсутній: на ньому ще немає даних
                return [{"ns": "football_scouting.players", "shards": [
                    {"shardName": "shard1RS", "numOwnedDocuments": 100},
                    {"shardName": "shard2RS", "numOwnedDocuments": 200}]}]

        class Db:
            def __getitem__(self, name):
                return Coll()

        class Client:
            admin = AdminDb()

            def __getitem__(self, name):
                return Db()

        def prober(host):
            return {"host": host, "state": "PRIMARY" if host.endswith("a:27018") else "SECONDARY"}

        data = cluster_status.collect(Client(), "football_scouting", prober=prober)
        self.assertEqual(data["mode"], "sharded")
        self.assertEqual(data["shard_key"], {"player_id": "hashed"})
        # беремо numOwnedDocuments, а не $collStats (там було б 600); порожній шард = 0
        self.assertEqual(data["total_docs"], 300)
        self.assertEqual([s["docs"] for s in data["shards"]], [100, 200, 0])
        self.assertEqual([len(s["members"]) for s in data["shards"]], [3, 3, 3])
        self.assertTrue(all(s["healthy"] for s in data["shards"]))

    def test_unhealthy_when_member_down_or_no_primary(self):
        class Admin:
            def command(self, name, *a, **k):
                return {"setName": "rs0", "hosts": ["a:1", "b:2", "c:3"]} if name == "hello" else {}

        class Client:
            admin = Admin()

            def __getitem__(self, name):
                class D:
                    def __getitem__(s, n):
                        class C:
                            def estimated_document_count(s2):
                                return 7
                        return C()
                return D()

        states = {"a:1": "PRIMARY", "b:2": "SECONDARY", "c:3": "UNREACHABLE"}
        data = cluster_status.collect(Client(), "db", prober=lambda h: {"host": h, "state": states[h]})
        self.assertEqual(data["mode"], "replica_set")
        self.assertFalse(data["shards"][0]["healthy"])


class SparkShardProbeTests(unittest.TestCase):
    def test_split_available_skips_dead_shard(self):
        try:
            sys.path.insert(0, os.path.join(ROOT, "spark"))
            import spark_job
        except ImportError:
            raise unittest.SkipTest("pyspark не встановлено")
        finally:
            sys.path.pop(0)
        shards = {"shard1RS": "u1", "shard2RS": "u2", "shard3RS": "u3"}
        ok, lost = spark_job.split_available(shards, prober=lambda n, u: (n, n != "shard3RS"))
        self.assertEqual(list(ok), ["shard1RS", "shard2RS"])
        self.assertEqual(lost, ["shard3RS"])


class SparkApiTests(unittest.TestCase):
    def test_run_does_not_query_mongo_for_countries(self):
        """Запуск не повинен ходити в базу за списком країн: при недоступному шарді це підвішувало API."""
        from unittest.mock import patch

        sys.path.insert(0, os.path.join(ROOT, "spark"))
        try:
            import spark_ui
        finally:
            sys.path.pop(0)
        spark_ui._countries_cache = None
        spark_ui._state.update(status="idle")
        with patch.object(spark_ui, "load_countries", side_effect=AssertionError("distinct через mongos")), \
                patch.object(spark_ui.threading, "Thread") as thread:
            response = spark_ui.app.test_client().post("/api/spark/run", json={"country": "Ukraine", "min_value": "0"})
        self.assertEqual(response.status_code, 202)
        thread.assert_called_once()
        spark_ui._state.update(status="idle")


class ComposeStructureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            import yaml
        except ImportError:
            raise unittest.SkipTest("PyYAML не встановлено")
        with open(os.path.join(ROOT, "docker-compose.cluster.yml"), encoding="utf-8") as f:
            cls.compose = yaml.safe_load(f)

    def test_three_shards_with_three_members_each(self):
        services = self.compose["services"]
        for shard in (1, 2, 3):
            nodes = [services[f"s{shard}{l}"] for l in "abc"]
            for node in nodes:
                self.assertIn(f"--replSet shard{shard}RS", node["command"])
                self.assertIn("--shardsvr", node["command"])
        self.assertEqual({services[f"cfg{i}"]["command"].count("--configsvr") for i in (1, 2, 3)}, {1})

    def test_every_node_has_own_volume_and_names_are_unique(self):
        services = self.compose["services"]
        volumes = [v for n, s in services.items() if n[0] in "cs" and n != "spark" and n != "cluster-init"
                   for v in s.get("volumes", [])]
        self.assertEqual(len(volumes), len(set(volumes)))
        names = [s["container_name"] for s in services.values()]
        self.assertEqual(len(names), len(set(names)))
        self.assertTrue(all(n.startswith("fs-") for n in names))

    def test_ports_do_not_clash_with_old_environments(self):
        host_ports = set()
        for s in self.compose["services"].values():
            for p in s.get("ports", []):
                host_ports.add(str(p).split(":")[-2])
        self.assertTrue(host_ports.isdisjoint({"27017", "27018", "27019", "27020", "27021", "8766"}))

    def test_shard_scripts_available_in_mongos_container(self):
        self.assertIn("./cluster:/cluster:ro", self.compose["services"]["mongos"]["volumes"])
        for name, needles in (("remove_shard.js", ("removeShard", "movePrimary", "process.env.SHARD")),
                              ("add_shard.js", ("addShard", "dropDatabase", "process.env.SHARD"))):
            with open(os.path.join(ROOT, "cluster", name), encoding="utf-8") as f:
                text = f.read()
            for needle in needles:
                self.assertIn(needle, text, (name, needle))

    def test_init_script_covers_all_replica_sets(self):
        with open(os.path.join(ROOT, "cluster", "init.sh"), encoding="utf-8") as f:
            text = f.read()
        for needle in ("cfgRS", "shard1RS", "shard2RS", "shard3RS", "sh.addShard", "sh.shardCollection",
                       "player_id: 'hashed'"):
            self.assertIn(needle, text)


if __name__ == "__main__":
    unittest.main()
