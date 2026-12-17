"""Neo4j: тактична схожість, адаптер, побудова графа та сайт.

Справжнього Neo4j тут немає: Cypher перевіряється лише на підставному драйвері (що і з якими параметрами викликано).
Те, що відповість справжній сервер, перевіряє scripts/check_neo4j.py проти запущеного Neo4j.
"""
import os
import random
import unittest
from datetime import datetime
from unittest.mock import patch

import mongomock
from neo4j.exceptions import ServiceUnavailable

from command_service.adapters.outbound import neo4j_adapter as na
from command_service.adapters.outbound.graph_source import MongoGraphSource
from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.adapters.outbound.neo4j_adapter import GraphUnavailable, Neo4jAdapter, compute_similar
from command_service.application.graph_projection import GraphBuilder
from web_app import create_app


class FakeRecord:
    def __init__(self, row):
        self._row = row

    def data(self):
        return self._row


class FakeSession:
    def __init__(self, driver):
        self.d = driver

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def run(self, query, **params):
        self.d.calls.append((" ".join(query.split()), params))
        if self.d.fail:
            raise self.d.fail
        for key, rows in self.d.replies.items():
            if key in query:
                return [FakeRecord(r) for r in rows]
        return []


class FakeDriver:
    def __init__(self):
        self.calls, self.replies, self.fail = [], {}, None

    def session(self):
        return FakeSession(self)

    def close(self):
        pass


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


def player(pid, sub="Centre-Forward", foot="right", rating=5.0):
    return {"player_id": pid, "sub_position": sub, "foot": foot, "rating": rating}


class SimilarTests(unittest.TestCase):
    def test_pairs_only_within_group_and_threshold(self):
        rows = [player(1, rating=5.0), player(2, rating=5.3), player(3, rating=5.9),
                player(4, sub="Goalkeeper", rating=5.0), player(5, foot="left", rating=5.0),
                player(6, rating=None), player(7, sub=None, rating=5.0)]
        got = {(r["a"], r["b"]): r["diff"] for r in compute_similar(rows)}
        # 3 від 2 на 0.6, а це більше за 0.5; інші гравці в іншій групі або без даних
        self.assertEqual(got, {(1, 2): 0.3, (2, 1): 0.3})

    def test_matches_brute_force_and_limits_to_five(self):
        rng = random.Random(7)
        rows = [player(i, rating=round(rng.uniform(4, 7), 2), sub=rng.choice("ab"), foot=rng.choice(["left", "right"]))
                for i in range(1, 400)]
        edges = list(compute_similar(rows))
        by_player = {}
        for e in edges:
            by_player.setdefault(e["a"], []).append(e)
        for r in rows:
            peers = sorted(abs(r["rating"] - o["rating"]) for o in rows
                           if o is not r and (o["sub_position"], o["foot"]) == (r["sub_position"], r["foot"])
                           and abs(r["rating"] - o["rating"]) <= 0.5)[:5]
            mine = by_player.get(r["player_id"], [])
            self.assertEqual(sorted(e["diff"] for e in mine), [round(x, 4) for x in peers])
            self.assertLessEqual(len(mine), 5)
            self.assertNotIn(r["player_id"], [e["b"] for e in mine])
            self.assertEqual(len({e["b"] for e in mine}), len(mine))


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.driver, self.clock = FakeDriver(), Clock()
        self.graph = Neo4jAdapter(self.driver, clock=self.clock)

    def test_not_configured_raises_graph_unavailable(self):
        with self.assertRaises(GraphUnavailable):
            Neo4jAdapter().find_tactical_analogs(1)
        self.assertEqual(Neo4jAdapter().status(), {"up": False})

    def test_analogs_become_player_dtos_and_limit_is_bounded(self):
        self.driver.replies["SIMILAR_TO"] = [{"player_id": 7, "name": "Ann", "position": "Attack", "sub_position": "Centre-Forward",
                                              "foot": "right", "club_id": 3, "club_name": "FC", "market_value": 2.5,
                                              "rating": 6.1, "diff": 0.1}]
        got = self.graph.find_tactical_analogs(1, limit=500)
        self.assertEqual((got[0].player_id, got[0].name, got[0].avg_performance_score, got[0].current_club_name),
                         (7, "Ann", 6.1, "FC"))
        query, params = self.driver.calls[-1]
        self.assertEqual(params, {"pid": 1, "limit": 20})
        self.assertIn("ORDER BY diff", query)

    def test_teammates_and_path(self):
        self.driver.replies["PLAYED_FOR]->(c:Club)<-"] = [{"player_id": 2, "name": "B", "clubs": ["Z", "A"], "common_clubs": 2, "overlap": 30}]
        self.assertEqual(self.graph.find_teammates(1)[0]["clubs"], ["A", "Z"])
        self.driver.replies["shortestPath"] = [{"nodes": [{"kind": "Player", "id": 1, "name": "A"}, {"kind": "Club", "id": 5, "name": "C"},
                                                         {"kind": "Player", "id": 2, "name": "B"}]}]
        self.assertEqual([n["id"] for n in self.graph.shortest_path(1, 2)], [1, 5, 2])
        self.driver.replies["shortestPath"] = []
        self.assertIsNone(self.graph.shortest_path(1, 3))

    def test_connection_failures_open_the_breaker_then_it_recovers(self):
        self.driver.fail = ServiceUnavailable("down")
        for _ in range(3):
            with self.assertRaises(GraphUnavailable):
                self.graph.find_tactical_analogs(1)
        self.assertEqual(self.graph.breaker.state, "open")
        n = len(self.driver.calls)
        with self.assertRaises(GraphUnavailable):            # вимикач відкрито: до сервера не ходимо
            self.graph.find_tactical_analogs(1)
        self.assertEqual(len(self.driver.calls), n)
        self.driver.fail = None
        self.clock.now += 11
        self.assertEqual(self.graph.find_tactical_analogs(1), [])          # пробний запит
        self.assertEqual(self.graph.breaker.state, "closed")

    def test_all_writes_are_idempotent_merges(self):
        for load in (self.graph.load_players, self.graph.load_clubs, self.graph.load_competitions,
                     self.graph.load_played_for, self.graph.load_played_in, self.graph.load_similar):
            load([{"x": 1}])
        writes = [q for q, _ in self.driver.calls]
        self.assertEqual(len(writes), 6)
        for q in writes:
            self.assertIn("MERGE", q)
            self.assertNotIn("CREATE (", q)
        self.graph.load_players([])
        self.assertEqual(len(self.driver.calls), 6)           # порожні пакети не відправляються

    def test_status_reads_counts_and_caches(self):
        self.driver.replies["RETURN count"] = [{"n": 4}]
        info = self.graph.status()
        self.assertEqual((info["up"], info["players"], info["similar_to"]), (True, 4, 4))
        n = len(self.driver.calls)
        self.graph.status()
        self.assertEqual(len(self.driver.calls), n)
        self.driver.fail = ServiceUnavailable("x")
        self.clock.now += 10
        for _ in range(3):
            self.graph.status()
        self.assertEqual(self.graph.status(), {"up": False})

    def test_real_driver_against_closed_port_is_translated(self):
        with patch.dict(os.environ, {"NEO4J_URI": "bolt://127.0.0.1:1"}):
            graph = Neo4jAdapter.from_env()
        try:
            with self.assertRaises(GraphUnavailable):
                graph.find_tactical_analogs(1)
            self.assertEqual(graph.status(), {"up": False})
        finally:
            graph.close()

    def test_from_env_without_uri_is_none(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("NEO4J_URI", None)
            self.assertIsNone(Neo4jAdapter.from_env())


class RecordingGraph:
    """Підставний граф для GraphBuilder: збирає все, що йому передали."""

    def __init__(self):
        self.cleared, self.schema = [], 0
        self.clubs, self.comps, self.players, self.pf, self.pi, self.similar = [], [], [], [], [], []

    def clear(self, similar_only=False): self.cleared.append(similar_only)
    def ensure_schema(self): self.schema += 1
    def load_clubs(self, rows): self.clubs += rows
    def load_competitions(self, rows): self.comps += rows
    def load_players(self, rows): self.players += rows
    def load_played_for(self, rows): self.pf += rows
    def load_played_in(self, rows): self.pi += rows
    def load_similar(self, rows): self.similar += rows


def seed_db():
    db = mongomock.MongoClient().football_scouting
    app_ = lambda club, comp: {"player_club_id": club, "competition_id": comp}
    common = {"position": "Attack", "sub_position": "Centre-Forward", "foot": "right"}
    db.players.insert_many([
        {"player_id": 1, "name": "A", "avg_performance_score": 5.0, "current_club_id": 10, "current_club_name": "Ten",
         "appearances": [app_(10, "IT1"), app_(10, "IT1"), app_(11, "CL")], **common},
        {"player_id": 2, "name": "B", "avg_performance_score": 5.2, "current_club_id": 11, "appearances": [app_(11, "CL")], **common},
        {"player_id": 3, "name": "C", "avg_performance_score": 9.0, "appearances": [], **common}])
    db.clubs.insert_many([{"club_id": 10, "club_name": "Ten", "domestic_competition_id": "IT1"}, {"club_id": 11, "club_name": "Eleven"}])
    db.competitions.insert_one({"competition_id": "IT1", "competition_name": "Serie A", "country_name": "Italy"})
    return db


class BuilderTests(unittest.TestCase):
    def build(self, recreate=False):
        db = seed_db()
        graph = RecordingGraph()
        builder = GraphBuilder(graph, MongoGraphSource(lambda: db))
        builder.run(recreate=recreate)
        return graph, builder

    def test_projection_from_mongodb(self):
        graph, builder = self.build()
        self.assertEqual(builder.status()["state"], "done", builder.status())
        self.assertEqual({c["club_id"]: c["name"] for c in graph.clubs}, {10: "Ten", 11: "Eleven"})
        self.assertEqual(graph.comps[0], {"competition_id": "IT1", "name": "Serie A", "country": "Italy"})
        self.assertEqual(sorted(p["player_id"] for p in graph.players), [1, 2, 3])
        self.assertEqual({(e["player_id"], e["club_id"]): e["matches"] for e in graph.pf},
                         {(1, 10): 2, (1, 11): 1, (2, 11): 1})
        self.assertEqual({(e["player_id"], e["competition_id"]): e["matches"] for e in graph.pi},
                         {(1, "IT1"): 2, (1, "CL"): 1, (2, "CL"): 1})
        self.assertEqual({(e["a"], e["b"]) for e in graph.similar}, {(1, 2), (2, 1)})   # 3 надто далеко за рейтингом
        self.assertEqual(graph.cleared, [True])               # старі ребра схожості прибрано перед перерахунком
        self.assertEqual(builder.status()["done"], 3)

    def test_recreate_clears_everything_first(self):
        graph, _ = self.build(recreate=True)
        self.assertEqual(graph.cleared, [False, True])

    def test_rebuild_is_idempotent_for_payload(self):
        first, _ = self.build()
        second, _ = self.build()
        self.assertEqual(first.pf, second.pf)
        self.assertEqual(first.similar, second.similar)

    def test_unavailable_graph_marks_build_failed(self):
        class Down(RecordingGraph):
            def ensure_schema(self):
                raise GraphUnavailable("down")
        builder = GraphBuilder(Down(), MongoGraphSource(lambda db=seed_db(): db))
        builder.run()
        self.assertEqual(builder.status()["state"], "failed")
        self.assertIn("Neo4j", builder.status()["message"])

    def test_second_start_while_running_is_refused(self):
        import threading
        gate = threading.Event()

        class Slow(RecordingGraph):
            def ensure_schema(self):
                gate.wait(5)
        builder = GraphBuilder(Slow(), MongoGraphSource(lambda db=seed_db(): db))
        self.assertTrue(builder.start())
        self.assertFalse(builder.start())
        gate.set()
        builder.wait()
        self.assertEqual(builder.status()["state"], "done")


class StubGraph:
    def __init__(self):
        self.fail, self.up, self.built = None, True, 0
        self.analogs = [na._player_dto({"player_id": 2, "name": "Twin", "position": "Attack", "rating": 5.1})]

    def find_tactical_analogs(self, pid, limit=5):
        if self.fail:
            raise self.fail
        return self.analogs

    def find_teammates(self, pid, limit=10):
        if self.fail:
            raise self.fail
        return [{"player_id": 2, "name": "Twin", "clubs": ["Ten"], "common_clubs": 1, "overlap": 4}]

    def shortest_path(self, a, b):
        if self.fail:
            raise self.fail
        return None if b == 99 else [{"kind": "Player", "id": a, "name": "A"}, {"kind": "Club", "id": 10, "name": "Ten"},
                                     {"kind": "Player", "id": b, "name": "B"}]

    def status(self):
        return {"up": self.up, "players": 3, "clubs": 2, "competitions": 1, "played_for": 3, "played_in": 3, "similar_to": 2}

    # для GraphBuilder
    def clear(self, similar_only=False): self.built += 1
    def ensure_schema(self): pass
    def load_clubs(self, rows): pass
    def load_competitions(self, rows): pass
    def load_players(self, rows): pass
    def load_played_for(self, rows): pass
    def load_played_in(self, rows): pass
    def load_similar(self, rows): pass


class WebTests(unittest.TestCase):
    def setUp(self):
        self.db = db = mongomock.MongoClient().football_scouting
        db.players.insert_many([{"player_id": 1, "name": "Main", "position": "Attack", "total_matches": 1,
                                 "appearances": [{"appearance_id": "x", "date": datetime(2025, 5, 10), "competition_id": "IT1"}]}])
        self.graph = StubGraph()
        self.app = create_app(MongoAdapter(db), graph=self.graph, graph_source=MongoGraphSource(lambda: self.db))
        self.client = self.app.test_client()

    def test_dossier_contains_analogs(self):
        d = self.client.get("/api/players/1").json["data"]
        self.assertEqual([a["player_id"] for a in d["tactical_analogs"]], [2])
        self.assertEqual(d["warnings"], [])

    def test_graph_failure_degrades_dossier_and_is_not_cached(self):
        self.graph.fail = GraphUnavailable("down")
        d = self.client.get("/api/players/1").json["data"]
        self.assertIn("tactical_analogs_unavailable", d["warnings"])
        self.assertEqual(d["tactical_analogs"], [])
        self.graph.fail = None
        self.assertEqual(self.client.get("/api/players/1").json["data"]["warnings"], [])

    def test_teammates_endpoint(self):
        r = self.client.get("/api/players/1/teammates?limit=5")
        self.assertEqual(r.json["data"][0]["clubs"], ["Ten"])
        self.assertEqual(self.client.get("/api/players/1/teammates?limit=0").status_code, 400)
        self.assertEqual(self.client.get("/api/players/1/teammates?x=1").status_code, 400)
        self.graph.fail = GraphUnavailable("down")
        self.assertEqual(self.client.get("/api/players/1/teammates").status_code, 503)

    def test_path_endpoint(self):
        ok = self.client.get("/api/graph/path?from=1&to=2")
        self.assertEqual([n["kind"] for n in ok.json["data"]], ["Player", "Club", "Player"])
        self.assertEqual(self.client.get("/api/graph/path?from=1&to=99").status_code, 404)
        for q in ("", "from=1", "from=a&to=2", "from=0&to=2", "from=1&from=2&to=3"):
            self.assertEqual(self.client.get("/api/graph/path?" + q).status_code, 400, q)

    def test_status_and_build(self):
        s = self.client.get("/api/graph").json["data"]
        self.assertEqual((s["configured"], s["up"], s["players"]), (True, True, 3))
        r = self.client.post("/api/graph/build", json={"recreate": True})
        self.assertEqual(r.status_code, 202)
        self.graph.up = False
        self.assertEqual(self.client.post("/api/graph/build").status_code, 503)

    def test_without_graph_everything_degrades(self):
        app = create_app(MongoAdapter(self.db))
        c = app.test_client()
        self.assertEqual(c.get("/api/graph").json["data"], {"configured": False})
        self.assertEqual(c.get("/api/players/1/teammates").status_code, 503)
        self.assertEqual(c.get("/api/graph/path?from=1&to=2").status_code, 503)
        self.assertEqual(c.post("/api/graph/build").status_code, 503)


if __name__ == "__main__":
    unittest.main()
