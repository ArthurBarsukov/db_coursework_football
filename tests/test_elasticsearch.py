"""Elasticsearch у каталозі: побудова запиту, підсвічування, збої, побудова індексу й інтеграція із сайтом.

Справжнього Elasticsearch тут немає: адаптер перевіряється на підставному клієнті. Те, що саме відповість справжній
сервер на наш запит, перевіряє scripts/check_elasticsearch.py (запускається проти запущеного ES).
"""
import unittest
from datetime import datetime
from unittest.mock import patch

import mongomock

from command_service.adapters.outbound import elastic_adapter as ea
from command_service.adapters.outbound.elastic_adapter import (
    ElasticsearchAdapter, SearchUnavailable, build_query, build_sort, highlight_name, to_document,
)
from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.application.search_indexing import IndexBuilder
from command_service.dto import PlayerFilterCriteria
from web_app import create_app


def criteria(**kw):
    return PlayerFilterCriteria(**kw)


def plain(segments):
    return "".join(text for text, _ in segments)


def marked(segments):
    return [text for text, on in segments if on]


class FakeClient:
    """Підставний клієнт Elasticsearch: запам'ятовує звернення й повертає заготовлені відповіді."""

    class _Indices:
        def __init__(self, outer):
            self.o = outer

        def exists(self, index):
            self.o.calls.append(("exists", index))
            return self.o.index_exists

        def create(self, index, settings=None, mappings=None):
            self.o.calls.append(("create", index, settings, mappings))
            self.o.index_exists = True

        def delete(self, index):
            self.o.calls.append(("delete", index))
            self.o.index_exists = False

        def put_settings(self, index, settings):
            self.o.calls.append(("put_settings", settings))

        def refresh(self, index):
            self.o.calls.append(("refresh", index))

    class _Cluster:
        def health(self):
            return {"status": "green"}

    def __init__(self):
        self.calls, self.index_exists, self.fail = [], True, None
        self.hits, self.total, self.docs = [], 0, 0
        self.indices, self.cluster = self._Indices(self), self._Cluster()

    def options(self, **_):
        return self

    def _maybe_fail(self):
        if self.fail:
            raise self.fail

    def search(self, **kw):
        self.calls.append(("search", kw))
        self._maybe_fail()
        return {"took": 3, "hits": {"total": {"value": self.total, "relation": "eq"}, "hits": self.hits}}

    def count(self, index):
        self._maybe_fail()
        return {"count": self.docs}


def hit(pid, name, fragment=None, **extra):
    h = {"_source": {"player_id": pid, "name": name, "position": "Attack", "citizenship": "Spain",
                     "market_value_eur": 1000.0 * pid, **extra}}
    if fragment:
        h["highlight"] = {"name": [fragment]}
    return h


class QueryBuildingTests(unittest.TestCase):
    def test_name_is_searched_four_ways(self):
        q = build_query(criteria(name="  Messi "))
        should = q["bool"]["must"][0]["bool"]["should"]
        kinds = [list(c)[0] + ":" + list(c[list(c)[0]])[0] for c in should]
        self.assertEqual(kinds, ["match:name", "match_phrase_prefix:name", "match:name.sub", "match:name"])
        self.assertEqual(should[0]["match"]["name"]["query"], "Messi")                    # обрізано пробіли
        self.assertEqual(should[3]["match"]["name"]["fuzziness"], "AUTO")
        self.assertTrue(all(c[list(c)[0]][list(c[list(c)[0]])[0]]["query"] == "Messi" for c in should))

    def test_filters_are_translated(self):
        q = build_query(criteria(name="x", position="Attack", citizenship="Spain", current_club_id=7,
                                 min_market_value_eur=100, max_market_value_eur=900, min_avg_score=5, foot="left"))
        filters = q["bool"]["filter"]
        self.assertIn({"term": {"position": "Attack"}}, filters)
        self.assertIn({"term": {"citizenship": "Spain"}}, filters)
        self.assertIn({"term": {"current_club_id": 7}}, filters)
        self.assertIn({"term": {"foot": "left"}}, filters)
        self.assertIn({"range": {"market_value_eur": {"gte": 100.0, "lte": 900.0}}}, filters)
        self.assertIn({"range": {"avg_performance_score": {"gte": 5.0}}}, filters)
        self.assertEqual(q["bool"]["must_not"], [])

    def test_missing_foot_means_field_absent(self):
        q = build_query(criteria(name="x", foot="Missing"))
        self.assertEqual(q["bool"]["must_not"], [{"exists": {"field": "foot"}}])
        self.assertNotIn({"term": {"foot": "Missing"}}, q["bool"]["filter"])

    def test_sort_default_is_relevance_then_value(self):
        self.assertEqual(build_sort(criteria(name="x")), [
            {"_score": {"order": "desc"}}, {"market_value_eur": {"order": "desc", "missing": "_last"}},
            {"player_id": {"order": "asc"}}])

    def test_explicit_sort_field_and_direction(self):
        self.assertEqual(build_sort(criteria(name="x", sort_by="total_goals", sort_order=1))[0],
                         {"total_goals": {"order": "asc", "missing": "_last"}})
        self.assertEqual(build_sort(criteria(name="x", sort_by="avg_performance_score"))[0],
                         {"avg_performance_score": {"order": "desc", "missing": "_last"}})

    def test_supports_only_name_search_without_per_match_filters(self):
        support = ElasticsearchAdapter.supports
        self.assertTrue(support(criteria(name="messi", position="Attack")))
        self.assertFalse(support(criteria()))
        self.assertFalse(support(criteria(name="  ")))
        for extra in ({"competition_id": "IT1"}, {"min_match_minutes": 10}, {"min_match_goals": 1}, {"min_match_score": 5.0}):
            self.assertFalse(support(criteria(name="messi", **extra)), extra)

    def test_index_definition_is_consistent(self):
        analyzers = ea.SETTINGS["analysis"]["analyzer"]
        sub = ea.MAPPINGS["properties"]["name"]["fields"]["sub"]
        self.assertIn(sub["analyzer"], analyzers)
        self.assertIn(sub["search_analyzer"], analyzers)
        tokenizer = ea.SETTINGS["analysis"]["tokenizer"]["name_ngram_tokenizer"]
        self.assertLessEqual(tokenizer["max_gram"] - tokenizer["min_gram"], ea.SETTINGS["max_ngram_diff"])
        self.assertGreaterEqual(ea.SETTINGS["max_result_window"], 100_000 + 100)      # offset сайту до 100 000
        self.assertEqual(set(ea.SORT_FIELDS) - set(ea.MAPPINGS["properties"]), set())


class HighlightTests(unittest.TestCase):
    def test_substring_case_and_accents_are_ignored(self):
        seg = highlight_name("Thomas Müller", "muller")
        self.assertEqual((plain(seg), marked(seg)), ("Thomas Müller", ["Müller"]))
        seg = highlight_name("Cristiano Ronaldo", "ONALD")
        self.assertEqual(marked(seg), ["onald"])
        self.assertEqual(plain(seg), "Cristiano Ronaldo")

    def test_several_words_and_merged_overlaps(self):
        seg = highlight_name("Lionel Andres Messi", "messi lionel")
        self.assertEqual(marked(seg), ["Lionel", "Messi"])
        seg = highlight_name("Messi", "mes ess")           # «mes» (0-3) і «ess» (1-4) зливаються в «Mess»
        self.assertEqual((marked(seg), plain(seg)), (["Mess"], "Messi"))

    def test_text_is_never_html_and_never_lost(self):
        seg = highlight_name("<b>O'Neil</b> & Co", "neil")
        self.assertEqual(plain(seg), "<b>O'Neil</b> & Co")
        self.assertEqual(marked(seg), ["Neil"])

    def test_fuzzy_match_uses_fragment_from_elasticsearch(self):
        seg = highlight_name("Lionel Messi", "mesi", "Lionel <mark>Messi</mark>")
        self.assertEqual((plain(seg), marked(seg)), ("Lionel Messi", ["Messi"]))
        seg = highlight_name("A &amp; B", "zzz", "A &amp; <mark>B</mark>")
        self.assertEqual(plain(seg), "A & B")                                     # HTML-сутності з ES розкодовано

    def test_no_match_returns_plain_name(self):
        self.assertEqual(highlight_name("Lionel Messi", "zzz"), [["Lionel Messi", False]])

    def test_single_letter_query_marks_letters_but_longer_ignore_one_letter_tokens(self):
        self.assertTrue(marked(highlight_name("Anna", "a")))
        self.assertEqual(marked(highlight_name("Anna Bo", "x o")), [])


class DocumentTests(unittest.TestCase):
    def test_to_document_keeps_catalog_fields_and_makes_dates_json_safe(self):
        doc = to_document({"player_id": 5, "name": "A B", "date_of_birth": datetime(1990, 2, 3), "appearances": [1],
                           "total_goals": 4, "_id": "x", "unknown": 1})
        self.assertEqual(doc["date_of_birth"], "1990-02-03T00:00:00")
        self.assertEqual(doc["total_goals"], 4)
        self.assertNotIn("appearances", doc)
        self.assertNotIn("unknown", doc)

    def test_players_without_id_or_name_are_skipped(self):
        self.assertIsNone(to_document({"name": "A"}))
        self.assertIsNone(to_document({"player_id": 1, "name": ""}))


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.now = [100.0]
        self.client = FakeClient()
        self.adapter = ElasticsearchAdapter(self.client, clock=lambda: self.now[0], backoff=10.0)

    def test_search_maps_hits_total_took_and_highlight(self):
        self.client.hits = [hit(1, "Lionel Messi", "Lionel <mark>Messi</mark>"), hit(2, "Messias")]
        self.client.total = 42
        out = self.adapter.search(criteria(name="messi", limit=2, offset=4))
        self.assertEqual((out.total, out.took_ms, len(out.players)), (42, 3, 2))
        self.assertEqual(marked(out.players[0]["highlight"]["name"]), ["Messi"])
        self.assertEqual(marked(out.players[1]["highlight"]["name"]), ["Messi"])
        self.assertEqual(set(out.players[0]) - {"highlight"}, set(ea.PLAYER_FIELDS))
        sent = self.client.calls[-1][1]
        self.assertEqual((sent["from_"], sent["size"], sent["track_total_hits"]), (4, 2, True))
        self.assertEqual(sent["highlight"]["encoder"], "html")

    def test_connection_failures_open_the_breaker_then_it_recovers(self):
        class ConnectionError(Exception):
            pass
        self.client.fail = ConnectionError("down")
        for _ in range(3):                                              # поріг: 3 помилки поспіль
            with self.assertRaises(SearchUnavailable):
                self.adapter.search(criteria(name="x"))
        self.assertEqual(self.adapter.breaker.state, "open")
        searches = sum(1 for c in self.client.calls if c[0] == "search")
        with self.assertRaises(SearchUnavailable):                      # вимикач відкрито: Elasticsearch навіть не турбуємо
            self.adapter.search(criteria(name="x"))
        self.assertEqual(sum(1 for c in self.client.calls if c[0] == "search"), searches)
        self.now[0] += 6                                                # пауза 10 с ще не минула
        with self.assertRaises(SearchUnavailable):
            self.adapter.search(criteria(name="x"))
        self.now[0] += 6
        self.client.fail = None
        self.assertEqual(self.adapter.search(criteria(name="x")).total, 0)   # пробний запит вдався
        self.assertEqual(self.adapter.breaker.state, "closed")

    def test_non_connection_errors_are_not_swallowed(self):
        self.client.fail = ValueError("bad query")
        with self.assertRaises(ValueError):
            self.adapter.search(criteria(name="x"))
        self.client.fail = None
        self.assertEqual(self.adapter.search(criteria(name="x")).total, 0)   # пауза не вмикалась

    def test_missing_index_is_reported_as_unavailable_without_pause(self):
        class NotFoundError(Exception):
            pass
        with patch.object(ea, "_es", type("E", (), {"NotFoundError": NotFoundError, "ConnectionError": OSError,
                                                    "ConnectionTimeout": TimeoutError, "TransportError": ConnectionAbortedError})):
            self.client.fail = NotFoundError("no index")
            with self.assertRaises(SearchUnavailable):
                self.adapter.search(criteria(name="x"))
            self.client.fail = None
            self.assertEqual(self.adapter.search(criteria(name="x")).total, 0)

    def test_status_reports_down_missing_and_ready(self):
        self.client.docs = 12
        self.assertEqual(self.adapter.status(), {"up": True, "index_exists": True, "docs": 12, "health": "green"})
        self.client.index_exists = False
        self.assertEqual(self.adapter.status()["index_exists"], False)
        class ConnectionError(Exception):
            pass
        self.client.fail = ConnectionError("down")
        self.client.index_exists = True
        self.assertEqual(self.adapter.status()["up"], False)

    def test_ensure_index_creates_once_and_can_recreate(self):
        self.client.index_exists = False
        self.assertTrue(self.adapter.ensure_index())
        create = [c for c in self.client.calls if c[0] == "create"][-1]
        self.assertEqual((create[2], create[3]), (ea.SETTINGS, ea.MAPPINGS))
        self.assertFalse(self.adapter.ensure_index())
        self.assertTrue(self.adapter.ensure_index(recreate=True))
        self.assertIn("delete", [c[0] for c in self.client.calls])

    def test_bulk_index_batches_reports_progress_and_restores_refresh(self):
        sent, progress = [], []

        class FakeHelpers:
            @staticmethod
            def bulk(client, actions, raise_on_error, stats_only):
                sent.append(list(actions))
                return len(sent[-1]), 0
        docs = [{"player_id": i, "name": f"P{i}"} for i in range(1, 8)]
        with patch.object(ea, "_helpers", FakeHelpers):
            ok, failed = self.adapter.bulk_index(iter(docs), chunk_size=3, progress=progress.append)
        self.assertEqual((ok, failed), (7, 0))
        self.assertEqual([len(b) for b in sent], [3, 3, 1])
        self.assertEqual(progress, [3, 6, 7])
        self.assertEqual(sent[0][0], {"_index": "players", "_id": 1, "_source": docs[0]})     # _id = player_id: повтор перезаписує
        settings = [c[1]["refresh_interval"] for c in self.client.calls if c[0] == "put_settings"]
        self.assertEqual(settings, ["-1", "1s"])
        self.assertEqual(self.client.calls[-1][0], "refresh")

    def test_refresh_is_restored_even_when_bulk_fails(self):
        class FakeHelpers:
            @staticmethod
            def bulk(*a, **k):
                raise RuntimeError("boom")
        with patch.object(ea, "_helpers", FakeHelpers), self.assertRaises(RuntimeError):
            self.adapter.bulk_index([{"player_id": 1, "name": "A"}])
        self.assertEqual([c[1]["refresh_interval"] for c in self.client.calls if c[0] == "put_settings"], ["-1", "1s"])

    def test_search_by_text_satisfies_the_port(self):
        self.client.hits = [hit(3, "Neuer")]
        self.client.total = 1
        players = self.adapter.search_by_text("neuer", limit=5)
        self.assertEqual([p.player_id for p in players], [3])


class RealClientWiringTests(unittest.TestCase):
    """Справжній клієнт elasticsearch-py з підставним транспортом: перевіряє, що наші виклики формують коректні HTTP-запити."""

    def setUp(self):
        if ea._es is None:
            self.skipTest("пакет elasticsearch не встановлено")
        from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
        from elasticsearch import Elasticsearch
        from elasticsearch._sync.client import Elasticsearch as _E       # noqa: F401
        self.requests, self.replies, self.index_exists = [], {}, True
        client = Elasticsearch("http://127.0.0.1:9200", request_timeout=1, max_retries=0)
        meta = ApiResponseMeta(status=200, http_version="1.1", headers=HttpHeaders({"content-type": "application/json"}),
                               duration=0.0, node=NodeConfig("http", "127.0.0.1", 9200))
        outer = self

        def perform_request(method, path, params=None, headers=None, body=None, endpoint_id=None, path_parts=None):
            outer.requests.append((method, path, params, body))
            reply = next((v for k, v in outer.replies.items() if path.endswith(k)), {})
            from elastic_transport import HeadApiResponse, ObjectApiResponse
            if method == "HEAD":
                head_meta = meta if outer.index_exists else ApiResponseMeta(
                    status=404, http_version="1.1", headers=meta.headers, duration=0.0, node=meta.node)
                return HeadApiResponse(meta=head_meta)
            return ObjectApiResponse(body=reply, meta=meta)
        client.perform_request = perform_request
        client.options = lambda **kw: client          # options() створює копію клієнта; тут потрібен той самий, з підставним транспортом
        self.client, self.adapter = client, ElasticsearchAdapter(client)

    def test_search_request_is_well_formed(self):
        self.replies["_search"] = {"took": 2, "hits": {"total": {"value": 1, "relation": "eq"},
                                                       "hits": [hit(1, "Lionel Messi", "Lionel <mark>Messi</mark>")]}}
        out = self.adapter.search(criteria(name="mesi", position="Attack", limit=7, offset=14))
        method, path, params, body = self.requests[-1]
        self.assertEqual((method, path), ("POST", "/players/_search"))
        self.assertEqual((body["from"], body["size"], body["track_total_hits"]), (14, 7, True))
        self.assertIn({"term": {"position": "Attack"}}, body["query"]["bool"]["filter"])
        self.assertEqual(body["highlight"]["fields"]["name"], {"number_of_fragments": 0})
        self.assertEqual(out.players[0]["player_id"], 1)

    def test_index_creation_and_bulk_requests(self):
        self.replies["_bulk"] = {"errors": False, "took": 1, "items": [{"index": {"status": 201}} for _ in range(3)]}
        self.index_exists = False
        self.adapter.ensure_index()
        create = [r for r in self.requests if r[0] == "PUT" and r[1] == "/players"]
        self.assertEqual(len(create), 1)
        self.assertEqual(create[0][3]["mappings"]["properties"]["name"]["fields"]["sub"]["analyzer"], "name_ngram")
        self.assertEqual(create[0][3]["settings"]["analysis"]["analyzer"]["name_ngram"]["tokenizer"], "name_ngram_tokenizer")
        ok, failed = self.adapter.bulk_index([{"player_id": i, "name": f"P{i}"} for i in (1, 2, 3)], chunk_size=10)
        self.assertEqual((ok, failed), (3, 0))
        bulk = [r for r in self.requests if r[1] == "/_bulk"]
        self.assertEqual(len(bulk), 1)
        puts = [r[3] for r in self.requests if r[1] == "/players/_settings"]
        self.assertEqual([p["refresh_interval"] if "refresh_interval" in p else p["index"]["refresh_interval"] for p in puts],
                         ["-1", "1s"])

    def test_status_calls(self):
        self.replies["_count"] = {"count": 50149}
        self.replies["_cluster/health"] = {"status": "yellow"}
        self.assertEqual(self.adapter.status(), {"up": True, "index_exists": True, "docs": 50149, "health": "yellow"})


class FakeSource:
    def __init__(self, players, fail_after=None):
        self.players, self.fail_after = players, fail_after

    def count(self):
        return len(self.players)

    def iter_players(self, batch_size=2000):
        for i, p in enumerate(self.players):
            if self.fail_after is not None and i >= self.fail_after:
                raise ConnectionError("mongo down")
            yield p


class FakeIndex:
    def __init__(self, fail=None, failed_docs=0):
        self.docs, self.created, self.recreate, self.fail, self.failed_docs = [], 0, None, fail, failed_docs

    def ensure_index(self, recreate=False):
        if self.fail:
            raise self.fail
        self.recreate = recreate
        self.created += 1
        return True

    def bulk_index(self, documents, chunk_size=2000, progress=None):
        for d in documents:
            self.docs.append(d)
            if progress and len(self.docs) % 2 == 0:
                progress(len(self.docs))
        return len(self.docs) - self.failed_docs, self.failed_docs


RAW = [{"player_id": i, "name": f"Player {i}", "appearances": [1, 2, 3]} for i in range(1, 6)]


class IndexBuilderTests(unittest.TestCase):
    def test_builds_all_players_without_appearances(self):
        index = FakeIndex()
        builder = IndexBuilder(index, FakeSource(RAW + [{"name": "no id"}]))
        builder.run()
        status = builder.status()
        self.assertEqual((status["state"], status["failed"]), ("done", 0))
        self.assertEqual([d["player_id"] for d in index.docs], [1, 2, 3, 4, 5])
        self.assertTrue(all("appearances" not in d for d in index.docs))

    def test_reports_partial_result_when_some_documents_fail(self):
        builder = IndexBuilder(FakeIndex(failed_docs=2), FakeSource(RAW))
        builder.run()
        self.assertIn("із 5", builder.status()["message"])
        self.assertEqual(builder.status()["failed"], 2)

    def test_elasticsearch_down_marks_failure(self):
        builder = IndexBuilder(FakeIndex(fail=SearchUnavailable("down")), FakeSource(RAW))
        builder.run()
        self.assertEqual((builder.status()["state"], builder.status()["message"]), ("failed", "Elasticsearch недоступний."))

    def test_mongo_failure_midway_marks_failure_not_done(self):
        builder = IndexBuilder(FakeIndex(), FakeSource(RAW, fail_after=3))
        builder.run()
        self.assertEqual(builder.status()["state"], "failed")

    def test_only_one_build_at_a_time(self):
        import threading
        gate = threading.Event()

        class SlowSource(FakeSource):
            def iter_players(self, batch_size=2000):
                gate.wait(5)
                yield from super().iter_players()
        builder = IndexBuilder(FakeIndex(), SlowSource(RAW))
        self.assertTrue(builder.start())
        self.assertFalse(builder.start())
        self.assertEqual(builder.status()["state"], "running")
        gate.set()
        builder.wait()
        self.assertEqual(builder.status()["state"], "done")


class StubEngine:
    """Підставний рушій для інтеграційних перевірок сайту."""

    def __init__(self):
        self.fail, self.calls, self.up = None, [], True
        self.players = [{**{k: None for k in ea.PLAYER_FIELDS}, "player_id": 9, "name": "Lionel Messi",
                         "citizenship": "Argentina", "position": "Attack", "market_value_eur": 5.0,
                         "highlight": {"name": [["Lionel ", False], ["Messi", True]]}}]

    supports = staticmethod(ElasticsearchAdapter.supports)

    def search(self, crit):
        self.calls.append(crit)
        if self.fail:
            raise self.fail
        return ea.SearchOutcome(players=self.players, total=1, took_ms=4)

    def status(self):
        return {"up": self.up, "index_exists": True, "docs": 3, "health": "green"}


class WebTests(unittest.TestCase):
    def setUp(self):
        db = mongomock.MongoClient().football_scouting
        db.players.insert_many([
            {"player_id": 1, "name": "Mongo Player", "position": "Attack", "citizenship": "Spain", "market_value_eur": 1.0,
             "total_matches": 0, "appearances": []},
            {"player_id": 2, "name": "Other Person", "position": "Defender", "citizenship": "Spain", "market_value_eur": 2.0,
             "total_matches": 0, "appearances": []}])
        self.db = db
        self.engine = StubEngine()
        self.app = create_app(MongoAdapter(db), search_engine=self.engine)
        self.client = self.app.test_client()
        self.journal = self.app.extensions["scouting_log"].handlers[0]

    def test_name_search_goes_to_elasticsearch_with_highlight(self):
        r = self.client.get("/api/players?name=messi&position=Attack&limit=5").json
        self.assertEqual(r["search"], {"engine": "elasticsearch", "took_ms": 4})
        self.assertEqual(r["data"][0]["player_id"], 9)
        self.assertEqual(r["data"][0]["highlight"]["name"][1], ["Messi", True])
        self.assertEqual(r["pagination"], {"offset": 0, "limit": 5, "total": 1, "has_more": False})
        crit = self.engine.calls[-1]
        self.assertEqual((crit.name, crit.position, crit.limit), ("messi", "Attack", 5))

    def test_search_without_name_stays_in_mongodb(self):
        r = self.client.get("/api/players?position=Attack").json
        self.assertEqual([p["player_id"] for p in r["data"]], [1])
        self.assertNotIn("search", r)
        self.assertEqual(self.engine.calls, [])

    def test_per_match_filters_stay_in_mongodb(self):
        r = self.client.get("/api/players?name=mongo&min_match_goals=1").json
        self.assertEqual(self.engine.calls, [])
        self.assertEqual(r["search"], {"engine": "mongodb"})

    def test_falls_back_to_mongodb_when_elasticsearch_is_down(self):
        self.engine.fail = SearchUnavailable("Elasticsearch недоступний")
        r = self.client.get("/api/players?name=mongo").json
        self.assertEqual(r["status"], "success")
        self.assertEqual([p["player_id"] for p in r["data"]], [1])
        self.assertEqual(r["search"], {"engine": "mongodb"})
        self.assertNotIn("highlight", r["data"][0])
        warnings = [e for e in self.journal.entries if "використано MongoDB" in str(e)]
        self.assertEqual(len(warnings), 1)
        self.client.get("/api/players?name=mongo")
        self.assertEqual(len([e for e in self.journal.entries if "використано MongoDB" in str(e)]), 1)   # не частіше за раз на 30 с

    def test_invalid_parameters_still_rejected_before_elasticsearch(self):
        r = self.client.get("/api/players?name=messi&min_avg_score=11")
        self.assertEqual(r.status_code, 400)
        self.assertEqual(self.engine.calls, [])

    def test_journal_mentions_engine(self):
        self.client.get("/api/players?name=messi")
        self.assertTrue(any("Elasticsearch" in str(e) and "Знайдено гравців: 1" in str(e) for e in self.journal.entries))

    def test_index_status_endpoint(self):
        d = self.client.get("/api/search-index").json["data"]
        self.assertEqual((d["configured"], d["up"], d["docs"], d["build"]), (True, True, 3, None))

    def test_not_configured(self):
        app = create_app(MongoAdapter(self.db))
        c = app.test_client()
        self.assertEqual(c.get("/api/search-index").json["data"], {"configured": False})
        self.assertEqual(c.post("/api/search-index/build").status_code, 503)
        self.assertEqual(c.get("/api/players?name=mongo").json["data"][0]["player_id"], 1)
        self.assertNotIn("search", c.get("/api/players?name=mongo").json)

    def test_build_endpoint_runs_and_rejects_parallel_start(self):
        index = FakeIndex()
        index.status = lambda: {"up": True, "index_exists": True, "docs": len(index.docs), "health": "green"}
        index.supports = ElasticsearchAdapter.supports
        app = create_app(MongoAdapter(self.db), search_engine=index, index_source=FakeSource(RAW), auto_index=False)
        c = app.test_client()
        r = c.post("/api/search-index/build", json={"recreate": True})
        self.assertEqual(r.status_code, 202)
        import time
        for _ in range(100):
            if c.get("/api/search-index").json["data"]["build"]["state"] == "done":
                break
            time.sleep(0.05)
        data = c.get("/api/search-index").json["data"]
        self.assertEqual((data["build"]["state"], data["docs"]), ("done", 5))
        self.assertTrue(index.recreate)

    def test_build_refused_when_elasticsearch_is_down(self):
        self.engine.up = False
        app = create_app(MongoAdapter(self.db), search_engine=self.engine, index_source=FakeSource(RAW), auto_index=False)
        r = app.test_client().post("/api/search-index/build")
        self.assertEqual(r.status_code, 503)

    def test_cluster_page_has_search_panel(self):
        html = self.client.get("/cluster").text
        for marker in ("es-status", "es-build", "es-rebuild", "esDocs"):
            self.assertIn(marker, html)


if __name__ == "__main__":
    unittest.main()
