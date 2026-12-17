"""Stage 12: HTTP adapter over the existing controller/service/repository layers."""
from __future__ import annotations

import atexit
import json
import logging
import math
import os
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from time import monotonic
from dataclasses import replace
from datetime import date, datetime

from flask import Flask, g, jsonify, make_response, render_template, request
from flask.json.provider import DefaultJSONProvider
from pymongo.errors import PyMongoError

from command_service.adapters.inbound.controllers import PlayerQueryController
from command_service.adapters.outbound.repository_factory import create_repository
from command_service.adapters.outbound.shard_failover import ShardFailoverRepository, default_db_factory
from command_service.adapters.outbound.graph_source import MongoGraphSource
from command_service.adapters.outbound.neo4j_adapter import GraphUnavailable, Neo4jAdapter
from command_service.adapters.outbound.redis_adapter import RedisAdapter
from command_service.application.graph_projection import GraphBuilder
from command_service.application.dossier_cache import DossierCache, Loaded
from command_service.adapters.outbound.elastic_adapter import ElasticsearchAdapter, SearchUnavailable
from command_service.adapters.outbound.player_source import MongoPlayerSource
from command_service.application.search_indexing import IndexBuilder
from command_service.report_store import ReportStore
from command_service.traffic import (
    READ_MAX, READ_MIN, WRITE_CONCERNS, WRITE_MAX, WRITE_MIN, HttpRequester, TrafficError, TrafficHub, validate_rate,
)
from command_service.application.services import (
    AppearanceService, PlayerFacade, PlayerProfileService, ScoutingService,
)
from command_service import cluster_status, health as health_report, search_stats as search_stats_module
from command_service.config import MongoSettings, create_mongo_client
from command_service.dto import PlayerFilterCriteria
from command_service.web_logging import install_logging


class ISOJSONProvider(DefaultJSONProvider):
    @staticmethod
    def default(value):
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        return DefaultJSONProvider.default(value)


def build_controller(repository, on_appearance_saved=None, graph=None):
    # The UI reads football data only; query telemetry is disabled to avoid writes.
    profiles = PlayerProfileService(repository, enable_telemetry=False)
    facade = PlayerFacade(
        profiles, AppearanceService(repository, on_saved=on_appearance_saved),
        ScoutingService(graph if graph is not None else Neo4jAdapter()),
        repository, enable_telemetry=False,
    )
    return PlayerQueryController(facade, profile_service=profiles)


# Вкладки єдиного сайту: (ключ, назва, адреса, технічна). Спочатку робочі вкладки, потім технічні.
TABS = (
    ("catalog", "Каталог", "/", False),
    ("spark", "Spark", "/spark", False),
    ("dashboard", "Панель", "/dashboard", True),
    ("cluster", "Кластер", "/cluster", True),
    ("health", "Здоров'я", "/health", True),
    ("load", "Навантаження", "/load", True),
    ("logs", "Журнал подій", "/logs", True),
)
SPARK_TIMEOUT_SEC = 5
SPARK_RUN_TIMEOUT_SEC = 10


def spark_call(base_url, path, payload=None, timeout=SPARK_TIMEOUT_SEC):
    """Викликає API контейнера Spark. Повертає (HTTP-код, словник). Помилки мережі -> 502."""
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        base_url.rstrip("/") + path, data=data,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:   # Spark відповів помилкою (400, 404, 409 ...) - передаємо як є
        try:
            return exc.code, json.loads(exc.read().decode("utf-8"))
        except (ValueError, OSError):
            return 502, {"status": "unavailable", "message": "Spark повернув некоректну відповідь."}
    except (urllib.error.URLError, OSError, ValueError):
        return 502, {"status": "unavailable",
                     "message": "Spark недоступний. Перевірте, що контейнер spark запущено."}


def create_app(repository=None, spark_api_url=None, cluster_probe=None, shard_db_factory=None,
               dossier_cache=None, traffic=None, report_store=None, search_engine=None, index_source=None,
               auto_index=None, graph=None, graph_source=None, auto_graph=None):
    app = Flask(__name__)
    app.json = ISOJSONProvider(app)
    app.json.ensure_ascii = False
    repository_given = repository is not None
    if repository is None:
        settings = replace(MongoSettings.from_env(), server_selection_timeout_ms=3000)
        # Етап 17: pymongo або ODM залежно від REPOSITORY_BACKEND
        repository, close_repository = create_repository(settings)
        atexit.register(close_repository)
    base_repository = repository
    # Перевірка здоров'я шардів і резервне читання працюють лише для власного підключення
    # до кластера (або коли тест підставив cluster_probe).
    health_enabled = (not repository_given) or cluster_probe is not None
    if health_enabled:
        # Коли шард повністю недоступний, читаємо живі шарди напряму, повз mongos.
        repository = ShardFailoverRepository(
            repository, lambda force=False: shard_state(force),
            shard_db_factory or default_db_factory(MongoSettings.from_env().db_name))
    # Кеш досьє в Redis: без REDIS_URL (або без самого Redis) кешу просто немає.
    if dossier_cache is None:
        dossier_cache = DossierCache(RedisAdapter.from_env())
    # Neo4j: граф гравців, клубів і турнірів (аналоги, партнери, шлях між гравцями). Без NEO4J_URI графа немає.
    if graph is None:
        graph = Neo4jAdapter.from_env()
    controller = build_controller(repository, on_appearance_saved=dossier_cache.invalidate_player, graph=graph)
    scouting = controller.player_facade.scouting_service
    install_logging(app, base_repository)
    if graph_source is None and graph is not None and not repository_given:
        graph_source = MongoGraphSource.from_env()
    graph_builder = (GraphBuilder(graph, graph_source, app.extensions["scouting_log"])
                     if graph is not None and graph_source is not None else None)
    if graph_builder is not None and (auto_graph if auto_graph is not None else not repository_given):
        def auto_build_graph():
            # Neo4j стартує довше за сайт: чекаємо до 5 хвилин і будуємо граф, лише якщо він порожній.
            for _ in range(30):
                info = graph.status()
                if info["up"]:
                    if info.get("players", 0) == 0:
                        graph_builder.start()
                    return
                time.sleep(10)
        threading.Thread(target=auto_build_graph, name="auto-graph", daemon=True).start()
    # Elasticsearch: швидкий нечіткий пошук за іменем. Без ELASTICSEARCH_URL (або коли він недоступний) каталог шукає в MongoDB.
    if search_engine is None:
        search_engine = ElasticsearchAdapter.from_env()
    if index_source is None and search_engine is not None and not repository_given:
        index_source = MongoPlayerSource.from_env()
    index_builder = (IndexBuilder(search_engine, index_source, app.extensions["scouting_log"])
                     if search_engine is not None and index_source is not None else None)
    fallback_note = {"at": 0.0}

    def note_fallback(reason):
        # Не частіше разу на 30 с, щоб журнал не заповнився, поки Elasticsearch недоступний.
        now = time.monotonic()
        if now - fallback_note["at"] > 30:
            fallback_note["at"] = now
            app.extensions["scouting_log"].warning("Пошук · %s, використано MongoDB", reason)

    if index_builder is not None and (auto_index if auto_index is not None else not repository_given):
        def auto_build():
            # Elasticsearch стартує довше за сайт: чекаємо до 5 хвилин і будуємо індекс, лише якщо він порожній.
            for _ in range(30):
                info = search_engine.status()
                if info["up"]:
                    if info["docs"] == 0:
                        index_builder.start()
                    return
                time.sleep(10)
        threading.Thread(target=auto_build, name="auto-index", daemon=True).start()
    # Circuit breaker'и Redis, Elasticsearch і Neo4j: кожну зміну стану пишемо в журнал подій.
    breakers = {"redis": getattr(dossier_cache.store, "breaker", None),
                "elasticsearch": getattr(search_engine, "breaker", None),
                "neo4j": getattr(graph, "breaker", None)}
    breaker_names = {"closed": "закрито (працює)", "open": "відкрито (компонент вимкнено)",
                     "half_open": "напівзакрито (пробний запит)"}

    def log_breaker(name, old, new):
        journal = app.extensions["scouting_log"]
        snap = breakers[name].snapshot()
        text = f"Circuit breaker «{name}»: {breaker_names.get(new, new)}"
        if new == "open":
            journal.warning("%s · збоїв поспіль: %s, остання помилка: %s", text, snap["consecutive_failures"], snap["last_error"] or "—")
        else:
            journal.info("%s", text)

    for breaker_name, breaker in breakers.items():
        if breaker is not None:
            breaker.on_change = log_breaker

    spark_url = spark_api_url or os.getenv("SPARK_API_URL", "http://127.0.0.1:8767")

    # Спільні для всіх сторінок змінні шаблону base.html: перелік вкладок і активна вкладка.
    tab_by_endpoint = {"index": "catalog", "spark_page": "spark", "cluster_page": "cluster", "logs": "logs",
                       "load_page": "load", "dashboard_page": "dashboard", "health_page": "health"}

    @app.context_processor
    def tab_context():
        return {"tabs": [{"key": k, "title": t, "url": u, "tech": tech} for k, t, u, tech in TABS],
                "active": tab_by_endpoint.get(request.endpoint)}

    def respond(result):
        status = result.get("status")
        if status == "error":
            # Existing controllers may include driver exception text. Do not expose it.
            return jsonify(status="error", message="База даних тимчасово недоступна. Перевірте MongoDB і повторіть запит."), 503
        code = {"success": 200, "not_found": 404, "validation_error": 400}.get(status, 500)
        return jsonify(result), code

    def integer(key, default, minimum, maximum):
        raw = request.args.get(key)
        try:
            value = default if raw is None else int(raw)
        except (TypeError, ValueError):
            raise ValueError(f"Поле {key} має бути цілим числом.") from None
        if not minimum <= value <= maximum:
            raise ValueError(f"Поле {key}: допустимий діапазон {minimum}–{maximum}.")
        return value

    # Стан кластера: для вкладки «Кластер» і для попередження про недоступні шарди.
    def probe_cluster(counts=True, config=False):
        if cluster_probe is not None:
            return cluster_probe()
        settings = replace(MongoSettings.from_env(), server_selection_timeout_ms=3000)
        client = create_mongo_client(settings)
        try:
            return cluster_status.collect(client, settings.db_name, with_counts=counts, with_config=config)
        finally:
            client.close()

    health_cache = {}

    def shard_state(force=False):
        """
        Недоступні шарди й адреси вузлів кожного шарда (кеш 5 с).
        None, якщо перевірку вимкнено або стан невідомий.
        """
        if not health_enabled:
            return None
        if force or monotonic() >= health_cache.get("expires", 0):
            try:
                data = probe_cluster(counts=False)
                value = {**cluster_status.degraded(data), "hosts": cluster_status.shard_hosts(data)}
            except PyMongoError:
                value = None
            health_cache.update(value=value, expires=monotonic() + 5)
        return health_cache["value"]

    def shard_health():
        """Лише те, що показуємо користувачу в банері."""
        state = shard_state()
        return None if state is None else {k: state[k] for k in ("unavailable", "read_only")}

    country_cache = {}

    def countries():
        if monotonic() >= country_cache.get("expires", 0):
            try:
                names = repository.list_citizenships()
            except PyMongoError:
                # distinct не має режиму часткових результатів: при недоступному шарді
                # лишаємо останній успішно завантажений список, щоб форми не ламались.
                if "names" not in country_cache:
                    raise
                country_cache["expires"] = monotonic() + 15
                return country_cache["names"]
            country_cache.update(names={v.casefold(): v for v in names}, expires=monotonic() + 60)
        return country_cache["names"]

    def invalid(field, message):
        g.filter_error = message
        g.field = field
        raise ValueError(message)

    @app.get("/")
    def index():
        try:
            options = list(countries().values())
        except PyMongoError:
            app.extensions["scouting_log"].error("Не вдалося завантажити список країн")
            options = []
        return render_template("index.html", countries=options)

    search_stats = app.extensions["search_stats"] = search_stats_module.SearchStats()

    @app.before_request
    def search_started():
        g.search_t0 = time.perf_counter()

    @app.after_request
    def search_recorded(response):
        if request.endpoint != "players" or request.headers.get("X-Load-Test"):
            return response
        total = g.get("player_total")
        if total is None and response.status_code < 400:
            body = response.get_json(silent=True) or {}
            total = (body.get("pagination") or {}).get("total", body.get("count"))
        search_stats.record(search_stats_module.describe(request.args), search_stats_module.classify(response.status_code, total),
                            total, (time.perf_counter() - g.get("search_t0", time.perf_counter())) * 1000,
                            g.get("search_engine") or "MongoDB")
        return response

    @app.get("/api/search-stats")
    def search_stats_api():
        try:
            limit = integer("limit", 20, 1, 100)
        except ValueError as exc:
            return jsonify(status="validation_error", message=str(exc)), 400
        return jsonify(status="success", data=search_stats.snapshot(limit))

    @app.post("/api/search-stats/reset")
    def search_stats_reset():
        search_stats.reset()
        return jsonify(status="success", data=search_stats.snapshot())

    @app.get("/api/players")
    def players():
        allowed = set(PlayerFilterCriteria.__dataclass_fields__)
        try:
            if set(request.args) - allowed or any(len(request.args.getlist(k)) != 1 for k in request.args):
                raise ValueError("Невідомі або повторені параметри запиту.")
            values = {}
            int_fields = {"current_club_id", "min_match_minutes", "min_match_goals"}
            choices = {
                "position": ({"Goalkeeper", "Defender", "Midfield", "Attack", "Missing"}, "Виберіть позицію зі списку."),
                "foot": ({"left", "right", "both", "Missing"}, "Виберіть робочу ногу зі списку."),
            }
            for key in allowed - {"offset", "limit", "sort_order"}:
                raw = request.args.get(key, "").strip()
                if raw:
                    if key in choices and raw not in choices[key][0]:
                        invalid(key, choices[key][1])
                    if key == "name" and not any(c.isalpha() for c in raw):
                        invalid(key, "Ім’я гравця має містити хоча б одну літеру.")
                    if key == "citizenship":
                        raw = countries().get(raw.casefold())
                        if not raw:
                            invalid(key, "Введіть коректну назву країни або виберіть її зі списку.")
                    if key in {"min_market_value_eur", "max_market_value_eur", "min_avg_score", "min_match_score"}:
                        try:
                            score = float(raw.replace(",", "."))
                        except ValueError:
                            score = None
                        bad = score is None or not math.isfinite(score) or score < 0 or "_" in raw
                        if key.endswith("_score"):
                            if bad or score > 10:
                                invalid(key, "Рейтинг має бути в межах від 0 до 10.")
                        elif bad:
                            invalid(key, "Ринкова вартість має бути невід’ємним числом.")
                        values[key] = score
                        continue
                    try:
                        values[key] = int(raw) if key in int_fields else raw
                    except ValueError:
                        raise ValueError(f"Некоректне числове поле {key}.") from None
            if values.get("min_market_value_eur", 0) > values.get("max_market_value_eur", math.inf):
                invalid("max_market_value_eur", "Мінімальна вартість перевищує максимальну.")
            criteria = PlayerFilterCriteria(
                **values, offset=integer("offset", 0, 0, 100_000),
                limit=integer("limit", 20, 1, 100), sort_order=integer("sort_order", -1, -1, 1),
            )
            if search_engine is not None and search_engine.supports(criteria):
                try:
                    PlayerProfileService.validate_filter(criteria)
                    found = search_engine.search(criteria)
                except SearchUnavailable as exc:
                    note_fallback(str(exc))
                else:
                    g.search_engine = "Elasticsearch"
                    g.player_total = found.total
                    return respond({
                        "status": "success", "data": found.players, "count": len(found.players),
                        "pagination": {"offset": criteria.offset, "limit": criteria.limit, "total": found.total,
                                       "has_more": criteria.offset + len(found.players) < found.total},
                        "search": {"engine": "elasticsearch", "took_ms": found.took_ms}})
            result = controller.list_players(criteria)
            if result["status"] == "success" and criteria.name and search_engine is not None:
                result["search"] = {"engine": "mongodb"}
            if result["status"] == "success" and hasattr(repository, "count_players"):
                try:
                    result["pagination"]["total"] = repository.count_players(criteria)
                except PyMongoError:
                    app.extensions["scouting_log"].warning("Не вдалося підрахувати кількість гравців")
            if result["status"] == "success":
                lost = shard_health()
                if lost and (lost["unavailable"] or lost["read_only"]):
                    result["degraded"] = lost
                    if lost["unavailable"]:
                        app.extensions["scouting_log"].warning(
                            "Каталог · неповні результати, недоступні шарди: %s", ", ".join(lost["unavailable"]))
            if result["status"] == "success":
                g.player_total = result["pagination"].get("total")
            return respond(result)
        except PyMongoError:
            return respond({"status": "error"})
        except ValueError as exc:
            return jsonify(status="validation_error", message=str(exc), field=g.get("field")), 400

    @app.get("/api/players/<int:player_id>")
    def player(player_id):
        try:
            if player_id < 1 or set(request.args) - {"appearances_limit", "appearances_offset"} or any(len(request.args.getlist(k)) > 1 for k in request.args):
                raise ValueError("Некоректні параметри досьє.")
            limit = integer("appearances_limit", 20, 1, 100)
            offset = integer("appearances_offset", 0, 0, 100_000)
            loaded = {}

            def load():
                result = controller.get_player(player_id, appearances_limit=limit, appearances_offset=offset)
                if result.get("status") == "success":
                    total = result["data"]["total_matches"]
                    result["pagination"] = {"offset": offset, "limit": limit, "total": total, "has_more": offset + limit < total}
                loaded["result"] = result
                # Помилки й неповні відповіді (шард недоступний) в кеш не кладемо.
                health = shard_health() or {}
                complete = not health.get("unavailable") and not health.get("read_only")
                # Досьє без аналогів через збій Neo4j не кешуємо: інакше воно б трималося без них увесь TTL.
                if graph is not None and "tactical_analogs_unavailable" in (result.get("data") or {}).get("warnings", []):
                    complete = False
                return Loaded(app.json.dumps(result), result.get("status") == "success" and complete)

            payload, source = dossier_cache.get_or_load(player_id, f"l{limit}o{offset}", load)
            g.cache_source = source
            if source in ("miss", "off") and "result" in loaded:
                result = loaded["result"]
                if result.get("status") == "success":
                    result["cache"] = source
                response = make_response(respond(result))
            else:                                    # відповідь із кешу: це завжди успішне досьє
                data = json.loads(payload)
                data["cache"] = source
                response = make_response(jsonify(data))
            response.headers["X-Cache"] = source.upper()
            return response
        except ValueError as exc:
            return jsonify(status="validation_error", message=str(exc)), 400

    # ---------------- керування кешем (вкладка «Кластер») ----------------
    @app.get("/api/cache")
    def cache_status():
        return jsonify(status="success", data=dossier_cache.status())

    @app.post("/api/cache")
    def cache_update():
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or not payload:
            return jsonify(status="invalid", message="Очікується JSON: ttl, clear або reset_stats."), 400
        log = app.extensions["scouting_log"]
        if "ttl" in payload:
            raw = payload["ttl"]
            if isinstance(raw, bool) or not isinstance(raw, (int, str)) or not str(raw).strip().lstrip("-").isdigit():
                return jsonify(status="invalid", field="ttl", message="TTL має бути цілим числом секунд."), 400
            value = int(raw)
            if not 0 <= value <= 3600:
                return jsonify(status="invalid", field="ttl", message="TTL: від 0 (кеш вимкнено) до 3600 секунд."), 400
            if not dossier_cache.available:
                return jsonify(status="unavailable", message="Redis не підключено (не задано REDIS_URL)."), 503
            dossier_cache.set_ttl(value)
            log.info("Кеш досьє · TTL змінено на %s с%s", value, " (кеш вимкнено)" if value == 0 else "")
        if payload.get("clear"):
            log.info("Кеш досьє · очищено, видалено ключів: %s", dossier_cache.clear())
        if payload.get("reset_stats") and dossier_cache.available:
            dossier_cache.store.reset_stats()
        return jsonify(status="success", data=dossier_cache.status())

    # ---------------- вкладка «Spark» ----------------
    # Браузер говорить лише з цим сайтом; сервер сам звертається до контейнера Spark.
    @app.get("/spark")
    def spark_page():
        return render_template("spark.html")

    @app.get("/api/spark/countries")
    def spark_countries():
        # Країни беремо з бази сайту: вкладка Spark працює з тим самим списком, що й каталог.
        try:
            return jsonify(available=True, countries=sorted(countries().values()))
        except PyMongoError:
            return jsonify(available=False, countries=[])

    @app.post("/api/spark/run")
    def spark_run():
        payload = request.get_json(silent=True)
        payload = dict(payload) if isinstance(payload, dict) else {}
        raw = str(payload.get("country") or "").strip()
        if raw:
            try:
                known = countries()
            except PyMongoError:
                known = None
            if known is not None:   # якщо база недоступна, країну перевірить сам Spark
                canonical = known.get(raw.casefold())
                if not canonical:
                    return jsonify(status="invalid", field="country",
                                   message="Введіть коректну назву країни або виберіть її зі списку."), 400
                payload["country"] = canonical
        code, body = spark_call(spark_url, "/api/spark/run", payload, SPARK_RUN_TIMEOUT_SEC)
        log = app.extensions["scouting_log"]
        if code == 202:
            log.info("Spark · запуск map-reduce · країна: %s", payload.get("country") or "усі")
        elif code == 502:
            log.error("Spark · контейнер недоступний")
        else:
            log.warning("Spark · запуск відхилено (HTTP %s)", code)
        return jsonify(body), code

    @app.get("/api/spark/status")
    def spark_status():
        code, body = spark_call(spark_url, "/api/spark/status")
        return jsonify(body), code

    @app.get("/api/spark/result")
    def spark_result():
        code, body = spark_call(spark_url, "/api/spark/result")
        return jsonify(body), code

    # ---------------- вкладка «Кластер» ----------------
    @app.get("/cluster")
    def cluster_page():
        return render_template("cluster.html")

    @app.get("/api/cluster")
    def cluster_api():
        try:
            return jsonify(status="success", data=probe_cluster())
        except PyMongoError:
            app.extensions["scouting_log"].error("Кластер · не вдалося отримати стан")
            return jsonify(status="error", message="Не вдалося отримати стан кластера: MongoDB недоступна."), 503

    # ---------------- граф (Neo4j) ----------------
    def graph_down(what):
        return jsonify(status="unavailable", message=what), 503

    @app.get("/api/graph")
    def graph_status():
        if graph is None:
            return jsonify(status="success", data={"configured": False})
        build = graph_builder.status() if graph_builder is not None else None
        return jsonify(status="success", data={"configured": True, **graph.status(), "build": build})

    @app.post("/api/graph/build")
    def graph_build():
        if graph is None or graph_builder is None:
            return graph_down("Neo4j не підключено (змінна NEO4J_URI не задана).")
        if not graph.status()["up"]:
            return graph_down("Neo4j не відповідає.")
        payload = request.get_json(silent=True)
        recreate = bool(payload.get("recreate")) if isinstance(payload, dict) else False
        if not graph_builder.start(recreate=recreate):
            return jsonify(status="busy", message="Граф уже будується.", data=graph_builder.status()), 409
        return jsonify(status="success", data=graph_builder.status()), 202

    @app.get("/api/players/<int:player_id>/teammates")
    def player_teammates(player_id):
        try:
            if set(request.args) - {"limit"}:
                raise ValueError("Некоректні параметри.")
            limit = integer("limit", 10, 1, 50)
        except ValueError as exc:
            return jsonify(status="validation_error", message=str(exc)), 400
        if graph is None:
            return graph_down("Neo4j не підключено.")
        try:
            return jsonify(status="success", data=scouting.find_teammates(player_id, limit=limit))
        except GraphUnavailable as exc:
            app.extensions["scouting_log"].warning("Граф · партнери по клубу недоступні: %s", exc)
            return graph_down("Граф тимчасово недоступний.")

    @app.get("/api/graph/path")
    def graph_path():
        if set(request.args) != {"from", "to"} or any(len(request.args.getlist(k)) > 1 for k in request.args):
            return jsonify(status="validation_error", message="Вкажіть два номери гравців: from і to."), 400
        try:
            ids = [int(request.args[k]) for k in ("from", "to")]
        except ValueError:
            return jsonify(status="validation_error", message="Номери гравців мають бути цілими числами."), 400
        if min(ids) < 1:
            return jsonify(status="validation_error", message="Номер гравця має бути додатним цілим числом."), 400
        if graph is None:
            return graph_down("Neo4j не підключено.")
        try:
            nodes = scouting.connection_path(*ids)
        except GraphUnavailable as exc:
            app.extensions["scouting_log"].warning("Граф · пошук шляху недоступний: %s", exc)
            return graph_down("Граф тимчасово недоступний.")
        if nodes is None:
            return jsonify(status="not_found", message="Між цими гравцями немає зв'язку через клуби."), 404
        return jsonify(status="success", data=nodes)

    # ---------------- пошуковий індекс (Elasticsearch) ----------------
    @app.get("/api/search-index")
    def search_index_status():
        if search_engine is None:
            return jsonify(status="success", data={"configured": False})
        info = search_engine.status()
        build = index_builder.status() if index_builder is not None else None
        return jsonify(status="success", data={"configured": True, **info, "build": build})

    @app.post("/api/search-index/build")
    def search_index_build():
        if search_engine is None or index_builder is None:
            return jsonify(status="unavailable", message="Elasticsearch не підключено (змінна ELASTICSEARCH_URL не задана)."), 503
        if not search_engine.status()["up"]:
            return jsonify(status="unavailable", message="Elasticsearch не відповідає."), 503
        payload = request.get_json(silent=True)
        recreate = bool(payload.get("recreate")) if isinstance(payload, dict) else False
        if not index_builder.start(recreate=recreate):
            return jsonify(status="busy", message="Індекс уже будується.", data=index_builder.status()), 409
        return jsonify(status="success", data=index_builder.status()), 202

    # ---------------- вкладки «Навантаження» і «Панель» ----------------
    if traffic is not None:
        hub = traffic
    elif report_store is not None:
        hub = TrafficHub(report_store, logger=app.extensions["scouting_log"])
    elif not repository_given:
        hub = TrafficHub(ReportStore.from_env(), logger=app.extensions["scouting_log"])
    else:
        hub = None      # у тестах без підставної бази навантаження вимкнене

    def hub_or_503():
        if hub is None:
            return None, (jsonify(status="unavailable", message="Навантаження недоступне: немає підключення до бази."), 503)
        return hub, None

    def parse_toggle(payload, low, high):
        if not isinstance(payload, dict):
            raise TrafficError("body", "Очікується JSON.")
        running = payload.get("running")
        if not isinstance(running, bool):
            raise TrafficError("running", "Поле running має бути true або false.")
        rate = validate_rate(payload.get("rate"), low, high)
        return running, rate

    # ---------------- вкладка «Здоров'я» ----------------
    report_cache = {"expires": 0.0, "value": None}
    report_lock = threading.Lock()

    def snapshot_health():
        """Опитує всі компоненти паралельно (кожне опитування має короткий тайм-аут) і будує зведення."""
        def mongo():
            started = time.monotonic()
            try:
                return probe_cluster(counts=False, config=True), "", round((time.monotonic() - started) * 1000)
            except PyMongoError as exc:
                return None, type(exc).__name__, None

        def spark():
            code, body = spark_call(spark_url, "/api/spark/status", timeout=2)
            return code == 200, "" if code == 200 else (body.get("message", "") if isinstance(body, dict) else "")

        with ThreadPoolExecutor(max_workers=5) as pool:
            f_mongo, f_spark = pool.submit(mongo), pool.submit(spark)
            f_redis = pool.submit(dossier_cache.status)
            f_es = pool.submit(search_engine.status) if search_engine is not None else None
            f_graph = pool.submit(graph.status) if graph is not None else None
            cluster, error, latency = f_mongo.result()
            spark_ok, spark_error = f_spark.result()
            redis_info, es_info = f_redis.result(), f_es.result() if f_es else None
            graph_info = f_graph.result() if f_graph else None
        writer = hub.writer.snapshot() if hub is not None else None

        def breaker_of(name):
            return breakers[name].snapshot() if breakers[name] is not None else None

        report = health_report.build(
            cluster=cluster, cluster_error=error, mongos_ms=latency, redis=redis_info, redis_breaker=breaker_of("redis"),
            elastic=es_info, elastic_breaker=breaker_of("elasticsearch"), graph=graph_info,
            graph_breaker=breaker_of("neo4j"), spark_ok=spark_ok, spark_error=spark_error, writer=writer)
        report["checked_at"] = time.time()
        return report

    @app.get("/health")
    def health_page():
        return render_template("health.html")

    @app.get("/api/health")
    def health_api():
        # Кілька відкритих вкладок не повинні множити опитування: результат живе 1 с.
        with report_lock:
            if time.monotonic() >= report_cache["expires"]:
                report_cache.update(value=snapshot_health(), expires=time.monotonic() + 1.0)
            return jsonify(status="success", data=report_cache["value"])

    @app.get("/load")
    def load_page():
        return render_template("load.html", write_limits=(WRITE_MIN, WRITE_MAX), read_limits=(READ_MIN, READ_MAX))

    @app.get("/dashboard")
    def dashboard_page():
        return render_template("dashboard.html")

    @app.post("/api/load/write")
    def load_write():
        h, error = hub_or_503()
        if error:
            return error
        payload = request.get_json(silent=True)
        try:
            running, rate = parse_toggle(payload, WRITE_MIN, WRITE_MAX)
            concern = str(payload.get("write_concern", "majority"))
            if concern not in WRITE_CONCERNS:
                raise TrafficError("write_concern", "Гарантія запису: majority або 1.")
            h.set_write(running, rate, concern)
        except TrafficError as exc:
            return jsonify(status="invalid", field=exc.field, message=str(exc)), 400
        return jsonify(status="success", data=h.status()), 200

    @app.post("/api/load/read")
    def load_read():
        h, error = hub_or_503()
        if error:
            return error
        payload = request.get_json(silent=True)
        try:
            running, rate = parse_toggle(payload, READ_MIN, READ_MAX)
            # Запити йдуть до самого сайту, на його власний порт.
            port = int(request.environ.get("SERVER_PORT") or 5000)
            # Поки йде читання, не засмічуємо консоль контейнера рядком про кожен запит.
            logging.getLogger("werkzeug").setLevel(logging.WARNING if running else logging.INFO)
            h.set_read(running, rate, h.reader_requester or HttpRequester("127.0.0.1", port))
        except TrafficError as exc:
            return jsonify(status="invalid", field=exc.field, message=str(exc)), 400
        return jsonify(status="success", data=h.status()), 200

    @app.post("/api/load/clear")
    def load_clear():
        h, error = hub_or_503()
        if error:
            return error
        try:
            h.clear()
        except RuntimeError as exc:
            return jsonify(status="busy", message=str(exc)), 409
        except PyMongoError:
            return jsonify(status="error", message="Не вдалося очистити колекцію: MongoDB недоступна."), 503
        return jsonify(status="success", data=h.status()), 200

    @app.post("/api/load/stop")
    def load_stop():
        h, error = hub_or_503()
        if error:
            return error
        h.stop_all()
        return jsonify(status="success", data=h.status()), 200

    @app.get("/api/load/status")
    def load_status():
        h, error = hub_or_503()
        if error:
            return error
        try:
            since = max(0, int(request.args.get("since", 0)))
        except ValueError:
            since = 0
        return jsonify(status="success", data=h.status(since))

    @app.errorhandler(404)
    def missing(_error):
        if request.path.startswith("/api/"):
            return jsonify(status="not_found", message="Ресурс не знайдено."), 404
        return "Сторінку не знайдено", 404

    return app


if __name__ == "__main__":
    create_app().run(host="127.0.0.1", port=5000, debug=False)
