"""Stage 12: HTTP adapter over the existing controller/service/repository layers."""
from __future__ import annotations

import atexit
import math
from time import monotonic
from dataclasses import replace
from datetime import date, datetime

from flask import Flask, g, jsonify, render_template, request
from flask.json.provider import DefaultJSONProvider
from pymongo.errors import PyMongoError

from command_service.adapters.inbound.controllers import PlayerQueryController
from command_service.adapters.outbound.repository_factory import create_repository
from command_service.adapters.outbound.neo4j_adapter import Neo4jAdapter
from command_service.application.services import (
    AppearanceService, PlayerFacade, PlayerProfileService, ScoutingService,
)
from command_service.config import MongoSettings
from command_service.dto import PlayerFilterCriteria
from command_service.web_logging import install_logging


class ISOJSONProvider(DefaultJSONProvider):
    @staticmethod
    def default(value):
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        return DefaultJSONProvider.default(value)


def build_controller(repository):
    # The UI reads football data only; query telemetry is disabled to avoid writes.
    profiles = PlayerProfileService(repository, enable_telemetry=False)
    facade = PlayerFacade(
        profiles, AppearanceService(repository), ScoutingService(Neo4jAdapter()),
        repository, enable_telemetry=False,
    )
    return PlayerQueryController(facade, profile_service=profiles)


def create_app(repository=None):
    app = Flask(__name__)
    app.json = ISOJSONProvider(app)
    app.json.ensure_ascii = False
    if repository is None:
        settings = replace(MongoSettings.from_env(), server_selection_timeout_ms=3000)
        # Етап 17: pymongo або ODM залежно від REPOSITORY_BACKEND
        repository, close_repository = create_repository(settings)
        atexit.register(close_repository)
    controller = build_controller(repository)
    install_logging(app, repository)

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

    country_cache = {}

    def countries():
        if monotonic() >= country_cache.get("expires", 0):
            names = repository.list_citizenships()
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
            result = controller.list_players(criteria)
            if result["status"] == "success" and hasattr(repository, "count_players"):
                try:
                    result["pagination"]["total"] = repository.count_players(criteria)
                except PyMongoError:
                    app.extensions["scouting_log"].warning("Не вдалося підрахувати кількість гравців")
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
            result = controller.get_player(player_id, appearances_limit=limit, appearances_offset=offset)
            if result.get("status") == "success":
                total = result["data"]["total_matches"]
                result["pagination"] = {"offset": offset, "limit": limit, "total": total, "has_more": offset + limit < total}
            return respond(result)
        except ValueError as exc:
            return jsonify(status="validation_error", message=str(exc)), 400

    @app.errorhandler(404)
    def missing(_error):
        if request.path.startswith("/api/"):
            return jsonify(status="not_found", message="Ресурс не знайдено."), 404
        return "Сторінку не знайдено", 404

    return app


if __name__ == "__main__":
    create_app().run(host="127.0.0.1", port=5000, debug=False)
