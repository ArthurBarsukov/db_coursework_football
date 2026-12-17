"""Single-process service log for the local Flask UI."""
import json
import logging
from collections import deque
from datetime import datetime, timezone
from threading import Condition
from time import perf_counter

from flask import Response, g, jsonify, render_template, request

LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


class Journal(logging.Handler):
    def __init__(self, capacity=500):
        super().__init__("INFO")
        self.entries = deque(maxlen=capacity)
        self.changed = Condition()
        self.version = 0

    def configure(self, level):
        with self.changed:
            self.setLevel(level)
            self.version += 1
            self.changed.notify_all()

    def emit(self, record):
        with self.changed:
            self.version += 1
            self.entries.append({
                "id": self.version,
                "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
                "level": record.levelname,
                "message": record.getMessage(),
                "status": getattr(record, "status", None),
                "ms": getattr(record, "ms", None),
            })
            self.changed.notify_all()

    def stream(self):
        # Reconnecting clients receive a fresh snapshot, then only deltas.
        cursor = -1
        while True:
            with self.changed:
                updated = self.changed.wait_for(lambda: self.version != cursor, timeout=15)
                if updated:
                    batch = {
                        "reset": cursor < 0,
                        "capacity": self.entries.maxlen,
                        "level": logging.getLevelName(self.level),
                        "entries": [row for row in self.entries if row["id"] > cursor],
                    }
                    cursor = self.version
            if updated:
                yield "data: " + json.dumps(batch, ensure_ascii=False) + "\n\n"
            else:
                yield ": keep-alive\n\n"


def install_logging(app, repository):
    journal = Journal()
    logger = logging.Logger("scouting.web", logging.DEBUG)
    logger.addHandler(journal)
    app.extensions["scouting_log"] = logger

    @app.before_request
    def begin_request():
        if request.headers.get("X-Load-Test"):
            return          # запити тесту навантаження не потрапляють у журнал (їх тисячі)
        if request.endpoint in {"players", "player", "index"}:
            g.started = perf_counter()
            if request.endpoint != "index":
                logger.debug("Початок запиту · %s · %s · параметрів: %d",
                             type(repository).__name__, request.url_rule.rule, len(request.args))

    @app.after_request
    def record_result(response):
        if "started" not in g:
            return response
        code = response.status_code
        severity = logging.ERROR if code >= 500 else logging.WARNING if code >= 400 else logging.INFO
        action = {"index": "Каталог", "players": "Пошук гравців", "player": "Досьє гравця"}[request.endpoint]
        reason = {400: "некоректні параметри", 404: "гравця не знайдено",
                  503: "помилка доступу до MongoDB"}.get(code, "збій сервера" if code >= 500 else "виконано")
        if code == 400 and "filter_error" in g:
            reason = g.filter_error
        elif code == 200 and g.get("player_total") is not None:
            reason = f"Знайдено гравців: {g.player_total}" if g.player_total else "Гравців не знайдено"
            if g.get("search_engine"):
                reason += f" · {g.search_engine}"
        elif code == 200 and g.get("cache_source"):
            reason = {"hit": "виконано · з кешу Redis", "wait": "виконано · з кешу (дочекались іншого запиту)",
                      "miss": "виконано · з бази, збережено в кеш", "off": "виконано · з бази (кеш вимкнено)"}.get(g.cache_source, reason)
        # Use only route templates. Never forward request values or driver errors.
        logger.log(severity, "%s · %s · %s", action, request.url_rule.rule, reason,
                   extra={"status": code, "ms": round((perf_counter() - g.started) * 1000, 2)})
        return response

    @app.get("/logs")
    def logs():
        return render_template("logs.html", levels=LEVELS)

    @app.get("/api/logs/stream")
    def stream_logs():
        return Response(journal.stream(), mimetype="text/event-stream",
                        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})

    @app.post("/api/logs/level")
    def set_level():
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or payload.get("level") not in LEVELS:
            return jsonify(error="Невідомий рівень"), 400
        journal.configure(payload["level"])
        return jsonify(level=payload["level"])

    logger.info("Вебсервіс запущено · %s", type(repository).__name__)
