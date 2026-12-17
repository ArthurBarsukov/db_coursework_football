"""
Крок 7: HTTP API для запуску Spark map-reduce і читання його результатів.

Невеликий Flask-застосунок, який працює всередині контейнера spark. Сторінки в
нього немає: інтерфейс (вкладка «Spark») є частиною єдиного сайту (web_app.py),
який викликає цей API на стороні сервера (змінна SPARK_API_URL).
    GET  /                  - коротка довідка про API (JSON);
    GET  /api/spark/countries - список країн (громадянство) для вибору у формі;
    POST /api/spark/run     - запускає spark_job.py у фоновому потоці з параметрами
                              {country, min_value, max_value} (країна й діапазон
                              вартості в EUR);
    GET  /api/spark/status  - стан завдання: idle / running / done / error;
    GET  /api/spark/result  - вміст results/spark_result.json.

Запуск: у docker-compose.cluster.yml контейнер spark стартує його автоматично.
Вручну (усередині контейнера): python /app/spark_ui.py
"""

import json
import math
import os
import re
import subprocess
import sys
import threading
import time

from flask import Flask, jsonify, request

# ============================== НАЛАШТУВАННЯ ==============================
APP_DIR = os.path.dirname(os.path.abspath(__file__))
JOB_PATH = os.path.join(APP_DIR, "spark_job.py")
RESULT_PATH = os.path.join(APP_DIR, "results", "spark_result.json")
JOB_TIMEOUT_SEC = 600
HOST = "0.0.0.0"   # інакше порт не буде доступний ззовні контейнера
PORT = 8767
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongos:27017")
DB_NAME = os.getenv("SPARK_DB_NAME", "football_scouting")
COLLECTION_NAME = "players"
# ==========================================================================

app = Flask(__name__)

# Стан завдання спільний для всіх запитів; змінюється лише під замком.
_lock = threading.Lock()
_state = {"status": "idle", "started_at": None, "finished_at": None, "error": None}


def _short_error(text: str) -> str:
    """
    Стискає вивід помилки Spark до читабельного вигляду.

    Причина (рядки з Exception / Error / Caused by) зазвичай стоїть на початку
    трейсу, а не в кінці, тому одного лише хвоста виводу недостатньо.
    """
    text = text or ""
    causes = []
    for line in text.splitlines():
        if re.search(r"(Exception|Error|Caused by)", line) and not line.lstrip().startswith("at "):
            line = line.strip()[:300]
            if line not in causes:
                causes.append(line)
        if len(causes) >= 8:
            break
    head = "\n".join(causes)
    tail = text[-1200:]
    return (head + "\n\n--- кінець виводу ---\n" + tail) if head else tail[-2000:]


class ParamError(ValueError):
    """Некоректний параметр запиту; field - ім'я поля форми."""

    def __init__(self, message: str, field: str):
        super().__init__(message)
        self.field = field


def _parse_money(raw, field: str):
    """Парсить суму в EUR: пробіли й кома як десятковий роздільник допускаються."""
    if raw is None or str(raw).strip() == "":
        return None
    text = str(raw).strip().replace("\u00a0", "").replace(" ", "").replace(",", ".")
    try:
        value = float(text)
    except ValueError:
        raise ParamError("Введіть число, наприклад 1000000.", field) from None
    if math.isnan(value) or math.isinf(value) or value < 0:
        raise ParamError("Вартість має бути невід'ємним числом.", field)
    return value


def parse_params(payload: dict, countries=None) -> list:
    """
    Перевіряє параметри форми й повертає аргументи командного рядка для spark_job.py.

    countries - відомі країни (якщо список вдалося отримати): тоді назва
    перевіряється без урахування регістру й замінюється на точну з даних.
    """
    country = str(payload.get("country") or "").strip()
    if len(country) > 100:
        raise ParamError("Назва країни занадто довга.", "country")
    if country and countries:
        by_lower = {c.lower(): c for c in countries}
        if country.lower() not in by_lower:
            raise ParamError("Такої країни немає в даних. Оберіть її зі списку (назви англійською).", "country")
        country = by_lower[country.lower()]
    lo = _parse_money(payload.get("min_value"), "min_value")
    hi = _parse_money(payload.get("max_value"), "max_value")
    if lo is not None and hi is not None and lo > hi:
        raise ParamError("Нижня межа не може бути більшою за верхню.", "min_value")
    args = []
    if country:
        args += ["--country", country]
    if lo is not None:
        args += ["--min", repr(lo)]
    if hi is not None:
        args += ["--max", repr(hi)]
    return args


_countries_cache = None


def load_countries():
    """Список країн із MongoDB (через mongos); None, якщо база недоступна."""
    global _countries_cache
    if _countries_cache is not None:
        return _countries_cache
    try:
        from pymongo import MongoClient

        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
        try:
            values = client[DB_NAME][COLLECTION_NAME].distinct("citizenship", maxTimeMS=3000)
        finally:
            client.close()
    except Exception:
        return None
    _countries_cache = sorted(v for v in values if isinstance(v, str) and v.strip())
    return _countries_cache


def _run_job(job_args: list) -> None:
    """Виконує spark_job.py як окремий процес і оновлює стан."""
    try:
        proc = subprocess.run(
            [sys.executable, JOB_PATH, *job_args],
            cwd=APP_DIR,
            capture_output=True,
            text=True,
            timeout=JOB_TIMEOUT_SEC,
        )
        with _lock:
            if proc.returncode == 0:
                _state.update(status="done", error=None)
            else:
                # Показуємо рядки з причиною помилки та кінець виводу.
                _state.update(status="error", error=_short_error(proc.stderr or proc.stdout))
    except subprocess.TimeoutExpired:
        with _lock:
            _state.update(status="error", error=f"Перевищено ліміт часу {JOB_TIMEOUT_SEC} с")
    except Exception as exc:  # непередбачена помилка запуску
        with _lock:
            _state.update(status="error", error=str(exc))
    finally:
        with _lock:
            _state["finished_at"] = time.time()


@app.get("/")
def index():
    return jsonify(
        service="spark-api",
        message="Інтерфейс Spark - вкладка «Spark» єдиного сайту (web_app.py).",
        endpoints=["/api/spark/countries", "/api/spark/run", "/api/spark/status", "/api/spark/result"],
    )


@app.get("/api/spark/countries")
def get_countries():
    countries = load_countries()
    return jsonify({"available": countries is not None, "countries": countries or []})


@app.post("/api/spark/run")
def run_job():
    """Перевіряє параметри й запускає завдання, якщо воно ще не виконується."""
    try:
        # Країни беремо лише з уже завантаженого кешу. Запит distinct через mongos при недоступному
        # шарді міг би підвісити цей обробник, а сайт уже перевірив країну за власним списком.
        job_args = parse_params(request.get_json(silent=True) or {}, _countries_cache)
    except ParamError as exc:
        return jsonify({"status": "invalid", "message": str(exc), "field": exc.field}), 400
    with _lock:
        if _state["status"] == "running":
            return jsonify({"status": "running", "message": "Завдання вже виконується"}), 409
        _state.update(status="running", started_at=time.time(), finished_at=None, error=None)
    threading.Thread(target=_run_job, args=(job_args,), daemon=True).start()
    return jsonify({"status": "running"}), 202


@app.get("/api/spark/status")
def get_status():
    with _lock:
        snapshot = dict(_state)
    snapshot["has_result"] = os.path.exists(RESULT_PATH)
    snapshot["now"] = time.time()
    return jsonify(snapshot)


@app.get("/api/spark/result")
def get_result():
    if not os.path.exists(RESULT_PATH):
        return jsonify({"error": "Результату ще немає. Запустіть запит."}), 404
    try:
        with open(RESULT_PATH, encoding="utf-8") as f:
            return jsonify(json.load(f))
    except (OSError, json.JSONDecodeError):
        return jsonify({"error": "Файл результату недоступний або пошкоджений."}), 503


if __name__ == "__main__":
    app.run(host=HOST, port=PORT, threaded=True)
