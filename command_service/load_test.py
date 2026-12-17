"""Тест навантаження для сайту: генерує запити з заданою швидкістю й збирає статистику по секундах.

Запити йдуть до самого сайту по HTTP (повний шлях: сайт -> кеш Redis -> MongoDB/шарди), тож вимірюється те, що бачить
користувач. Генератор працює в тому ж процесі, що й сайт, тому верхня межа швидкості обмежена процесором цього
контейнера, а не лише базою даних (див. розділ «Обмеження» в документації).

Сценарії: ``dossier`` (досьє гравця), ``search`` (пошук у каталозі), ``mixed`` (70% досьє, 30% пошук).
Режими: ``constant`` (стала швидкість) і ``ramp`` (ступінчасте зростання від ``rps`` до ``end_rps``).
Читання лише: тест нічого не записує в базу.
"""
from __future__ import annotations

import http.client
import json
import math
import queue
import random
import threading
import time
from array import array
from collections import Counter, deque
from dataclasses import asdict, dataclass
from urllib.parse import urlencode

SCENARIOS = {
    "dossier": "Досьє гравця",
    "search": "Пошук у каталозі",
    "mixed": "Змішаний (70% досьє, 30% пошук)",
}
MODES = ("constant", "ramp")
MAX_RPS = 2000
MAX_DURATION = 600
POSITIONS = ("Goalkeeper", "Defender", "Midfield", "Attack")
VALUE_FLOORS = (None, 100_000, 1_000_000, 5_000_000)
HOT_SET_SIZE = 20
SLOW_MS = 100.0          # вимога методички: відповідь швидше за 100 мс


class LoadValidationError(ValueError):
    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


@dataclass
class LoadSettings:
    scenario: str = "dossier"
    mode: str = "constant"
    rps: int = 50
    end_rps: int | None = None
    steps: int = 5
    duration: int = 30
    workers: int = 0          # 0 = підібрати автоматично
    hot_ratio: int = 80       # % запитів досьє до невеликого набору «гарячих» гравців

    @classmethod
    def from_payload(cls, payload: dict) -> "LoadSettings":
        def number(key, default, low, high, label):
            raw = payload.get(key, default)
            if raw is None or isinstance(raw, bool) or not isinstance(raw, (int, str)) \
                    or not str(raw).strip().lstrip("-").isdigit():
                raise LoadValidationError(key, f"{label}: потрібне ціле число.")
            value = int(raw)
            if not low <= value <= high:
                raise LoadValidationError(key, f"{label}: допустимо від {low} до {high}.")
            return value

        scenario = payload.get("scenario", "dossier")
        if scenario not in SCENARIOS:
            raise LoadValidationError("scenario", "Невідомий сценарій.")
        mode = payload.get("mode", "constant")
        if mode not in MODES:
            raise LoadValidationError("mode", "Невідомий режим.")
        rps = number("rps", 50, 1, MAX_RPS, "Швидкість (запитів/с)")
        end_rps = None
        if mode == "ramp":
            end_rps = number("end_rps", None, 1, MAX_RPS, "Кінцева швидкість")
        return cls(
            scenario=scenario, mode=mode, rps=rps, end_rps=end_rps,
            steps=number("steps", 5, 2, 20, "Кількість ступенів") if mode == "ramp" else 5,
            duration=number("duration", 30, 3, MAX_DURATION, "Тривалість (с)"),
            workers=number("workers", 0, 0, 128, "Потоки"),
            hot_ratio=number("hot_ratio", 80, 0, 100, "Частка гарячих гравців (%)"),
        )

    def rate_at(self, t: float) -> float:
        """Цільова швидкість (запитів/с) у момент t секунд від початку."""
        if self.mode != "ramp" or self.end_rps is None:
            return float(self.rps)
        index = min(self.steps - 1, int(t / (self.duration / self.steps)))
        return self.rps + (self.end_rps - self.rps) * index / (self.steps - 1)

    def peak_rate(self) -> int:
        return max(self.rps, self.end_rps or 0)

    def worker_count(self) -> int:
        return self.workers or max(4, min(64, math.ceil(self.peak_rate() / 8)))


def percentile(sorted_values, p: float):
    """Найближчий ранг. None для порожнього набору."""
    if not len(sorted_values):
        return None
    rank = max(1, math.ceil(p / 100.0 * len(sorted_values)))
    return sorted_values[rank - 1]


# ---------------------------------------------------------------- HTTP

class HttpRequester:
    """GET-запити до сайту з постійним з'єднанням на кожен потік."""

    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        self.host, self.port, self.timeout = host, port, timeout
        self._local = threading.local()

    def _connection(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._local.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        return conn

    def __call__(self, path: str):
        """Повертає (код, значення X-Cache, мс). Код 0 = немає зв'язку."""
        started = time.perf_counter()
        for attempt in (0, 1):
            conn = self._connection()
            try:
                conn.request("GET", path, headers={"X-Load-Test": "1"})
                response = conn.getresponse()
                response.read()
                return response.status, response.getheader("X-Cache"), (time.perf_counter() - started) * 1000
            except (OSError, http.client.HTTPException):
                conn.close()
                self._local.conn = None
                if attempt:
                    return 0, None, (time.perf_counter() - started) * 1000
        return 0, None, 0.0

    def get_json(self, path: str):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        try:
            conn.request("GET", path, headers={"X-Load-Test": "1"})
            response = conn.getresponse()
            return json.loads(response.read() or b"{}") if response.status == 200 else {}
        except (OSError, http.client.HTTPException, ValueError):
            return {}
        finally:
            conn.close()


def load_pool(requester) -> dict:
    """Реальні player_id і країни для запитів: беремо з самого сайту."""
    ids: list[int] = []
    for offset in (0, 100, 200):
        page = requester.get_json(f"/api/players?limit=100&offset={offset}")
        ids += [p["player_id"] for p in page.get("data", []) if "player_id" in p]
    countries = requester.get_json("/api/spark/countries").get("countries", [])
    return {"ids": list(dict.fromkeys(ids)), "countries": countries[:60]}


# ---------------------------------------------------------------- рушій

class _Bucket:
    __slots__ = ("ok", "errors", "dropped", "lat", "cache")

    def __init__(self) -> None:
        self.ok = self.errors = self.dropped = 0
        self.lat: list[float] = []
        self.cache: Counter = Counter()


class LoadRunner:
    def __init__(self, requester=None, pool_loader=load_pool, logger=None, *, clock=time.monotonic,
                 sleep=time.sleep, seed=None, on_start=None, on_finish=None) -> None:
        self._fixed_requester = requester      # якщо задано при створенні, запуск його не змінює (для тестів)
        self._requester, self._pool_loader, self._logger = requester, pool_loader, logger
        self._clock, self._sleep = clock, sleep
        self._rng = random.Random(seed)
        self._on_start, self._on_finish = on_start, on_finish
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._reset()

    # ---- стан -----------------------------------------------------------

    def _reset(self) -> None:
        self.state = "idle"
        self.settings: LoadSettings | None = None
        self.message = ""
        self._t0 = 0.0
        self._buckets: dict[int, _Bucket] = {}
        self.timeline: list[dict] = []
        self.totals = Counter()
        self.status_codes: Counter = Counter()
        self.cache_totals: Counter = Counter()
        self._latencies = array("f")
        self.summary: dict | None = None
        self._log: deque = deque(maxlen=500)
        self._log_seq = 0
        self._workers_n = 0
        self._in_flight = 0
        self._queue_len = 0

    @property
    def running(self) -> bool:
        return self.state in ("starting", "running", "stopping")

    def _write(self, level: str, text: str) -> None:
        with self._lock:
            self._log_seq += 1
            self._log.append({"id": self._log_seq, "time": time.strftime("%H:%M:%S"), "level": level, "message": text})
        if self._logger is not None:
            getattr(self._logger, level.lower() if level != "WARNING" else "warning")("Навантаження · %s", text)

    # ---- керування --------------------------------------------------------

    def start(self, settings: LoadSettings, requester=None) -> None:
        with self._lock:
            if self.running:
                raise RuntimeError("Тест уже виконується.")
            if self._fixed_requester is None and requester is not None:
                self._requester = requester
            if self._requester is None:
                raise RuntimeError("Не задано, куди надсилати запити.")
            self._reset_locked_keep_log()
            self.state, self.settings = "starting", settings
            self._stop.clear()
        self._thread = threading.Thread(target=self._run, args=(settings,), name="load-runner", daemon=True)
        self._thread.start()

    def _reset_locked_keep_log(self) -> None:
        # Новий запуск очищає лог попереднього, щоб на екрані був лише поточний тест.
        self._buckets, self.timeline = {}, []
        self.totals, self.status_codes, self.cache_totals = Counter(), Counter(), Counter()
        self._latencies = array("f")
        self.summary, self.message = None, ""
        self._log.clear()
        self._log_seq = 0
        self._in_flight = 0

    def stop(self) -> bool:
        if not self.running:
            return False
        with self._lock:
            self.state = "stopping"
        self._stop.set()
        self._write("INFO", "Зупинка за запитом користувача…")
        return True

    def wait(self, timeout: float = 30.0) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    # ---- сценарії ----------------------------------------------------------

    def _make_path(self, settings: LoadSettings, pool: dict) -> str:
        rng, ids = self._rng, pool["ids"]
        scenario = settings.scenario
        if scenario == "mixed":
            scenario = "dossier" if rng.random() < 0.7 else "search"
        if scenario == "dossier" and ids:
            hot = ids[:HOT_SET_SIZE]
            pid = rng.choice(hot) if rng.random() * 100 < settings.hot_ratio else rng.choice(ids)
            return f"/api/players/{pid}?appearances_limit=20&appearances_offset=0"
        params = {"limit": 20, "offset": rng.choice((0, 20, 40, 60, 80))}
        if rng.random() < 0.7:
            params["position"] = rng.choice(POSITIONS)
        if pool["countries"] and rng.random() < 0.5:
            params["citizenship"] = rng.choice(pool["countries"])
        floor = rng.choice(VALUE_FLOORS)
        if floor:
            params["min_market_value_eur"] = floor
        return "/api/players?" + urlencode(params)

    # ---- основний цикл ----------------------------------------------------------

    def _run(self, settings: LoadSettings) -> None:
        workers: list[threading.Thread] = []
        jobs: queue.Queue = queue.Queue()
        try:
            if self._on_start:
                self._on_start()
            self._write("INFO", f"Старт: {SCENARIOS[settings.scenario]}, "
                        + (f"стала швидкість {settings.rps} запитів/с" if settings.mode == "constant" else
                           f"ступінчасто {settings.rps} → {settings.end_rps} запитів/с за {settings.steps} ступенів")
                        + f", {settings.duration} с")
            pool = self._pool_loader(self._requester)
            if settings.scenario != "search" and not pool["ids"]:
                raise RuntimeError("Каталог порожній або недоступний: немає гравців для запитів.")
            self._write("INFO", f"Підготовлено гравців: {len(pool['ids'])}, країн: {len(pool['countries'])}")
            n_workers = settings.worker_count()
            jobs = queue.Queue(maxsize=max(50, n_workers * 4))
            self._workers_n = n_workers
            for i in range(n_workers):
                w = threading.Thread(target=self._worker, args=(jobs,), name=f"load-worker-{i}", daemon=True)
                w.start()
                workers.append(w)
            self._write("INFO", f"Потоків: {n_workers}, черга: {jobs.maxsize}")
            self._dispatch(settings, pool, jobs)
        except Exception as exc:  # noqa: BLE001: тест не має валити сайт
            with self._lock:
                self.state, self.message = "failed", str(exc)
            self._write("ERROR", f"Тест перервано: {exc}")
        else:
            for _ in workers:
                jobs.put(None)
            for w in workers:
                w.join(timeout=15)
            self._finish(settings)
        finally:
            if self._on_finish:
                self._on_finish()

    def _bucket(self, sec: int) -> _Bucket:
        bucket = self._buckets.get(sec)
        if bucket is None:
            bucket = self._buckets[sec] = _Bucket()
        return bucket

    def _dispatch(self, settings, pool, jobs) -> None:
        with self._lock:
            self._t0 = self._clock()
            if self.state == "starting":      # якщо користувач уже натиснув «Зупинити», стан не перезаписуємо
                self.state = "running"
        carry, last, next_progress = 0.0, self._t0, 5
        tick = 0.02
        while not self._stop.is_set():
            now = self._clock()
            elapsed = now - self._t0
            if elapsed >= settings.duration:
                break
            carry += settings.rate_at(elapsed) * (now - last)
            last = now
            count, carry = int(carry), carry - int(carry)
            for _ in range(count):
                try:
                    jobs.put_nowait(self._make_path(settings, pool))
                except queue.Full:
                    with self._lock:
                        self._bucket(int(self._clock() - self._t0)).dropped += 1
            self._queue_len = jobs.qsize()
            self._close_seconds(settings, int(elapsed))
            if elapsed >= next_progress:
                self._progress(next_progress)
                next_progress += 5
            self._sleep(tick)

    def _worker(self, jobs) -> None:
        while True:
            path = jobs.get()
            if path is None:
                return
            with self._lock:
                self._in_flight += 1
            try:
                status, cache, ms = self._requester(path)
            except Exception:  # noqa: BLE001
                status, cache, ms = 0, None, 0.0
            with self._lock:
                self._in_flight -= 1
                bucket = self._bucket(int(self._clock() - self._t0))
                if 200 <= status < 300:
                    bucket.ok += 1
                else:
                    bucket.errors += 1
                bucket.lat.append(ms)
                self._latencies.append(ms)
                self.status_codes[status] += 1
                if cache:
                    bucket.cache[cache.lower()] += 1
                    self.cache_totals[cache.lower()] += 1

    # ---- підсумки ---------------------------------------------------------------

    def _close_seconds(self, settings, current_sec: int, final: bool = False) -> None:
        with self._lock:
            done_until = current_sec + 1 if final else current_sec
            for sec in sorted(s for s in self._buckets if s < done_until):
                b = self._buckets.pop(sec)
                lat = sorted(b.lat)
                entry = {
                    "t": sec + 1, "target": round(settings.rate_at(min(sec + 0.5, settings.duration - 1e-9)), 1),
                    "done": b.ok + b.errors, "ok": b.ok, "errors": b.errors, "dropped": b.dropped,
                    "p50": _r(percentile(lat, 50)), "p95": _r(percentile(lat, 95)),
                    "p99": _r(percentile(lat, 99)), "max": _r(lat[-1] if lat else None),
                    "cache": dict(b.cache),
                }
                self.timeline.append(entry)
                self.totals["ok"] += b.ok
                self.totals["errors"] += b.errors
                self.totals["dropped"] += b.dropped

    def _progress(self, at: int) -> None:
        with self._lock:
            last = self.timeline[-1] if self.timeline else None
        if last:
            self._write("WARNING" if last["errors"] or last["dropped"] else "INFO",
                        f"{at} с · ціль {last['target']:g} → виконано {last['done']} запитів/с · "
                        f"p95 {last['p95']} мс · помилок {last['errors']}"
                        + (f" · не встигли поставити в чергу {last['dropped']}" if last["dropped"] else ""))

    def _finish(self, settings) -> None:
        self._close_seconds(settings, settings.duration, final=True)
        with self._lock:
            lat = sorted(self._latencies)
            done = self.totals["ok"] + self.totals["errors"]
            seconds = len(self.timeline) or 1
            first_slow = next((e for e in self.timeline if e["p95"] is not None and e["p95"] > SLOW_MS), None)
            first_fail = next((e for e in self.timeline if e["errors"] or e["dropped"]), None)
            cache_total = sum(self.cache_totals.values())
            self.summary = {
                "requests": done, "ok": self.totals["ok"], "errors": self.totals["errors"],
                "dropped": self.totals["dropped"],
                "error_rate_pct": round(self.totals["errors"] / done * 100, 2) if done else 0.0,
                "avg_rps": round(done / seconds, 1),
                "p50": _r(percentile(lat, 50)), "p95": _r(percentile(lat, 95)),
                "p99": _r(percentile(lat, 99)), "max": _r(lat[-1] if len(lat) else None),
                "cache_hit_pct": round((self.cache_totals["hit"] + self.cache_totals["wait"]) / cache_total * 100, 1)
                if cache_total else None,
                "status_codes": {str(k): v for k, v in sorted(self.status_codes.items())},
                "slow_from_rps": first_slow["target"] if first_slow else None,
                "slow_from_sec": first_slow["t"] if first_slow else None,
                "fail_from_rps": first_fail["target"] if first_fail else None,
                "fail_from_sec": first_fail["t"] if first_fail else None,
                "stopped_early": self._stop.is_set(),
            }
            self.state = "finished"
            s = self.summary
        self._write("INFO", ("Зупинено" if s["stopped_early"] else "Завершено")
                    + f" · запитів {s['requests']} · середня швидкість {s['avg_rps']}/с · p50 {s['p50']} мс · "
                      f"p95 {s['p95']} мс · p99 {s['p99']} мс · помилок {s['errors']} ({s['error_rate_pct']}%)")
        if s["dropped"]:
            self._write("WARNING", f"Система не встигала: {s['dropped']} запитів не вдалось поставити в чергу")
        if s["slow_from_rps"] is not None:
            self._write("WARNING", f"p95 перевищив {SLOW_MS:g} мс із {s['slow_from_sec']}-ї секунди "
                                   f"(цільова швидкість {s['slow_from_rps']:g}/с)")
        if s["fail_from_rps"] is not None:
            self._write("WARNING", f"Перші помилки або відставання: {s['fail_from_sec']}-а секунда "
                                   f"(цільова швидкість {s['fail_from_rps']:g}/с)")

    # ---- для API -----------------------------------------------------------------

    def status(self, since: int = 0) -> dict:
        with self._lock:
            elapsed = round(self._clock() - self._t0, 1) if self.state in ("running", "stopping") else None
            return {
                "state": self.state, "running": self.running, "message": self.message,
                "settings": asdict(self.settings) if self.settings else None,
                "elapsed": elapsed, "workers": self._workers_n,
                "in_flight": self._in_flight, "queue": self._queue_len,
                "totals": dict(self.totals), "cache": dict(self.cache_totals),
                "timeline": list(self.timeline), "summary": self.summary,
                "log": [row for row in self._log if row["id"] > since], "log_last": self._log_seq,
            }


def _r(value):
    return None if value is None else round(float(value), 1)
