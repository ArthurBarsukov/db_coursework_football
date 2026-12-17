"""Навантаження для вкладки «Навантаження»: генератор запису й демон читання.

Запис: генератор створює звіти скаутів із заданою швидкістю (док/с), кладе пакети в обмежену чергу, а кілька
потоків-писарів вставляють їх у `scouting_reports`. Якщо база тимчасово не приймає документи (вибори primary, шард
вимкнено), невдалі документи лягають у буфер повторів і пишуться знову, а коли черга повна, генератор притримується,
а не відкидає пакети. `_id` це uuid: повтор вставки не створює дублікатів.

Читання: фоновий демон шле сайту запити із заданою швидкістю: 40% досьє за id, 40% пошук за іменем, 20% каталог із
фільтрами. Не більше 20% запитів повторюють уже надіслані, щоб кеш не давав нереально гарних цифр.
"""
from __future__ import annotations

import heapq
import os
from collections import deque
import http.client
import math
import queue
import random
import threading
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timezone
from urllib.parse import urlencode

from command_service.report_store import WriteFailed

WRITE_MIN, WRITE_MAX = 10, 5000
READ_MIN, READ_MAX = 1, 500
WRITE_CONCERNS = ("majority", "1")
QUEUE_LIMIT = 50            # пакетів у черзі запису
RETRY_WINDOW_SEC = float(os.getenv("WRITE_RETRY_WINDOW_SEC", "300"))    # скільки секунд повторюємо пакет, перш ніж визнати його втраченим
BASE_BACKOFF_SEC = 0.5      # пауза перед першим повтором, далі подвоюється
MAX_BACKOFF_SEC = 5.0
RETRY_LIMIT_DOCS = 100_000  # скільки документів може чекати повтору одночасно
DRAIN_SEC = 20.0            # скільки після зупинки дописуємо чергу й буфер
READ_REPEAT_RATIO = 0.15      # план повторів; з випадковими збігами фактична частка лишається під 20%
SLOW_MS = 100.0
TIMELINE_LIMIT = 300        # секунд історії на графіку
POSITIONS = ("Goalkeeper", "Defender", "Midfield", "Attack")
VALUE_FLOORS = (None, 100_000, 1_000_000, 5_000_000)

SCOUTS = ("Іваненко О.", "Петренко М.", "Шевчук Д.", "Коваль А.", "Бондар Н.", "Мельник В.", "Ткаченко І.", "Олійник С.")
OPENINGS = ("Сильний у дриблінгу", "Добре читає гру", "Швидкий на рівному полі", "Впевнений у єдиноборствах",
            "Точний у передачах", "Витривалий протягом матчу", "Небезпечний у штрафному майданчику",
            "Надійний у обороні")
ENDINGS = ("але програє у повітрі", "та потребує практики лівою", "проте нестабільний у концентрації",
           "і швидко відновлюється після втрат", "та добре працює без м'яча", "проте допускає зайві фоли",
           "і тримає темп до кінця матчу", "та потребує кращої взаємодії з партнерами")
TAGS = ("потенціал", "лідер", "швидкість", "техніка", "фізика", "тактика", "амбіції", "досвід", "ризик")


def percentile(sorted_values, p: float):
    if not len(sorted_values):
        return None
    rank = max(1, math.ceil(p / 100.0 * len(sorted_values)))
    return sorted_values[rank - 1]


def validate_rate(raw, low: int, high: int, field: str = "rate"):
    if raw is None or isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        raise TrafficError(field, "Швидкість має бути цілим числом.")
    try:
        value = int(str(raw).strip()) if isinstance(raw, str) else (int(raw) if float(raw).is_integer() else None)
    except ValueError:
        value = None
    if value is None:
        raise TrafficError(field, "Швидкість має бути цілим числом.")
    if not low <= value <= high:
        raise TrafficError(field, f"Швидкість має бути від {low} до {high}.")
    return value


class TrafficError(ValueError):
    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


class EventLog:
    """Короткий лог дій навантаження (старт, зупинка, помилки), який показує сторінка."""

    def __init__(self, logger=None, capacity: int = 400) -> None:
        self._rows: deque = deque(maxlen=capacity)
        self._lock = threading.Lock()
        self._next_id = 1
        self._logger = logger
        self._last_warning: dict[str, float] = {}

    def write(self, level: str, text: str, *, throttle_key: str | None = None, throttle_sec: float = 5.0) -> None:
        now = time.monotonic()
        if throttle_key:
            if now - self._last_warning.get(throttle_key, -1e9) < throttle_sec:
                return
            self._last_warning[throttle_key] = now
        with self._lock:
            self._rows.append({"id": self._next_id, "time": datetime.now().strftime("%H:%M:%S"),
                               "level": level, "message": text})
            self._next_id += 1
        if self._logger is not None:
            getattr(self._logger, level.lower(), self._logger.info)("Навантаження · %s", text)

    def since(self, last_id: int) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._rows if r["id"] > last_id]

    @property
    def last_id(self) -> int:
        with self._lock:
            return self._next_id - 1

    def clear(self) -> None:
        with self._lock:
            self._rows.clear()
            self._next_id = 1


class PlayerPool:
    """Випадкові гравці каталогу; завантажується один раз і ділиться між записом і читанням."""

    def __init__(self, loader) -> None:
        self._loader = loader
        self._players: list[dict] = []
        self._lock = threading.Lock()

    def get(self) -> list[dict]:
        with self._lock:
            if not self._players:
                self._players = list(self._loader())
            if not self._players:
                raise RuntimeError("у каталозі немає гравців")
            return self._players

    def refresh(self) -> list[dict]:
        with self._lock:
            self._players = list(self._loader())
            return self._players


# ------------------------------------------------------------------ запис

class ReportFactory:
    def __init__(self, players: list[dict], seed=None) -> None:
        self._players = players
        self._rng = random.Random(seed)
        self._seq = 0

    def make(self, count: int) -> list[dict]:
        rng, players = self._rng, self._players
        now = datetime.now(timezone.utc)
        batch = []
        for _ in range(count):
            self._seq += 1
            p = rng.choice(players)
            rating = rng.randint(1, 10)
            batch.append({
                "_id": uuid.uuid4().hex,
                "player_id": p["player_id"],
                "player_name": p.get("name", ""),
                "position": p.get("position"),
                "scout": rng.choice(SCOUTS),
                "rating": rating,
                "potential": min(10, rating + rng.randint(0, 3)),
                "summary": f"{rng.choice(OPENINGS)}, {rng.choice(ENDINGS)}.",
                "tags": rng.sample(TAGS, 2),
                "created_at": now,
                "seq": self._seq,
            })
        return batch


class _Work:
    """Пакет документів на запис. Живе, поки його не записано повністю або не вичерпано час на повтори."""
    __slots__ = ("docs", "attempts", "first_failed", "counted")

    def __init__(self, docs: list) -> None:
        self.docs = docs
        self.attempts = 0              # скільки разів уже пробували після першого збою
        self.first_failed = None       # коли пакет уперше не записався
        self.counted = 0               # скільки його документів зараз враховано як «очікують повтору»


class WriteGenerator:
    """Генератор запису з буфером повторних спроб (запис без втрат, поки шард недоступний).

    * Документ, який база не прийняла з тимчасової причини (немає primary під час виборів, шард недоступний,
      мережа), не викидається: пакет лягає в буфер і пишеться знову з наростаючою паузою
      (0,5 с, 1 с, 2 с, ... до ``max_backoff_sec``), поки не мине ``retry_window_sec``.
    * Якщо пакет записався частково (частину документів прийняли живі шарди), повторюється лише решта.
    * Повтор безпечний: `_id` це uuid, дублікат база відхиляє, і ми рахуємо його як уже збережений.
    * Буфер обмежений ``retry_limit_docs``. Коли черга запису повна, генератор не відкидає пакети, а
      притримується (backpressure), і це видно в метриках. Старе відкидання лишилося як ``drop_when_full``.
    * Після зупинки писарі ще до ``drain_sec`` секунд дописують чергу й буфер; що не встигло, рахується як втрачене.
    """

    def __init__(self, store, pool: PlayerPool, log: EventLog, *, writers: int = 4, queue_limit: int = QUEUE_LIMIT,
                 seed=None, retry_window_sec: float = RETRY_WINDOW_SEC, max_backoff_sec: float = MAX_BACKOFF_SEC,
                 retry_limit_docs: int = RETRY_LIMIT_DOCS, drain_sec: float = DRAIN_SEC,
                 drop_when_full: bool = False, base_backoff_sec: float = BASE_BACKOFF_SEC) -> None:
        self._store, self._pool, self._log = store, pool, log
        self._writers_count, self._queue_limit, self._seed = writers, queue_limit, seed
        self._retry_window, self._max_backoff, self._base_backoff = retry_window_sec, max_backoff_sec, base_backoff_sec
        self._retry_limit, self._drain_sec, self._drop_when_full = retry_limit_docs, drain_sec, drop_when_full
        self._lock = threading.Lock()
        self._counter_lock = threading.Lock()
        self._retry_lock = threading.Lock()
        self._retry: list = []                 # купа (коли_пробувати, номер, _Work)
        self._retry_docs = 0                   # документів у купі
        self._seq = 0
        self._rate = 0
        self._concern = "majority"
        self._stop = threading.Event()
        self._drain_until = 0.0
        self._threads: list[threading.Thread] = []
        self._queue: queue.Queue = queue.Queue(maxsize=queue_limit)
        self.reset_counters()

    def reset_counters(self) -> None:
        self.generated = self.saved = self.duplicates = self.failed = 0
        self.dropped_batches = self.dropped_docs = self.errors = 0
        self.retried_docs = self.recovered = self.pending = 0
        self.backpressure_events = 0
        self.backpressure_sec = 0.0
        self.last_failure_at = None
        self._last_error = ""
        self._attempt_ms = deque(maxlen=50)

    @property
    def running(self) -> bool:
        return any(t.is_alive() for t in self._threads)

    def start(self, rate: int, concern: str = "majority") -> None:
        with self._lock:
            if self.running:
                self._rate = rate
                return
            self._rate, self._concern = rate, concern
            self._stop = threading.Event()
            self._queue = queue.Queue(maxsize=self._queue_limit)
            with self._retry_lock:
                self._retry, self._retry_docs = [], 0
            self._threads = [threading.Thread(target=self._produce, name="gen-producer", daemon=True)]
            self._threads += [threading.Thread(target=self._write, name=f"gen-writer-{i}", daemon=True)
                              for i in range(self._writers_count)]
            for t in self._threads:
                t.start()
        self._log.write("INFO", f"Запис запущено: {rate} док/с, гарантія запису: {concern}")

    def set_rate(self, rate: int) -> None:
        if rate != self._rate:
            self._rate = rate
            self._log.write("INFO", f"Швидкість запису змінено: {rate} док/с")

    def stop(self) -> bool:
        if not self.running:
            return False
        self._drain_until = time.monotonic() + self._drain_sec
        self._stop.set()
        waiting = self.pending
        self._log.write("INFO", f"Запис зупинено. Збережено {self.saved}, втрачено {self.failed + self.dropped_docs}"
                                + (f", у буфері повторів {waiting} док., дописую до {int(self._drain_sec)} с" if waiting else ""))
        return True

    def wait(self, timeout: float = 10.0) -> None:
        end = time.monotonic() + timeout
        for t in list(self._threads):
            t.join(max(0.0, end - time.monotonic()))

    # ---- генератор

    def _produce(self) -> None:
        try:
            factory = ReportFactory(self._pool.get(), self._seed)
        except Exception as exc:       # noqa: BLE001  немає гравців або база недоступна
            self._log.write("ERROR", f"Не вдалося підготувати генератор: {exc}")
            self._stop.set()
            return
        owed, last = 0.0, time.monotonic()
        while not self._stop.is_set():
            time.sleep(0.05)
            now = time.monotonic()
            owed += self._rate * (now - last)
            last = now
            while owed >= 1 and not self._stop.is_set():
                count = min(int(owed), max(1, min(200, self._rate // 10 or 1)))
                owed -= count
                batch = factory.make(count)
                if self._drop_when_full:
                    self.generated += count
                    try:
                        self._queue.put_nowait(_Work(batch))
                    except queue.Full:
                        self.dropped_batches += 1
                        self.dropped_docs += count
                        self._log.write("WARNING", "Черга запису переповнена: база не встигає, пакети втрачаються",
                                        throttle_key="queue-full")
                    continue
                waited = self._enqueue_with_backpressure(_Work(batch))
                if waited is None:        # зупинка під час очікування: пакет не створювався
                    return
                self.generated += count
                if waited:                # генератор довелося притримати: «борг» за цей час не накопичуємо
                    owed, last = 0.0, time.monotonic()

    def _enqueue_with_backpressure(self, work: _Work):
        """Кладе пакет у чергу, а якщо вона повна, чекає. Повертає скільки секунд чекав (0.0 якщо не чекав)."""
        try:
            self._queue.put_nowait(work)
            return 0.0
        except queue.Full:
            pass
        started = time.monotonic()
        with self._counter_lock:
            self.backpressure_events += 1
        self._log.write("WARNING", "Черга запису повна: генератор притримано, поки база наздожене",
                        throttle_key="queue-full")
        while True:
            try:
                self._queue.put(work, timeout=0.1)
                break
            except queue.Full:
                if self._stop.is_set():
                    with self._counter_lock:
                        self.backpressure_sec += time.monotonic() - started
                    return None
        waited = time.monotonic() - started
        with self._counter_lock:
            self.backpressure_sec += waited
        return waited

    # ---- писарі

    def _next_work(self):
        now = time.monotonic()
        with self._retry_lock:
            if self._retry and self._retry[0][0] <= now:
                _, _, work = heapq.heappop(self._retry)
                self._retry_docs -= len(work.docs)
                return work
        try:
            return self._queue.get(timeout=0.2)
        except queue.Empty:
            return None

    def _has_backlog(self) -> bool:
        with self._retry_lock:
            return bool(self._retry) or not self._queue.empty()

    def _write(self) -> None:
        while True:
            if self._stop.is_set() and (not self._has_backlog() or time.monotonic() > self._drain_until):
                if time.monotonic() > self._drain_until:
                    self._abandon()
                return
            work = self._next_work()
            if work is not None:
                self._process(work)

    def _abandon(self) -> None:
        """Після закінчення часу на дописування: все, що лишилося в черзі й буфері, рахується втраченим."""
        lost = 0
        with self._retry_lock:
            while self._retry:
                _, _, work = heapq.heappop(self._retry)
                self._retry_docs -= len(work.docs)
                self._set_pending(work, 0)
                lost += len(work.docs)
        while True:
            try:
                work = self._queue.get_nowait()
            except queue.Empty:
                break
            lost += len(work.docs)
        if lost:
            with self._counter_lock:
                self.failed += lost
            self._log.write("ERROR", f"Під час зупинки не встигли записати {lost} документів", throttle_key="abandon")

    def _set_pending(self, work: _Work, remaining: int) -> None:
        """Підтримує лічильник «очікують повтору» (`pending`) і накопичувальний `retried_docs`."""
        with self._counter_lock:
            if work.counted == 0 and remaining > 0:
                self.retried_docs += remaining
            self.pending += remaining - work.counted
            work.counted = remaining

    def _process(self, work: _Work) -> None:
        while True:
            retry_docs, cause = None, None
            began = time.monotonic()
            try:
                inserted, dup = self._store.insert_many(work.docs, self._concern)
            except WriteFailed as exc:
                inserted, dup, cause = exc.inserted, exc.duplicates, exc.cause or exc
                retry_docs = exc.retry_docs or []
                if exc.lost_docs:
                    with self._counter_lock:
                        self.failed += exc.lost_docs
                    self._log.write("ERROR", f"{exc.lost_docs} документів база відхилила остаточно ({exc})",
                                    throttle_key="write-rejected")
            except Exception as exc:       # noqa: BLE001  мережа, відмова шарда, вичерпано час очікування
                inserted, dup, cause, retry_docs = 0, 0, exc, list(work.docs)
            with self._counter_lock:
                self._attempt_ms.append((time.monotonic() - began) * 1000)
                self.saved += inserted
                self.duplicates += dup
                if work.attempts > 0:
                    # повторний запис: «дублікат» означає, що документ уже лежить у базі, тож він збережений
                    self.saved += dup
                    self.recovered += inserted + dup
            if cause is None:
                self._set_pending(work, 0)
                return
            work.docs = retry_docs
            with self._counter_lock:
                self.errors += 1
                self._last_error = type(cause).__name__
                self.last_failure_at = time.time()
            if not work.docs:
                self._set_pending(work, 0)
                return
            now = time.monotonic()
            if work.first_failed is None:
                work.first_failed = now
            self._set_pending(work, len(work.docs))
            if now - work.first_failed >= self._retry_window:
                self._give_up(work, cause)
                return
            work.attempts += 1
            delay = min(self._max_backoff, self._base_backoff * 2 ** (work.attempts - 1))
            if self._stop.is_set() and now + delay > self._drain_until:
                self._give_up(work, cause)
                return
            if self._park(work, now + delay):
                return
            time.sleep(delay)          # буфер повний: цей писар чекає сам, тож черга росте й генератор притримується

    def _park(self, work: _Work, due: float) -> bool:
        with self._retry_lock:
            if self._retry_docs + len(work.docs) > self._retry_limit:
                return False
            self._seq += 1
            heapq.heappush(self._retry, (due, self._seq, work))
            self._retry_docs += len(work.docs)
        return True

    def _give_up(self, work: _Work, cause) -> None:
        lost = len(work.docs)
        with self._counter_lock:
            self.failed += lost
        self._set_pending(work, 0)
        self._log.write("ERROR", f"Пакет із {lost} документів не записано за {int(self._retry_window)} с "
                                 f"({type(cause).__name__})", throttle_key="write-failed")

    def snapshot(self) -> dict:
        with self._retry_lock:
            oldest = min((w.first_failed for _, _, w in self._retry if w.first_failed is not None), default=None)
        return {"running": self.running, "rate": self._rate, "concern": self._concern,
                "generated": self.generated, "saved": self.saved, "duplicates": self.duplicates,
                "failed": self.failed, "dropped_batches": self.dropped_batches, "dropped_docs": self.dropped_docs,
                "errors": self.errors, "queue": self._queue.qsize(), "queue_limit": self._queue_limit,
                "attempt_ms": round(sum(self._attempt_ms) / len(self._attempt_ms)) if self._attempt_ms else None,
                "last_error": self._last_error,
                "retry": {"pending_docs": self.pending, "retried_docs": self.retried_docs, "recovered_docs": self.recovered,
                          "oldest_wait_sec": None if oldest is None else round(time.monotonic() - oldest, 1),
                          "window_sec": self._retry_window, "limit_docs": self._retry_limit},
                "backpressure": {"events": self.backpressure_events, "wait_sec": round(self.backpressure_sec, 1)}}


# ------------------------------------------------------------------ читання

class QueryMaker:
    """Складає шляхи запитів: 40% досьє, 40% пошук за іменем, 20% каталог із фільтрами, повтори до 20%."""

    def __init__(self, players: list[dict], seed=None, repeat_ratio: float = READ_REPEAT_RATIO) -> None:
        self._rng = random.Random(seed)
        self._players = players
        self._repeat_ratio = repeat_ratio
        self._history: deque = deque(maxlen=500)
        self._seen: set = set()
        self._names = sorted({w for p in players for w in str(p.get("name", "")).split() if len(w) >= 4 and w.isalpha()})
        self._countries = sorted({p["citizenship"] for p in players if p.get("citizenship")})
        self._lock = threading.Lock()

    def _kind(self) -> str:
        roll = self._rng.random()
        if roll < 0.40 and self._players:
            return "id"
        if roll < 0.80 and self._names:
            return "name"
        return "filter"

    def _fresh(self, kind: str) -> str:
        rng = self._rng
        if kind == "id":
            pid = rng.choice(self._players)["player_id"]
            return f"/api/players/{pid}?appearances_limit=20&appearances_offset=0"
        if kind == "name":
            return "/api/players?" + urlencode({"name": rng.choice(self._names), "limit": 20})
        params = {"limit": 20, "offset": rng.choice(range(0, 1000, 20))}
        if rng.random() < 0.7:
            params["position"] = rng.choice(POSITIONS)
        if self._countries and rng.random() < 0.6:
            params["citizenship"] = rng.choice(self._countries)
        floor = rng.choice(VALUE_FLOORS)
        if floor:
            params["min_market_value_eur"] = floor
        return "/api/players?" + urlencode(params)

    def next(self) -> tuple[str, bool]:
        """Повертає (шлях, чи повтор)."""
        with self._lock:
            if self._history and self._rng.random() < self._repeat_ratio:
                return self._rng.choice(self._history), True
            kind = self._kind()          # вид запиту вибираємо один раз, щоб повторні спроби не збивали пропорцію 40/40/20
            path = self._fresh(kind)
            for _ in range(5):
                if path not in self._seen:
                    break
                path = self._fresh(kind)
            repeat = path in self._seen
            if len(self._seen) > 50_000:
                self._seen.clear()
            self._seen.add(path)
            self._history.append(path)
            return path, repeat


class HttpRequester:
    """GET-запити до сайту з постійним з'єднанням на кожен потік."""

    def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
        self.host, self.port, self.timeout = host, port, timeout
        self._local = threading.local()

    def __call__(self, path: str):
        """Повертає (код, значення X-Cache, мс). Код 0 = немає зв'язку."""
        started = time.perf_counter()
        for attempt in (0, 1):
            conn = getattr(self._local, "conn", None)
            if conn is None:
                conn = self._local.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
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


class ReadDaemon:
    def __init__(self, pool: PlayerPool, log: EventLog, *, workers: int = 32, seed=None) -> None:
        self._pool, self._log, self._workers, self._seed = pool, log, workers, seed
        self._lock = threading.Lock()
        self._counter_lock = threading.Lock()
        self._rate = 0
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._queue: queue.Queue = queue.Queue(maxsize=max(50, workers * 4))
        self._requester = None
        self.reset_counters()

    def reset_counters(self) -> None:
        self.requests = self.ok = self.errors = self.dropped = self.repeats = 0
        self.codes: Counter = Counter()
        self._latencies: deque = deque(maxlen=500)
        self._cache_flags: deque = deque(maxlen=200)
        self._second_latencies: list[float] = []

    @property
    def running(self) -> bool:
        return any(t.is_alive() for t in self._threads)

    def start(self, rate: int, requester) -> None:
        with self._lock:
            if self.running:
                self._rate = rate
                return
            self._rate, self._requester = rate, requester
            self._stop = threading.Event()
            self._queue = queue.Queue(maxsize=max(50, self._workers * 4))
            self._threads = [threading.Thread(target=self._produce, name="read-producer", daemon=True)]
            self._threads += [threading.Thread(target=self._work, name=f"read-worker-{i}", daemon=True)
                              for i in range(self._workers)]
            for t in self._threads:
                t.start()
        self._log.write("INFO", f"Читання запущено: {rate} запитів/с (40% id, 40% пошук, 20% фільтри)")

    def set_rate(self, rate: int) -> None:
        if rate != self._rate:
            self._rate = rate
            self._log.write("INFO", f"Швидкість читання змінено: {rate} запитів/с")

    def stop(self) -> bool:
        if not self.running:
            return False
        self._stop.set()
        self._log.write("INFO", f"Читання зупинено. Запитів {self.requests}, помилок {self.errors}")
        return True

    def wait(self, timeout: float = 10.0) -> None:
        end = time.monotonic() + timeout
        for t in list(self._threads):
            t.join(max(0.0, end - time.monotonic()))

    def _produce(self) -> None:
        try:
            maker = QueryMaker(self._pool.get(), self._seed)
        except Exception as exc:       # noqa: BLE001
            self._log.write("ERROR", f"Не вдалося підготувати запити: {exc}")
            self._stop.set()
            return
        owed, last = 0.0, time.monotonic()
        while not self._stop.is_set():
            time.sleep(0.02)
            now = time.monotonic()
            owed += self._rate * (now - last)
            last = now
            while owed >= 1 and not self._stop.is_set():
                owed -= 1
                item = maker.next()
                try:
                    self._queue.put_nowait(item)
                except queue.Full:
                    self.dropped += 1
                    self._log.write("WARNING", "Читання не встигає за заданою швидкістю: запити втрачаються",
                                    throttle_key="read-drop")

    def _work(self) -> None:
        while not (self._stop.is_set() and self._queue.empty()):
            try:
                path, repeat = self._queue.get(timeout=0.2)
            except queue.Empty:
                continue
            status, cache, ms = self._requester(path)
            good = 200 <= status < 400
            with self._counter_lock:
                self.requests += 1
                self.repeats += int(repeat)
                self.codes[str(status)] += 1
                if good:
                    self.ok += 1
                else:
                    self.errors += 1
                self._latencies.append(ms)
                self._second_latencies.append(ms)
                if cache:
                    self._cache_flags.append(cache.lower() in ("hit", "wait"))
            if not good:
                self._log.write("ERROR", f"Помилка читання: HTTP {status or 'немає зв’язку'} · {path.split('?')[0]}",
                                throttle_key=f"read-error-{status}")

    def take_second(self) -> tuple[int, float | None, float | None]:
        """Для щосекундного семплера: (скільки запитів, p95, середнє) за останній інтервал."""
        with self._counter_lock:
            values, self._second_latencies = self._second_latencies, []
        values.sort()
        if not values:
            return 0, None, None
        return len(values), percentile(values, 95), sum(values) / len(values)

    def snapshot(self) -> dict:
        lat = sorted(self._latencies)
        hits = sum(self._cache_flags)
        return {"running": self.running, "rate": self._rate, "requests": self.requests, "ok": self.ok,
                "errors": self.errors, "dropped": self.dropped,
                "repeat_pct": round(self.repeats / self.requests * 100, 1) if self.requests else None,
                "avg_ms": round(sum(lat) / len(lat), 1) if lat else None,
                "p95_ms": round(percentile(lat, 95), 1) if lat else None,
                "cache_hit_pct": round(hits / len(self._cache_flags) * 100) if self._cache_flags else None,
                "codes": dict(self.codes)}


# ------------------------------------------------------------------ спільний вузол

class TrafficHub:
    """Об'єднує запис і читання, щосекунди знімає показники для графіка й веде лог."""

    def __init__(self, store, *, logger=None, players_loader=None, writers: int = int(os.getenv("WRITE_WRITERS", "12")), read_workers: int = 32,
                 seed=None) -> None:
        self.store = store
        self.log = EventLog(logger)
        self.pool = PlayerPool(players_loader or store.sample_players)
        self.writer = WriteGenerator(store, self.pool, self.log, writers=writers, seed=seed)
        self.reader = ReadDaemon(self.pool, self.log, workers=read_workers, seed=seed)
        self._timeline: deque = deque(maxlen=TIMELINE_LIMIT)
        self._sampler: threading.Thread | None = None
        self._lock = threading.Lock()
        self._count_cache = (0.0, 0)
        self._prev_saved = 0
        self.reader_requester = None      # у тестах підставляється замість HTTP-запитувача

    # -- керування

    def set_write(self, running: bool, rate: int, concern: str) -> None:
        if running:
            if not self.writer.running:
                try:
                    self.log.write("INFO", f"Підготовка колекції: {self.store.ensure()}")
                except Exception as exc:       # noqa: BLE001
                    self.log.write("ERROR", f"База недоступна, запис не запущено ({exc.__class__.__name__})")
                    raise TrafficError("rate", "MongoDB недоступна: запис не запущено.") from exc
                self.writer.start(rate, concern)
                self._prev_saved = self.writer.saved
            else:
                self.writer.set_rate(rate)
            self._ensure_sampler()
        else:
            self.writer.stop()

    def set_read(self, running: bool, rate: int, requester) -> None:
        if running:
            if not self.reader.running:
                self.reader.start(rate, requester)
            else:
                self.reader.set_rate(rate)
            self._ensure_sampler()
        else:
            self.reader.stop()

    @property
    def running(self) -> bool:
        return self.writer.running or self.reader.running

    def clear(self) -> None:
        if self.running:
            raise RuntimeError("Спочатку зупиніть запис і читання.")
        self.store.clear()
        self.writer.reset_counters()
        self.reader.reset_counters()
        self._timeline.clear()
        self._count_cache = (0.0, 0)
        self.log.clear()          # ідентифікатори рядків починаються знову з 1: сторінка скидає свій лічильник так само
        self.log.write("INFO", "Колекцію scouting_reports очищено, лічильники скинуто")

    def stop_all(self) -> None:
        self.writer.stop()
        self.reader.stop()

    # -- семплер

    def _ensure_sampler(self) -> None:
        with self._lock:
            if self._sampler is None or not self._sampler.is_alive():
                self._sampler = threading.Thread(target=self._sample_loop, name="traffic-sampler", daemon=True)
                self._sampler.start()

    def _sample_loop(self) -> None:
        idle_ticks = 0
        saved_before = self.writer.saved
        while True:
            time.sleep(1.0)
            saved_now = self.writer.saved
            count, p95, avg = self.reader.take_second()
            self._timeline.append({"write": saved_now - saved_before, "read": count,
                                   "p95": None if p95 is None else round(p95, 1),
                                   "avg": None if avg is None else round(avg, 1)})
            saved_before = saved_now
            idle_ticks = 0 if self.running else idle_ticks + 1
            if idle_ticks >= 3:
                return

    # -- стан для сторінки

    def collection_count(self) -> int | None:
        now = time.monotonic()
        at, value = self._count_cache
        if self.running and now - at < 2.0:      # кеш лише під час запису: count на кластері не безкоштовний
            return value
        try:
            value = self.store.count()
        except Exception:       # noqa: BLE001
            return None
        self._count_cache = (now, value)
        return value

    def status(self, since: int = 0) -> dict:
        return {"write": self.writer.snapshot(), "read": self.reader.snapshot(),
                "timeline": list(self._timeline), "in_collection": self.collection_count(),
                "log": self.log.since(since), "log_last": self.log.last_id,
                "limits": {"write": [WRITE_MIN, WRITE_MAX], "read": [READ_MIN, READ_MAX]}}
