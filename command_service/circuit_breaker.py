"""Circuit breaker («автоматичний вимикач») для зовнішніх сервісів: Redis, Elasticsearch, Neo4j.

Три стани:
  CLOSED     усе працює, запити йдуть до сервісу; рахуються помилки поспіль;
  OPEN       після ``failure_threshold`` помилок поспіль сервіс вважається мертвим: запити до нього
             не відправляються взагалі (виклик одразу отримує відмову і переходить на запасний шлях);
  HALF_OPEN  через ``reset_timeout`` секунд пропускається один пробний запит: вдалий повертає CLOSED,
             невдалий знову відкриває вимикач.

Вимикач нічого не знає про сам сервіс: адаптер питає ``allow()`` перед запитом і повідомляє результат
через ``record_success()`` або ``record_failure()``. Усі лічильники доступні через ``snapshot()``, звідки їх
бере панель здоров'я.
"""
from __future__ import annotations

import threading
from datetime import datetime, timezone
from time import monotonic
from typing import Callable

CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"

DEFAULT_FAILURE_THRESHOLD = 3
DEFAULT_RESET_TIMEOUT_SEC = 10.0


class CircuitBreaker:
    def __init__(self, name: str, *, failure_threshold: int = DEFAULT_FAILURE_THRESHOLD,
                 reset_timeout: float = DEFAULT_RESET_TIMEOUT_SEC, clock: Callable[[], float] = monotonic,
                 wall: Callable[[], datetime] | None = None,
                 on_change: Callable[[str, str, str], None] | None = None) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold має бути не менше 1")
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout = float(reset_timeout)
        self._clock = clock
        self._wall = wall or (lambda: datetime.now(timezone.utc))
        self.on_change = on_change
        self._lock = threading.Lock()
        self._state = CLOSED
        self._opened_at = 0.0
        self._probe_started = None            # коли розпочато пробний запит у HALF_OPEN
        self.consecutive_failures = 0
        self.failures_total = 0
        self.successes_total = 0
        self.opened_count = 0
        self.rejected_count = 0
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None
        self.last_success_at: datetime | None = None
        self.opened_at_wall: datetime | None = None

    # ---- стан ----------------------------------------------------------------------------------

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    def _switch(self, new: str) -> str:
        """Змінює стан (під замком). Сповіщення відправляється після звільнення замка викликачем."""
        old, self._state = self._state, new
        return old

    def _notify(self, old: str | None, new: str) -> None:
        if old is not None and old != new and self.on_change is not None:
            try:
                self.on_change(self.name, old, new)
            except Exception:       # noqa: BLE001  журнал не повинен ламати запит
                pass

    # ---- API для адаптерів ---------------------------------------------------------------------

    def allow(self) -> bool:
        """Чи можна зараз звертатися до сервісу. False означає: не чіпати, використати запасний шлях."""
        changed = None
        with self._lock:
            now = self._clock()
            if self._state == CLOSED:
                return True
            if self._state == OPEN:
                if now - self._opened_at >= self.reset_timeout:
                    changed = self._switch(HALF_OPEN)
                    self._probe_started = now
                    allowed = True
                else:
                    self.rejected_count += 1
                    allowed = False
            else:       # HALF_OPEN: пробний запит уже йде, інші чекають його результату
                if self._probe_started is not None and now - self._probe_started < self.reset_timeout:
                    self.rejected_count += 1
                    allowed = False
                else:   # пробний запит «загубився»: дозволяємо новий
                    self._probe_started = now
                    allowed = True
        self._notify(changed, HALF_OPEN)
        return allowed

    def record_success(self) -> None:
        changed = None
        with self._lock:
            self.successes_total += 1
            self.consecutive_failures = 0
            self.last_success_at = self._wall()
            if self._state != CLOSED:
                changed = self._switch(CLOSED)
            self._probe_started = None
        self._notify(changed, CLOSED)

    def record_failure(self, error: BaseException | str | None = None) -> None:
        changed = None
        with self._lock:
            self.failures_total += 1
            self.consecutive_failures += 1
            self.last_error = (type(error).__name__ if isinstance(error, BaseException) else str(error)) \
                if error is not None else "помилка"
            self.last_error_at = self._wall()
            if self._state == HALF_OPEN or (self._state == CLOSED
                                            and self.consecutive_failures >= self.failure_threshold):
                changed = self._switch(OPEN)
                self._opened_at = self._clock()
                self.opened_at_wall = self._wall()
                self.opened_count += 1
            self._probe_started = None
        self._notify(changed, OPEN)

    # ---- метрики -------------------------------------------------------------------------------

    def snapshot(self) -> dict:
        with self._lock:
            now = self._clock()
            retry_in = max(0.0, self.reset_timeout - (now - self._opened_at)) if self._state == OPEN else 0.0
            iso = lambda v: v.isoformat(timespec="seconds") if v else None      # noqa: E731
            return {
                "name": self.name, "state": self._state,
                "consecutive_failures": self.consecutive_failures, "failure_threshold": self.failure_threshold,
                "failures_total": self.failures_total, "successes_total": self.successes_total,
                "opened_count": self.opened_count, "rejected_count": self.rejected_count,
                "last_error": self.last_error, "last_error_at": iso(self.last_error_at),
                "last_success_at": iso(self.last_success_at), "opened_at": iso(self.opened_at_wall),
                "retry_in_sec": round(retry_in, 1), "reset_timeout_sec": self.reset_timeout,
            }

    def reset(self) -> None:
        """Повертає вимикач у початковий стан і обнуляє лічильники (для тестів і кнопки «скинути»)."""
        with self._lock:
            self._state, self._probe_started = CLOSED, None
            self.consecutive_failures = self.failures_total = self.successes_total = 0
            self.opened_count = self.rejected_count = 0
            self.last_error = self.last_error_at = self.last_success_at = self.opened_at_wall = None
