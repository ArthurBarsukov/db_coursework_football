"""Кеш досьє гравця в оперативній пам'яті (Redis) поверх будь-якого сховища.

Схема така: перший запит гравця іде в MongoDB, готова відповідь на TTL секунд кладеться в Redis,
усі наступні користувачі отримують її з пам'яті. Кеш спільний для всіх користувачів сервера.

* TTL змінюється під час роботи (``set_ttl``); 0 вимикає кеш.
* Якщо кілька користувачів одночасно просять гравця, якого ще немає в кеші, у базу йде лише один запит,
  решта коротко чекають і беруть готовий результат (захист від «cache stampede»).
* Після запису нового виступу кеш цього гравця скидається (``invalidate_player``).
* Redis недоступний або не заданий: кеш просто вимкнено, відповіді йдуть із бази.
"""
from __future__ import annotations

import os
import time
from collections.abc import Callable
from typing import NamedTuple

MAX_TTL_SEC = 3600


class Loaded(NamedTuple):
    payload: str          # готова відповідь (JSON-рядок)
    cacheable: bool       # False для помилок і неповних (деградованих) відповідей


class DossierCache:
    def __init__(
        self,
        store=None,
        default_ttl: int | None = None,
        *,
        lock_wait_sec: float = 2.0,
        poll_sec: float = 0.05,
        clock=time.monotonic,
        sleep=time.sleep,
    ) -> None:
        self.store = store
        env_ttl = os.getenv("DOSSIER_CACHE_TTL_SEC")
        self.default_ttl = int(default_ttl if default_ttl is not None else (env_ttl or 15))
        self.lock_wait_sec = lock_wait_sec
        self.poll_sec = poll_sec
        self._clock, self._sleep = clock, sleep
        self._ttl_cache = (0.0, self.default_ttl)       # (до якого моменту діє, значення)

    # ---- налаштування ---------------------------------------------------

    @property
    def available(self) -> bool:
        return self.store is not None

    def ttl(self) -> int:
        """Поточний TTL: зі спільного налаштування в Redis, інакше значення за замовчуванням."""
        if self.store is None:
            return 0
        now = self._clock()
        if now >= self._ttl_cache[0]:
            stored = self.store.get_ttl()
            self._ttl_cache = (now + 1.0, stored if stored is not None else self.default_ttl)
        return self._ttl_cache[1]

    def set_ttl(self, seconds: int) -> int:
        seconds = max(0, min(int(seconds), MAX_TTL_SEC))
        if self.store is not None:
            self.store.set_ttl(seconds)
        self._ttl_cache = (self._clock() + 1.0, seconds)
        return seconds

    # ---- читання через кеш ----------------------------------------------

    def get_or_load(self, player_id: int, variant: str, loader: Callable[[], Loaded]) -> tuple[str, str]:
        """
        Повертає (відповідь, джерело). Джерело: ``hit`` (з пам'яті), ``wait`` (дочекались, поки
        інший запит наповнив кеш), ``miss`` (взяли з бази й закешували), ``off`` (кеш вимкнено).
        """
        ttl = self.ttl()
        if self.store is None or ttl <= 0:
            return loader().payload, "off"

        cached = self.store.get_dossier(player_id, variant)
        if cached is not None:
            self.store.record("hit")
            return cached, "hit"

        token = self.store.acquire_lock(player_id, variant)
        if token == "redis-down":                       # Redis недоступний: працюємо без кешу, не чекаючи
            return loader().payload, "off"
        if token is None:
            # Хтось уже завантажує цього гравця: чекаємо готовий результат замість другого запиту в базу.
            deadline = self._clock() + self.lock_wait_sec
            while self._clock() < deadline:
                self._sleep(self.poll_sec)
                cached = self.store.get_dossier(player_id, variant)
                if cached is not None:
                    self.store.record("hit")
                    return cached, "wait"
        try:
            loaded = loader()
            if loaded.cacheable:
                self.store.set_dossier(player_id, variant, loaded.payload, ttl)
            self.store.record("miss")
            return loaded.payload, "miss"
        finally:
            if token is not None:
                self.store.release_lock(player_id, variant, token)

    # ---- інвалідація й керування ----------------------------------------

    def invalidate_player(self, player_id) -> int:
        """Викликається після запису нового виступу: старе досьє більше не віддаємо."""
        if self.store is None or player_id is None:
            return 0
        return self.store.invalidate_player(int(player_id))

    def clear(self) -> int:
        return self.store.clear() if self.store is not None else 0

    def status(self) -> dict:
        stats = self.store.stats() if self.store is not None else {"up": False}
        hits, misses = stats.get("hits", 0), stats.get("misses", 0)
        total = hits + misses
        return {
            "configured": self.store is not None,
            "up": bool(stats.get("up")),
            "ttl": self.ttl(),
            "hits": hits,
            "misses": misses,
            "hit_rate_pct": round(hits / total * 100, 1) if total else 0.0,
            "keys": stats.get("keys", 0),
            "used_memory": stats.get("used_memory"),
        }
