"""Redis як кеш у оперативній пам'яті для готових відповідей досьє гравця.

Кеш лише прискорює читання: коли Redis недоступний, адаптер не кидає винятків, а поводиться
як порожній кеш, тож сайт працює далі через MongoDB (повільніше). Щоб не гальмувати кожен запит
таймаутом, звернення до Redis проходять через circuit breaker: після кількох помилок поспіль він
«відкривається» і Redis не турбують, поки не мине пауза й пробний запит не вдасться.
"""
from __future__ import annotations

import os
import uuid
from time import monotonic

from command_service.circuit_breaker import CircuitBreaker
from command_service.ports.output import CacheStorePort

DEFAULT_URL = "redis://localhost:6379/0"
KEY_PREFIX = "dossier:v1"
BACKOFF_SEC = 10.0
LOCK_REDIS_DOWN = "redis-down"   # особливий «токен»: Redis недоступний, чекати блокування немає сенсу
_DOWN = object()


class RedisAdapter(CacheStorePort):
    def __init__(self, redis_client=None, url: str | None = None, *, clock=monotonic,
                 breaker: CircuitBreaker | None = None):
        if redis_client is None:
            import redis  # імпорт тут: без пакета сайт усе одно стартує без кешу

            redis_client = redis.Redis.from_url(
                url or DEFAULT_URL,
                socket_timeout=0.25,
                socket_connect_timeout=0.25,
                decode_responses=True,
            )
        self._r = redis_client
        self._clock = clock
        self.breaker = breaker or CircuitBreaker("redis", reset_timeout=BACKOFF_SEC, clock=clock)

    @classmethod
    def from_env(cls) -> "RedisAdapter | None":
        """None, якщо REDIS_URL не задано: тоді кешу просто немає."""
        url = os.getenv("REDIS_URL", "").strip()
        if not url:
            return None
        try:
            return cls(url=url)
        except ImportError:
            return None

    # ---- службове -------------------------------------------------------

    def _call(self, fn, default=None):
        if not self.breaker.allow():          # вимикач відкрито: Redis не турбуємо
            return default
        try:
            result = fn()
        except Exception as exc:  # noqa: BLE001: будь-яка помилка Redis = «кешу немає»
            self.breaker.record_failure(exc)
            return default
        self.breaker.record_success()
        return result

    @staticmethod
    def _key(player_id: int, variant: str) -> str:
        return f"{KEY_PREFIX}:{int(player_id)}:{variant}"

    @staticmethod
    def _index(player_id: int) -> str:
        return f"{KEY_PREFIX}:idx:{int(player_id)}"

    @staticmethod
    def _lock(player_id: int, variant: str) -> str:
        return f"lock:{KEY_PREFIX}:{int(player_id)}:{variant}"

    # ---- досьє ----------------------------------------------------------

    def get_dossier(self, player_id: int, variant: str) -> str | None:
        return self._call(lambda: self._r.get(self._key(player_id, variant)))

    def set_dossier(self, player_id: int, variant: str, payload: str, ttl_seconds: int) -> None:
        if ttl_seconds <= 0:
            return
        key, index = self._key(player_id, variant), self._index(player_id)

        def write():
            pipe = self._r.pipeline()
            pipe.set(key, payload, ex=ttl_seconds)
            pipe.sadd(index, key)                       # індекс ключів гравця для інвалідації
            pipe.expire(index, max(ttl_seconds, 1) * 2)
            pipe.execute()

        self._call(write)

    def invalidate_player(self, player_id: int) -> int:
        index = self._index(player_id)

        def drop():
            keys = list(self._r.smembers(index))
            if keys:
                self._r.delete(*keys)
            self._r.delete(index)
            return len(keys)

        return self._call(drop, 0) or 0

    def clear(self) -> int:
        def drop():
            keys = list(self._r.scan_iter(match=f"{KEY_PREFIX}:*", count=500))
            if keys:
                self._r.delete(*keys)
            return len(keys)

        return self._call(drop, 0) or 0

    # ---- блокування від одночасних перших запитів ----------------------

    def acquire_lock(self, player_id: int, variant: str, ttl_ms: int = 5000) -> str | None:
        token = uuid.uuid4().hex
        ok = self._call(lambda: self._r.set(self._lock(player_id, variant), token, nx=True, px=ttl_ms), _DOWN)
        if ok is _DOWN:
            return LOCK_REDIS_DOWN
        return token if ok else None            # None: блокування вже утримує інший запит

    def release_lock(self, player_id: int, variant: str, token: str) -> None:
        key = self._lock(player_id, variant)

        def release():
            if self._r.get(key) == token:               # чужого блокування не знімаємо
                self._r.delete(key)

        self._call(release)

    # ---- налаштування й статистика --------------------------------------

    def get_ttl(self) -> int | None:
        raw = self._call(lambda: self._r.get("config:dossier_ttl"))
        return int(raw) if raw not in (None, "") else None

    def set_ttl(self, seconds: int) -> None:
        self._call(lambda: self._r.set("config:dossier_ttl", int(seconds)))

    def record(self, outcome: str) -> None:
        if outcome in ("hit", "miss"):
            self._call(lambda: self._r.incr(f"stat:dossier:{outcome}"))

    def stats(self) -> dict:
        def read():
            hits, misses = self._r.mget("stat:dossier:hit", "stat:dossier:miss")
            keys = sum(1 for _ in self._r.scan_iter(match=f"{KEY_PREFIX}:[0-9]*", count=500))
            try:
                used = self._r.info("memory").get("used_memory_human")
            except Exception:  # noqa: BLE001: обсяг пам'яті лише довідковий, збій INFO не означає, що Redis лежить
                used = None
            return {"up": True, "hits": int(hits or 0), "misses": int(misses or 0),
                    "keys": keys, "used_memory": used}

        return self._call(read, {"up": False, "hits": 0, "misses": 0, "keys": 0, "used_memory": None})

    def reset_stats(self) -> None:
        self._call(lambda: self._r.delete("stat:dossier:hit", "stat:dossier:miss"))
