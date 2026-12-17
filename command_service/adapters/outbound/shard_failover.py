"""
Читання з працюючих шардів напряму, коли якийсь шард повністю недоступний.

Звичайно все йде через mongos. Але коли жоден вузол шарда не відповідає, mongos
чекає на нього (до ~15 с на кожен запит), а `distinct` та `count` взагалі закінчуються помилкою.
Тому, поки відомо, що шард недоступний, цей репозиторій обходить mongos: запитує кожен
живий шард напряму (як це робить Spark) і складає відповіді в застосунку.

  * filter_players  - кожен шард повертає топ (offset + limit) за тим самим сортуванням,
                      далі зливаємо, прибираємо дублікати за player_id, робимо зріз;
  * count_players   - сума по живих шардах;
  * list_citizenships, get_* - об'єднання або перша знайдена відповідь.

Усе інше (запис виступів, аналітика) делегується основному репозиторію й, як і раніше,
працює через mongos. Коли шард повертається, стан оновлюється (кеш ~5 с), і запити знову
йдуть через mongos.

Обмеження: клуби й турніри (не шардовані колекції) лежать лише на первинному шарді бази;
якщо недоступний саме він, довідники порожні. Одразу після перенесення чанків на живому
шарді кілька хвилин можуть лежати тимчасові копії; дублікати гравців прибираються, але
підрахунок count у цей час трохи завищений.
"""
from __future__ import annotations

from dataclasses import replace
from typing import Any, Callable

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from command_service.adapters.outbound.mongo_adapter import ALLOWED_SORT_FIELDS, MongoAdapter

SELECTION_TIMEOUT_MS = 2000


def default_db_factory(db_name: str):
    """Пряме підключення до replica set шарда: усі його вузли, читання зі secondary."""
    def factory(shard: str, hosts: list[str]):
        uri = f"mongodb://{','.join(hosts)}/?replicaSet={shard}&readPreference=secondaryPreferred"
        client = MongoClient(uri, serverSelectionTimeoutMS=SELECTION_TIMEOUT_MS,
                             connectTimeoutMS=SELECTION_TIMEOUT_MS)
        return client[db_name]
    return factory


class ShardFailoverRepository:
    # методи, які мають окрему реалізацію при недоступному шарді
    FAILOVER = ("filter_players", "count_players", "list_citizenships", "get_player_by_id",
                "get_player_with_appearances", "get_appearances_by_player", "get_club_by_id",
                "get_competitions_by_ids", "get_players_by_club")

    def __init__(self, primary, state: Callable[..., dict | None], db_factory: Callable[[str, list[str]], Any],
                 adapter_factory: Callable[[Any], Any] = MongoAdapter) -> None:
        """
        primary - звичайний репозиторій (через mongos);
        state(force=False) -> {"unavailable": [...], "hosts": {шард: [вузли]}} або None, якщо стан невідомий;
        db_factory(шард, вузли) -> Database для прямого підключення.
        """
        self._primary = primary
        self._state = state
        self._db_factory = db_factory
        self._adapter_factory = adapter_factory
        self._adapters: dict[tuple, Any] = {}

    # ---------- допоміжне ----------
    def _live_adapters(self, state: dict) -> list:
        lost = set(state.get("unavailable") or [])
        adapters = []
        for shard, hosts in sorted((state.get("hosts") or {}).items()):
            if shard in lost or not hosts:
                continue
            key = (shard, tuple(hosts))
            if key not in self._adapters:
                self._adapters[key] = self._adapter_factory(self._db_factory(shard, list(hosts)))
            adapters.append(self._adapters[key])
        return adapters

    def _degraded(self, force: bool = False) -> list | None:
        """Живі шарди, якщо якийсь шард недоступний; інакше None (працюємо через mongos)."""
        try:
            state = self._state(force) if force else self._state()
        except PyMongoError:
            return None
        if state and state.get("unavailable"):
            adapters = self._live_adapters(state)
            return adapters or None
        return None

    def _call(self, name: str, *args, **kwargs):
        adapters = self._degraded()
        if adapters is None:
            try:
                return getattr(self._primary, name)(*args, **kwargs)
            except PyMongoError:
                # mongos міг не помітити збій: перевіряємо стан наново й пробуємо живі шарди
                adapters = self._degraded(force=True)
                if adapters is None:
                    raise
        return getattr(self, "_" + name)(adapters, *args, **kwargs)

    # ---------- методи з окремою реалізацією ----------
    @staticmethod
    def _sort_key(dto, field):
        value = getattr(dto, field, None)
        return (value is not None, value if value is not None else 0)

    def _filter_players(self, adapters, criteria, **kwargs):
        offset = max(0, int(criteria.offset))
        want = offset + max(1, int(criteria.limit))
        local = replace(criteria, offset=0, limit=want)
        seen: dict[int, Any] = {}
        for adapter in adapters:
            for dto in adapter.filter_players(local, max_limit=want):
                seen.setdefault(dto.player_id, dto)   # дублікати можливі лише від тимчасових копій
        field = criteria.sort_by if criteria.sort_by in ALLOWED_SORT_FIELDS else "market_value_eur"
        merged = sorted(seen.values(), key=lambda d: d.player_id)            # другий ключ: player_id зростає
        merged.sort(key=lambda d: self._sort_key(d, field), reverse=criteria.sort_order != 1)
        return merged[offset:offset + max(1, int(criteria.limit))]

    def _count_players(self, adapters, criteria):
        return sum(a.count_players(criteria) for a in adapters)

    def _list_citizenships(self, adapters):
        return sorted({c for a in adapters for c in a.list_citizenships()})

    def _first(self, adapters, method, *args, **kwargs):
        for adapter in adapters:
            found = getattr(adapter, method)(*args, **kwargs)
            if found:
                return found
        return None

    def _get_player_by_id(self, adapters, *a, **k):
        return self._first(adapters, "get_player_by_id", *a, **k)

    def _get_player_with_appearances(self, adapters, *a, **k):
        return self._first(adapters, "get_player_with_appearances", *a, **k)

    def _get_appearances_by_player(self, adapters, *a, **k):
        return self._first(adapters, "get_appearances_by_player", *a, **k) or []

    def _get_club_by_id(self, adapters, *a, **k):
        return self._first(adapters, "get_club_by_id", *a, **k)

    def _get_competitions_by_ids(self, adapters, *a, **k):
        merged: dict = {}
        for adapter in adapters:
            merged.update(adapter.get_competitions_by_ids(*a, **k))
        return merged

    def _get_players_by_club(self, adapters, club_id, limit=50):
        seen = {}
        for adapter in adapters:
            for dto in adapter.get_players_by_club(club_id, limit=limit):
                seen.setdefault(dto.player_id, dto)
        players = sorted(seen.values(), key=lambda d: d.player_id)
        players.sort(key=lambda d: self._sort_key(d, "market_value_eur"), reverse=True)
        return players[:limit]

    # ---------- публічний інтерфейс ----------
    def filter_players(self, criteria, **kwargs):
        return self._call("filter_players", criteria, **kwargs)

    def count_players(self, criteria):
        return self._call("count_players", criteria)

    def list_citizenships(self):
        return self._call("list_citizenships")

    def get_player_by_id(self, *a, **k):
        return self._call("get_player_by_id", *a, **k)

    def get_player_with_appearances(self, *a, **k):
        return self._call("get_player_with_appearances", *a, **k)

    def get_appearances_by_player(self, *a, **k):
        return self._call("get_appearances_by_player", *a, **k)

    def get_club_by_id(self, *a, **k):
        return self._call("get_club_by_id", *a, **k)

    def get_competitions_by_ids(self, *a, **k):
        return self._call("get_competitions_by_ids", *a, **k)

    def get_players_by_club(self, *a, **k):
        return self._call("get_players_by_club", *a, **k)

    def __getattr__(self, name):
        # усе інше (запис, аналітика, телеметрія) - основний репозиторій через mongos
        return getattr(self._primary, name)
