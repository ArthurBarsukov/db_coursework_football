"""Neo4j: графова проєкція футбольних даних (гравці, клуби, турніри, тактична схожість).

Основне сховище це MongoDB. Граф похідний: його можна перебудувати з MongoDB (GraphBuilder), а всі записи
у ньому ідемпотентні (MERGE), тож повторна побудова не створює дублікатів.

Модель:
    (:Player)-[:PLAYED_FOR {matches}]->(:Club)
    (:Player)-[:PLAYED_IN  {matches}]->(:Competition)
    (:Player)-[:SIMILAR_TO {diff}]->(:Player)   не більше 5 найближчих за рейтингом, та сама sub_position і foot
"""
from __future__ import annotations

import os
import threading
import time
from collections import defaultdict
from typing import Iterable, Iterator, List

from command_service.circuit_breaker import CircuitBreaker
from command_service.dto import ClubDTO, PlayerDTO

try:                                   # пакет може бути не встановлений: тоді граф просто вимкнений
    from neo4j import GraphDatabase
    from neo4j.exceptions import AuthError, DriverError, Neo4jError, ServiceUnavailable, SessionExpired
except ImportError:                    # pragma: no cover
    GraphDatabase = None
    AuthError = DriverError = Neo4jError = ServiceUnavailable = SessionExpired = ()

SIMILAR_MAX_DIFF = 0.5       # найбільша різниця середніх рейтингів
SIMILAR_PER_PLAYER = 5       # скільки найближчих аналогів зберігається для кожного гравця
PATH_MAX_HOPS = 8            # найдовший ланцюжок «гравець - клуб - гравець - ...»
BACKOFF_SEC = 10.0

SCHEMA = (
    "CREATE CONSTRAINT player_id IF NOT EXISTS FOR (p:Player) REQUIRE p.player_id IS UNIQUE",
    "CREATE CONSTRAINT club_id IF NOT EXISTS FOR (c:Club) REQUIRE c.club_id IS UNIQUE",
    "CREATE CONSTRAINT competition_id IF NOT EXISTS FOR (c:Competition) REQUIRE c.competition_id IS UNIQUE",
)

Q_PLAYERS = """
UNWIND $rows AS r
MERGE (p:Player {player_id: r.player_id})
SET p.name = r.name, p.position = r.position, p.sub_position = r.sub_position, p.foot = r.foot,
    p.rating = r.rating, p.market_value = r.market_value, p.club_id = r.club_id, p.club_name = r.club_name
"""
Q_CLUBS = """
UNWIND $rows AS r
MERGE (c:Club {club_id: r.club_id})
SET c.name = r.name, c.competition_id = r.competition_id
"""
Q_COMPETITIONS = """
UNWIND $rows AS r
MERGE (c:Competition {competition_id: r.competition_id})
SET c.name = r.name, c.country = r.country
"""
Q_PLAYED_FOR = """
UNWIND $rows AS r
MATCH (p:Player {player_id: r.player_id})
MERGE (c:Club {club_id: r.club_id})
MERGE (p)-[e:PLAYED_FOR]->(c)
SET e.matches = r.matches
"""
Q_PLAYED_IN = """
UNWIND $rows AS r
MATCH (p:Player {player_id: r.player_id})
MERGE (c:Competition {competition_id: r.competition_id})
MERGE (p)-[e:PLAYED_IN]->(c)
SET e.matches = r.matches
"""
Q_SIMILAR = """
UNWIND $rows AS r
MATCH (a:Player {player_id: r.a})
MATCH (b:Player {player_id: r.b})
MERGE (a)-[s:SIMILAR_TO]->(b)
SET s.diff = r.diff
"""
Q_CLEAR_SIMILAR = "MATCH ()-[s:SIMILAR_TO]->() CALL { WITH s DELETE s } IN TRANSACTIONS OF 10000 ROWS"
Q_CLEAR_ALL = "MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS"

Q_ANALOGS = """
MATCH (:Player {player_id: $pid})-[s:SIMILAR_TO]->(a:Player)
RETURN a.player_id AS player_id, a.name AS name, a.position AS position, a.sub_position AS sub_position,
       a.foot AS foot, a.club_id AS club_id, a.club_name AS club_name, a.market_value AS market_value,
       a.rating AS rating, s.diff AS diff
ORDER BY diff ASC, player_id ASC
LIMIT $limit
"""
Q_TEAMMATES = """
MATCH (p:Player {player_id: $pid})-[x:PLAYED_FOR]->(c:Club)<-[y:PLAYED_FOR]-(t:Player)
WHERE t <> p
WITH t, collect(coalesce(c.name, toString(c.club_id))) AS clubs,
     sum(CASE WHEN x.matches < y.matches THEN x.matches ELSE y.matches END) AS overlap
RETURN t.player_id AS player_id, t.name AS name, t.position AS position, t.sub_position AS sub_position,
       t.club_name AS club_name, clubs, size(clubs) AS common_clubs, overlap
ORDER BY common_clubs DESC, overlap DESC, player_id ASC
LIMIT $limit
"""
Q_PATH = """
MATCH (a:Player {player_id: $a}), (b:Player {player_id: $b})
MATCH path = shortestPath((a)-[:PLAYED_FOR*..%d]-(b))
RETURN [n IN nodes(path) | {kind: head(labels(n)), id: coalesce(n.player_id, n.club_id),
                            name: coalesce(n.name, toString(n.club_id))}] AS nodes
""" % PATH_MAX_HOPS
Q_CLUB = """
MATCH (c:Club {club_id: $cid})
OPTIONAL MATCH (p:Player)-[:PLAYED_FOR]->(c)
RETURN c.club_id AS club_id, c.name AS name, c.competition_id AS competition_id, count(p) AS players
"""
Q_PLAYER_EXISTS = "MATCH (p:Player {player_id: $pid}) RETURN p.player_id AS player_id"
Q_COUNTS = (
    ("players", "MATCH (n:Player) RETURN count(n) AS n"),
    ("clubs", "MATCH (n:Club) RETURN count(n) AS n"),
    ("competitions", "MATCH (n:Competition) RETURN count(n) AS n"),
    ("played_for", "MATCH ()-[r:PLAYED_FOR]->() RETURN count(r) AS n"),
    ("played_in", "MATCH ()-[r:PLAYED_IN]->() RETURN count(r) AS n"),
    ("similar_to", "MATCH ()-[r:SIMILAR_TO]->() RETURN count(r) AS n"),
)


class GraphUnavailable(Exception):
    """Neo4j не підключено або не відповідає."""


def compute_similar(rows: Iterable[dict], max_diff: float = SIMILAR_MAX_DIFF,
                    per_player: int = SIMILAR_PER_PLAYER) -> Iterator[dict]:
    """Для кожного гравця знаходить до `per_player` найближчих за рейтингом гравців з тією самою sub_position
    і робочою ногою, різниця рейтингів не більша за `max_diff`. Рядки: {player_id, sub_position, foot, rating}.

    Групи відсортовано за рейтингом, і від кожного гравця вправо й вліво йдуть два вказівники, тож кожен гравець
    коштує O(per_player), а не O(розмір групи)."""
    groups: dict[tuple, list[tuple[float, int]]] = defaultdict(list)
    for r in rows:
        if r.get("rating") is None or not r.get("sub_position") or not r.get("foot"):
            continue
        groups[(r["sub_position"], r["foot"])].append((float(r["rating"]), int(r["player_id"])))
    for members in groups.values():
        members.sort()
        n = len(members)
        for i, (rating, pid) in enumerate(members):
            left, right, picked = i - 1, i + 1, 0
            while picked < per_player:
                dl = rating - members[left][0] if left >= 0 else None
                dr = members[right][0] - rating if right < n else None
                if dl is not None and dl > max_diff:
                    dl = None
                if dr is not None and dr > max_diff:
                    dr = None
                if dl is None and dr is None:
                    break
                if dr is None or (dl is not None and dl <= dr):
                    other, diff, left = members[left][1], dl, left - 1
                else:
                    other, diff, right = members[right][1], dr, right + 1
                yield {"a": pid, "b": other, "diff": round(diff, 4)}
                picked += 1


def _player_dto(row: dict) -> PlayerDTO:
    return PlayerDTO(
        player_id=row["player_id"], name=row.get("name") or str(row["player_id"]), position=row.get("position"),
        sub_position=row.get("sub_position"), foot=row.get("foot"), current_club_id=row.get("club_id"),
        current_club_name=row.get("club_name"), market_value_eur=row.get("market_value"),
        avg_performance_score=row.get("rating"))


class Neo4jAdapter:
    def __init__(self, driver=None, clock=time.monotonic, backoff: float = BACKOFF_SEC,
                 breaker: CircuitBreaker | None = None) -> None:
        self._driver = driver
        self._clock = clock
        self.breaker = breaker or CircuitBreaker("neo4j", reset_timeout=backoff, clock=clock)
        self._counts_cache: tuple[float, dict] | None = None
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls):
        """Адаптер за NEO4J_URI (+ NEO4J_USER/NEO4J_PASSWORD, якщо автентифікація ввімкнена). Без змінної: None."""
        uri = os.getenv("NEO4J_URI")
        if not uri or GraphDatabase is None:
            return None
        user = os.getenv("NEO4J_USER")
        auth = (user, os.getenv("NEO4J_PASSWORD", "")) if user else None
        return cls(GraphDatabase.driver(uri, auth=auth, connection_timeout=3, connection_acquisition_timeout=5,
                                        max_transaction_retry_time=2))

    @property
    def configured(self) -> bool:
        return self._driver is not None

    # ------------------------------------------------------------------ виконання запитів
    def _run(self, query: str, **params) -> list[dict]:
        if self._driver is None:
            raise GraphUnavailable("Neo4j не підключено")
        if not self.breaker.allow():
            raise GraphUnavailable("Neo4j недоступний (circuit breaker відкрито)")
        try:
            with self._driver.session() as session:
                rows = [record.data() for record in session.run(query, **params)]
        except (ServiceUnavailable, SessionExpired, AuthError, OSError) as exc:
            self.breaker.record_failure(exc)
            raise GraphUnavailable(f"Neo4j недоступний ({type(exc).__name__})") from exc
        except (Neo4jError, DriverError) as exc:
            self.breaker.record_success()          # сервер відповів, помилка в самому запиті
            raise GraphUnavailable(f"Помилка Neo4j: {getattr(exc, 'message', None) or type(exc).__name__}") from exc
        self.breaker.record_success()
        return rows

    # ------------------------------------------------------------------ читання (GraphRepositoryPort)
    def find_tactical_analogs(self, player_id: int, limit: int = 5) -> List[PlayerDTO]:
        rows = self._run(Q_ANALOGS, pid=int(player_id), limit=max(1, min(int(limit), 20)))
        return [_player_dto(r) for r in rows]

    def find_teammates(self, player_id: int, limit: int = 10) -> list[dict]:
        rows = self._run(Q_TEAMMATES, pid=int(player_id), limit=max(1, min(int(limit), 50)))
        return [{**r, "clubs": sorted(r.get("clubs") or [])} for r in rows]

    def shortest_path(self, player_a: int, player_b: int) -> list[dict] | None:
        """Ланцюжок вузлів між двома гравцями через клуби або None, якщо зв'язку немає."""
        if int(player_a) == int(player_b):
            rows = self._run(Q_PLAYER_EXISTS, pid=int(player_a))
            return [{"kind": "Player", "id": int(player_a), "name": ""}] if rows else None
        rows = self._run(Q_PATH, a=int(player_a), b=int(player_b))
        return rows[0]["nodes"] if rows else None

    def get_club_with_roster(self, club_id: int) -> ClubDTO | None:
        rows = self._run(Q_CLUB, cid=int(club_id))
        if not rows or rows[0].get("club_id") is None:
            return None
        r = rows[0]
        return ClubDTO(club_id=r["club_id"], club_name=r.get("name"),
                       domestic_competition_id=r.get("competition_id"), players_count=r.get("players") or 0)

    def has_player(self, player_id: int) -> bool:
        return bool(self._run(Q_PLAYER_EXISTS, pid=int(player_id)))

    # ------------------------------------------------------------------ запис (побудова проєкції)
    def ensure_schema(self) -> None:
        for statement in SCHEMA:
            self._run(statement)

    def clear(self, similar_only: bool = False) -> None:
        self._run(Q_CLEAR_SIMILAR if similar_only else Q_CLEAR_ALL)
        self._counts_cache = None

    def _load(self, query: str, rows: list[dict]) -> None:
        if rows:
            self._run(query, rows=rows)

    def load_players(self, rows): self._load(Q_PLAYERS, rows)
    def load_clubs(self, rows): self._load(Q_CLUBS, rows)
    def load_competitions(self, rows): self._load(Q_COMPETITIONS, rows)
    def load_played_for(self, rows): self._load(Q_PLAYED_FOR, rows)
    def load_played_in(self, rows): self._load(Q_PLAYED_IN, rows)
    def load_similar(self, rows): self._load(Q_SIMILAR, rows)

    # ------------------------------------------------------------------ стан
    def status(self) -> dict:
        """{up, players, clubs, ...}. Лічильники беруться зі сховища лічильників Neo4j і кешуються на 3 с."""
        if self._driver is None:
            return {"up": False}
        with self._lock:
            now = self._clock()
            if self._counts_cache and now - self._counts_cache[0] < 3:
                return {"up": True, **self._counts_cache[1]}
            try:
                counts = {key: (self._run(q)[0]["n"]) for key, q in Q_COUNTS}
            except GraphUnavailable:
                return {"up": False}
            self._counts_cache = (now, counts)
            return {"up": True, **counts}

    def close(self) -> None:
        if self._driver is not None:
            self._driver.close()
