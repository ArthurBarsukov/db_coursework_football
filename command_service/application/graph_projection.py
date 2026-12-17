"""Побудова графа Neo4j із MongoDB у фоновому потоці з видимим прогресом."""
from __future__ import annotations

import threading
import time

from command_service.adapters.outbound.neo4j_adapter import GraphUnavailable, compute_similar

BATCH = 1000
STAGES = {"schema": "підготовка схеми", "refs": "клуби й турніри", "players": "гравці та їхні зв'язки",
          "similar": "тактична схожість"}


class GraphBuilder:
    def __init__(self, graph, source, log=None) -> None:
        self._graph, self._source, self._log = graph, source, log
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._state = {"state": "idle", "stage": "", "done": 0, "expected": 0, "message": "",
                       "started": None, "elapsed_sec": 0.0}

    def _write(self, level: str, text: str) -> None:
        if self._log is not None:
            getattr(self._log, level)("Граф · %s", text)

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self, recreate: bool = False) -> bool:
        with self._lock:
            if self.running:
                return False
            self._state.update(state="running", stage="schema", done=0, expected=0, message="",
                               started=time.monotonic())
            self._thread = threading.Thread(target=self.run, args=(recreate,), name="graph-builder", daemon=True)
            self._thread.start()
            return True

    def wait(self, timeout: float = 30.0) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def _stage(self, name: str) -> None:
        self._state["stage"] = name

    def run(self, recreate: bool = False) -> None:
        started = self._state["started"] or time.monotonic()
        self._state.update(state="running", started=started)
        try:
            graph, source = self._graph, self._source
            self._stage("schema")
            if recreate:
                graph.clear()
            graph.ensure_schema()
            self._stage("refs")
            graph.load_clubs(list(source.iter_clubs()))
            graph.load_competitions(list(source.iter_competitions()))
            self._stage("players")
            self._state["expected"] = source.count()
            nodes, club_edges, comp_edges, profile = [], [], [], []
            done = 0

            def flush() -> None:
                nonlocal nodes, club_edges, comp_edges
                graph.load_players(nodes)          # спершу вершини, потім ребра, які на них посилаються
                graph.load_played_for(club_edges)
                graph.load_played_in(comp_edges)
                nodes, club_edges, comp_edges = [], [], []

            for d in source.iter_players():
                pid = d.get("player_id")
                if pid is None:
                    continue
                pid = int(pid)
                rating = d.get("avg_performance_score")
                nodes.append({"player_id": pid, "name": d.get("name"), "position": d.get("position"),
                              "sub_position": d.get("sub_position"), "foot": d.get("foot"), "rating": rating,
                              "market_value": d.get("market_value_eur"), "club_id": d.get("current_club_id"),
                              "club_name": d.get("current_club_name")})
                club_edges += [{"player_id": pid, "club_id": int(c), "matches": n}
                               for c, n in (d.get("club_matches") or {}).items()]
                comp_edges += [{"player_id": pid, "competition_id": c, "matches": n}
                               for c, n in (d.get("comp_matches") or {}).items()]
                profile.append({"player_id": pid, "sub_position": d.get("sub_position"), "foot": d.get("foot"),
                                "rating": rating})
                done += 1
                if len(nodes) >= BATCH:
                    flush()
                    self._state["done"] = done
            flush()
            self._state["done"] = done
            self._stage("similar")
            graph.clear(similar_only=True)      # схожість перераховується з нуля, старі ребра не повинні лишатися
            batch, similar = [], 0
            for row in compute_similar(profile):
                batch.append(row)
                if len(batch) >= 5000:
                    graph.load_similar(batch)
                    similar += len(batch)
                    batch = []
            graph.load_similar(batch)
            similar += len(batch)
            self._state.update(state="done", message=f"Граф побудовано: {done} гравців, {similar} зв'язків схожості.")
            self._write("info", self._state["message"])
        except GraphUnavailable as exc:
            self._state.update(state="failed", message=f"Neo4j недоступний: {exc}")
            self._write("error", f"Побудову графа перервано: {exc}")
        except Exception as exc:       # noqa: BLE001  MongoDB недоступна тощо
            self._state.update(state="failed", message=f"Помилка: {type(exc).__name__}")
            self._write("error", f"Побудову графа перервано ({type(exc).__name__})")
        finally:
            self._state["elapsed_sec"] = round(time.monotonic() - started, 1)

    def status(self) -> dict:
        state = dict(self._state)
        if state["state"] == "running" and state["started"] is not None:
            state["elapsed_sec"] = round(time.monotonic() - state["started"], 1)
        state["stage_title"] = STAGES.get(state["stage"], "")
        state.pop("started", None)
        return state
