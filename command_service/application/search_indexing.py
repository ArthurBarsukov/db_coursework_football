"""Побудова пошукового індексу гравців у фоновому потоці з видимим прогресом."""
from __future__ import annotations

import threading
import time

from command_service.adapters.outbound.elastic_adapter import SearchUnavailable, to_document


class IndexBuilder:
    def __init__(self, search_index, source, log=None) -> None:
        self._index, self._source, self._log = search_index, source, log
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._state = {"state": "idle", "indexed": 0, "expected": 0, "failed": 0, "message": "",
                       "started": None, "elapsed_sec": 0.0}

    def _write(self, level: str, text: str) -> None:
        if self._log is not None:
            getattr(self._log, level)("Пошук · %s", text)

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self, recreate: bool = False) -> bool:
        with self._lock:
            if self.running:
                return False
            self._state.update(state="running", indexed=0, expected=0, failed=0, message="", started=time.monotonic())
            self._thread = threading.Thread(target=self.run, args=(recreate,), name="index-builder", daemon=True)
            self._thread.start()
            return True

    def wait(self, timeout: float = 30.0) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def run(self, recreate: bool = False) -> None:
        started = self._state["started"] or time.monotonic()
        self._state.update(state="running", started=started)
        try:
            expected = self._source.count()
            self._state["expected"] = expected
            created = self._index.ensure_index(recreate=recreate)
            self._write("info", f"Побудова індексу: {expected} гравців, {'індекс створено' if created else 'оновлення наявного індексу'}")
            documents = (d for d in (to_document(raw) for raw in self._source.iter_players()) if d is not None)
            ok, failed = self._index.bulk_index(documents, progress=lambda n: self._state.update(indexed=n))
            self._state.update(state="done", indexed=ok + failed, failed=failed)
            if failed or ok < expected:
                self._state["message"] = f"Проіндексовано {ok} із {expected}, помилок {failed}."
                self._write("warning", self._state["message"])
            else:
                self._state["message"] = f"Проіндексовано {ok} гравців."
                self._write("info", self._state["message"])
        except SearchUnavailable:
            self._state.update(state="failed", message="Elasticsearch недоступний.")
            self._write("error", "Побудову індексу перервано: Elasticsearch недоступний")
        except Exception as exc:       # noqa: BLE001  джерело (MongoDB) недоступне тощо
            self._state.update(state="failed", message=f"Помилка: {type(exc).__name__}")
            self._write("error", f"Побудову індексу перервано ({type(exc).__name__})")
        finally:
            self._state["elapsed_sec"] = round(time.monotonic() - started, 1)

    def status(self) -> dict:
        state = dict(self._state)
        if state["state"] == "running" and state["started"] is not None:
            state["elapsed_sec"] = round(time.monotonic() - state["started"], 1)
        state.pop("started", None)
        return state
