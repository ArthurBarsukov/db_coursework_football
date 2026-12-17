"""Статистика пошуку в каталозі: лічильники й список останніх запитів зі статусом результату.

Статуси: found (знайдено), empty (нічого не знайдено, це нормальна відповідь, не помилка), invalid (некоректні
параметри, 400), error (збій бази, 5xx). Живе в пам'яті процесу; запити тесту навантаження сюди не потрапляють.
"""
from __future__ import annotations

import threading
from collections import deque
from datetime import datetime, timezone

FOUND, EMPTY, INVALID, ERROR = "found", "empty", "invalid", "error"
LABELS = {FOUND: "Знайдено", EMPTY: "Порожньо", INVALID: "Некоректний запит", ERROR: "Помилка"}
PAGING = {"offset", "limit", "sort_order"}


def describe(args) -> str:
    """Короткий опис запиту: лише заповнені параметри пошуку, без пагінації."""
    parts = [f"{k}={v}" for k, v in args.items() if v not in ("", None) and k not in PAGING]
    return ", ".join(parts) or "усі гравці"


def classify(http_status: int, total) -> str:
    if http_status == 400:
        return INVALID
    if http_status >= 400:
        return ERROR
    return FOUND if total else EMPTY


class SearchStats:
    def __init__(self, capacity: int = 100) -> None:
        self._lock = threading.Lock()
        self._recent: deque = deque(maxlen=capacity)
        self._seq = 0
        self.counts = {FOUND: 0, EMPTY: 0, INVALID: 0, ERROR: 0}
        self._ms_sum = 0.0

    def record(self, query: str, status: str, total, ms: float, engine: str = "") -> None:
        with self._lock:
            self._seq += 1
            self.counts[status] += 1
            self._ms_sum += ms
            self._recent.appendleft({"id": self._seq, "time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                     "query": query, "status": status, "label": LABELS[status], "total": total,
                                     "ms": round(ms), "engine": engine})

    def snapshot(self, limit: int = 20) -> dict:
        with self._lock:
            total = sum(self.counts.values())
            return {"total": total, **self.counts, "avg_ms": round(self._ms_sum / total) if total else None,
                    "recent": list(self._recent)[:limit]}

    def reset(self) -> None:
        with self._lock:
            self._recent.clear()
            self.counts = {k: 0 for k in self.counts}
            self._ms_sum, self._seq = 0.0, 0
