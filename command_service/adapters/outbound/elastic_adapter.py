"""Elasticsearch: швидкий нечіткий пошук гравців за іменем у каталозі.

Індекс `players` це копія полів каталогу (без масиву виступів). Пошук терпить помилки в написанні («Mesi» знаходить
Messi), не залежить від діакритики («Muller» знаходить Müller), знаходить фрагменти слів («oldo» знаходить Ronaldo)
і повертає підсвічені фрагменти імені. Дані картки (`_source`) віддаються просто з індексу, до MongoDB пошук не
звертається. Досьє гравця, як і раніше, читається з MongoDB.

Індекс це пошукова копія: після нових виступів у MongoDB загальні лічильники в індексі відстають до наступної
перебудови. Коли Elasticsearch недоступний або індексу немає, адаптер піднімає `SearchUnavailable`, а сайт
використовує звичайний пошук у MongoDB.
"""
from __future__ import annotations

import html
import os
import re
import unicodedata
from dataclasses import dataclass, field, fields
from datetime import date, datetime
from time import monotonic
from typing import Any, Iterable

from command_service.circuit_breaker import CircuitBreaker
from command_service.dto import PlayerDTO, PlayerFilterCriteria
from command_service.ports.output import SearchIndexPort

try:  # без пакета сайт стартує, але пошук працює лише через MongoDB
    import elasticsearch as _es
    from elasticsearch import helpers as _helpers
except ImportError:  # pragma: no cover
    _es = None
    _helpers = None

INDEX = "players"
BACKOFF_SEC = 10.0
REQUEST_TIMEOUT_SEC = 2.0
BULK_TIMEOUT_SEC = 120
MAX_RESULT_WINDOW = 100_100          # сайт дозволяє offset до 100 000
PLAYER_FIELDS = tuple(f.name for f in fields(PlayerDTO))
SORT_FIELDS = {"market_value_eur", "avg_performance_score", "total_goals", "total_matches"}

SETTINGS = {
    "number_of_shards": 1,
    "number_of_replicas": 0,         # один вузол: реплікам немає де жити
    "refresh_interval": "1s",
    "max_result_window": MAX_RESULT_WINDOW,
    "max_ngram_diff": 10,
    "analysis": {
        "tokenizer": {
            "name_ngram_tokenizer": {"type": "ngram", "min_gram": 3, "max_gram": 10,
                                     "token_chars": ["letter", "digit"]},
        },
        "analyzer": {
            # слова імені: нижній регістр і без діакритики
            "name_folded": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "asciifolding"]},
            # фрагменти слів по 3-10 літер: для пошуку за частиною імені
            "name_ngram": {"type": "custom", "tokenizer": "name_ngram_tokenizer",
                           "filter": ["lowercase", "asciifolding"]},
        },
    },
}
MAPPINGS = {
    "dynamic": False,                # решта полів лише зберігаються в _source
    "properties": {
        "player_id": {"type": "integer"},
        "name": {"type": "text", "analyzer": "name_folded",
                 "fields": {"sub": {"type": "text", "analyzer": "name_ngram", "search_analyzer": "name_folded"}}},
        "position": {"type": "keyword"},
        "sub_position": {"type": "keyword"},
        "foot": {"type": "keyword"},
        "citizenship": {"type": "keyword"},
        "current_club_id": {"type": "integer"},
        "market_value_eur": {"type": "double"},
        "avg_performance_score": {"type": "double"},
        "total_goals": {"type": "integer"},
        "total_matches": {"type": "integer"},
    },
}


class SearchUnavailable(RuntimeError):
    """Elasticsearch не відповідає або індекс ще не створено."""


@dataclass
class SearchOutcome:
    players: list[dict]
    total: int
    took_ms: int
    engine: str = "elasticsearch"


# ---------------------------------------------------------------- підсвічування

_SPECIAL_FOLD = {"ø": "o", "ł": "l", "đ": "d", "ß": "s", "æ": "a", "œ": "o", "þ": "t", "ð": "d"}


def _fold(text: str) -> str:
    """Нижній регістр без діакритики; довжина рядка не змінюється, тож індекси збігаються з оригіналом."""
    out = []
    for ch in text:
        low = ch.casefold()[:1] or ch
        low = _SPECIAL_FOLD.get(low, low)
        base = "".join(c for c in unicodedata.normalize("NFKD", low) if not unicodedata.combining(c))
        out.append(base[:1] or low)
    return "".join(out)


def _segments_from_es(fragment: str) -> list[list]:
    parts = re.split(r"(<mark>|</mark>)", fragment)
    segments, marked = [], False
    for part in parts:
        if part == "<mark>":
            marked = True
        elif part == "</mark>":
            marked = False
        elif part:
            segments.append([html.unescape(part), marked])
    return segments


def highlight_name(name: str, query: str, es_fragment: str | None = None) -> list[list]:
    """Повертає ім'я як список відрізків [текст, чи_підсвічений]. Жодного HTML: фронтенд вставляє лише текст."""
    folded = _fold(name)
    tokens = [t for t in set(re.findall(r"\w+", _fold(query))) if len(t) >= 2 or len(query.strip()) == 1]
    spans = []
    for token in tokens:
        start = folded.find(token)
        while start != -1:
            spans.append((start, start + len(token)))
            start = folded.find(token, start + len(token))
    if spans:
        spans.sort()
        merged = [list(spans[0])]
        for begin, end in spans[1:]:
            if begin <= merged[-1][1]:
                merged[-1][1] = max(merged[-1][1], end)
            else:
                merged.append([begin, end])
        segments, pos = [], 0
        for begin, end in merged:
            if begin > pos:
                segments.append([name[pos:begin], False])
            segments.append([name[begin:end], True])
            pos = end
        if pos < len(name):
            segments.append([name[pos:], False])
        return segments
    if es_fragment and "<mark>" in es_fragment:        # нечітке збіг (помилка в написанні) підсвітив сам Elasticsearch
        return _segments_from_es(es_fragment)
    return [[name, False]]


# ---------------------------------------------------------------- побудова запиту

def to_document(raw: dict) -> dict | None:
    """Поля каталогу з документа MongoDB для індексу. Без player_id або імені гравця в індекс не потрапляє."""
    if raw.get("player_id") is None or not raw.get("name"):
        return None
    doc = {}
    for key in PLAYER_FIELDS:
        value = raw.get(key)
        if isinstance(value, (datetime, date)):
            value = value.isoformat()
        doc[key] = value
    return doc


def build_query(criteria: PlayerFilterCriteria) -> dict:
    text = criteria.name.strip()
    should = [
        {"match": {"name": {"query": text, "operator": "and", "boost": 4}}},             # слова імені цілком
        {"match_phrase_prefix": {"name": {"query": text, "boost": 3}}},                  # початок слова
        {"match": {"name.sub": {"query": text, "operator": "and", "boost": 2}}},         # частина слова
        {"match": {"name": {"query": text, "operator": "and", "fuzziness": "AUTO", "prefix_length": 1}}},  # помилки
    ]
    filters: list[dict] = []
    must_not: list[dict] = []
    for key in ("position", "sub_position", "citizenship"):
        value = getattr(criteria, key)
        if value is not None:
            filters.append({"term": {key: value}})
    if criteria.foot is not None:
        if criteria.foot == "Missing":
            must_not.append({"exists": {"field": "foot"}})
        else:
            filters.append({"term": {"foot": criteria.foot}})
    if criteria.current_club_id is not None:
        filters.append({"term": {"current_club_id": int(criteria.current_club_id)}})
    if criteria.min_market_value_eur is not None or criteria.max_market_value_eur is not None:
        bounds = {}
        if criteria.min_market_value_eur is not None:
            bounds["gte"] = float(criteria.min_market_value_eur)
        if criteria.max_market_value_eur is not None:
            bounds["lte"] = float(criteria.max_market_value_eur)
        filters.append({"range": {"market_value_eur": bounds}})        # range не бере гравців без значення
    if criteria.min_avg_score is not None:
        filters.append({"range": {"avg_performance_score": {"gte": float(criteria.min_avg_score)}}})
    return {"bool": {"must": [{"bool": {"should": should, "minimum_should_match": 1}}],
                     "filter": filters, "must_not": must_not}}


def build_sort(criteria: PlayerFilterCriteria) -> list:
    """Сортування за замовчуванням (вартість): спершу релевантність, потім вартість. Інше поле: лише воно."""
    order = "asc" if criteria.sort_order == 1 else "desc"
    tail = [{"player_id": {"order": "asc"}}]
    if criteria.sort_by in (None, "market_value_eur"):
        return [{"_score": {"order": "desc"}}, {"market_value_eur": {"order": order, "missing": "_last"}}] + tail
    field_name = criteria.sort_by if criteria.sort_by in SORT_FIELDS else "market_value_eur"
    return [{field_name: {"order": order, "missing": "_last"}}] + tail


# ---------------------------------------------------------------- адаптер

class ElasticsearchAdapter(SearchIndexPort):
    def __init__(self, client=None, index: str = INDEX, *, clock=monotonic, backoff: float = BACKOFF_SEC,
                 breaker: CircuitBreaker | None = None) -> None:
        if client is None:
            if _es is None:
                raise RuntimeError("Пакет elasticsearch не встановлено")
            client = _es.Elasticsearch("http://localhost:9200", request_timeout=REQUEST_TIMEOUT_SEC, max_retries=0)
        self._client = client
        self.index = index
        self._clock = clock
        self.breaker = breaker or CircuitBreaker("elasticsearch", reset_timeout=backoff, clock=clock)

    @classmethod
    def from_env(cls) -> "ElasticsearchAdapter | None":
        """None, якщо ELASTICSEARCH_URL не задано або немає пакета: тоді пошук іде лише через MongoDB."""
        url = os.getenv("ELASTICSEARCH_URL", "").strip()
        if not url or _es is None:
            return None
        return cls(_es.Elasticsearch(url, request_timeout=REQUEST_TIMEOUT_SEC, max_retries=0))

    # ---- зв'язок

    def _guard(self) -> None:
        if not self.breaker.allow():
            raise SearchUnavailable("Elasticsearch недоступний (circuit breaker відкрито)")

    def _call(self, func):
        self._guard()
        try:
            result = func()
        except SearchUnavailable:
            raise
        except Exception as exc:       # noqa: BLE001
            name = type(exc).__name__
            if _es is not None and isinstance(exc, _es.NotFoundError):
                self.breaker.record_success()          # сервер відповів: це відсутній індекс, а не збій
                raise SearchUnavailable("Індекс players ще не створено") from exc
            if _es is not None and isinstance(exc, (_es.ConnectionError, _es.ConnectionTimeout, _es.TransportError)) \
                    or name in ("ConnectionError", "ConnectionTimeout", "TimeoutError", "OSError"):
                self.breaker.record_failure(exc)
                raise SearchUnavailable("Elasticsearch недоступний") from exc
            self.breaker.record_success()              # відповідь була, помилка в самому запиті
            raise
        self.breaker.record_success()
        return result

    # ---- пошук

    @staticmethod
    def supports(criteria: PlayerFilterCriteria) -> bool:
        """ES обслуговує пошук за іменем із фільтрами каталогу. Фільтри по окремих матчах лишаються за MongoDB."""
        return bool(criteria.name and criteria.name.strip()) and criteria.competition_id is None \
            and criteria.min_match_minutes is None and criteria.min_match_goals is None \
            and criteria.min_match_score is None

    def search(self, criteria: PlayerFilterCriteria) -> SearchOutcome:
        response = self._call(lambda: self._client.search(
            index=self.index, query=build_query(criteria), sort=build_sort(criteria),
            from_=max(0, int(criteria.offset)), size=max(1, int(criteria.limit)), track_total_hits=True,
            highlight={"fields": {"name": {"number_of_fragments": 0}}, "pre_tags": ["<mark>"],
                       "post_tags": ["</mark>"], "encoder": "html"}))
        body = response.body if hasattr(response, "body") else response
        hits = body["hits"]["hits"]
        total = body["hits"]["total"]
        total = total["value"] if isinstance(total, dict) else int(total)
        players = []
        for hit in hits:
            source = {key: hit["_source"].get(key) for key in PLAYER_FIELDS}
            fragment = (hit.get("highlight") or {}).get("name", [None])[0]
            source["highlight"] = {"name": highlight_name(source["name"] or "", criteria.name, fragment)}
            players.append(source)
        return SearchOutcome(players=players, total=total, took_ms=int(body.get("took", 0)))

    def search_by_text(self, query: str, limit: int = 10) -> list[PlayerDTO]:
        outcome = self.search(PlayerFilterCriteria(name=query, limit=limit))
        return [PlayerDTO(**{k: p[k] for k in PLAYER_FIELDS}) for p in outcome.players]

    # ---- індекс

    def ensure_index(self, recreate: bool = False) -> bool:
        """Створює індекс, якщо його немає. Повертає True, якщо створено щойно."""
        def run():
            exists = self._client.indices.exists(index=self.index)
            exists = exists if isinstance(exists, bool) else bool(getattr(exists, "body", exists))
            if exists and recreate:
                self._client.indices.delete(index=self.index)
                exists = False
            if not exists:
                self._client.indices.create(index=self.index, settings=SETTINGS, mappings=MAPPINGS)
                return True
            return False
        return self._call(run)

    def bulk_index(self, documents: Iterable[dict], *, chunk_size: int = 2000, progress=None) -> tuple[int, int]:
        """Вставляє документи пакетами (повторний запуск перезаписує за player_id). Повертає (успішно, з помилками)."""
        client = self._client.options(request_timeout=BULK_TIMEOUT_SEC) if hasattr(self._client, "options") else self._client
        ok = failed = 0
        self._call(lambda: client.indices.put_settings(index=self.index, settings={"refresh_interval": "-1"}))
        try:
            batch: list[dict] = []

            def flush():
                nonlocal ok, failed
                if not batch:
                    return
                actions = [{"_index": self.index, "_id": d["player_id"], "_source": d} for d in batch]
                good, bad = self._call(lambda: _helpers.bulk(client, actions, raise_on_error=False, stats_only=True))
                ok += good
                failed += bad
                batch.clear()
                if progress:
                    progress(ok + failed)

            for doc in documents:
                batch.append(doc)
                if len(batch) >= chunk_size:
                    flush()
            flush()
        finally:
            self._call(lambda: client.indices.put_settings(index=self.index, settings={"refresh_interval": "1s"}))
            self._call(lambda: client.indices.refresh(index=self.index))
        return ok, failed

    def status(self) -> dict:
        """Стан для вкладки «Кластер»: чи відповідає ES, чи є індекс і скільки в ньому документів."""
        try:
            def run():
                exists = self._client.indices.exists(index=self.index)
                exists = exists if isinstance(exists, bool) else bool(getattr(exists, "body", exists))
                docs = 0
                if exists:
                    counted = self._client.count(index=self.index)
                    docs = (counted.body if hasattr(counted, "body") else counted)["count"]
                health = self._client.cluster.health()
                health = health.body if hasattr(health, "body") else health
                return {"up": True, "index_exists": exists, "docs": docs, "health": health.get("status")}
            return self._call(run)
        except SearchUnavailable as exc:
            if "ще не створено" in str(exc):
                return {"up": True, "index_exists": False, "docs": 0, "health": None}
            return {"up": False, "index_exists": False, "docs": 0, "health": None}
