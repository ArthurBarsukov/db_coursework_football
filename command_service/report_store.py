"""Сховище звітів скаутів `scouting_reports`: сюди пише генератор навантаження.

Колекція шардується за хешем `_id`, тож запис рівномірно розходиться по трьох шардах. `_id` це uuid, який
створює генератор: повторна вставка того самого пакета (повтор після збою) не створює дублікатів.
Звичайна колекція `players` не змінюється: навантаження не псує дані каталогу.
"""
from __future__ import annotations

import os

import threading

from pymongo import MongoClient
from pymongo.errors import (AutoReconnect, BulkWriteError, ConnectionFailure, ExecutionTimeout, OperationFailure,
                            PyMongoError, WriteConcernError)
from pymongo.write_concern import WriteConcern

from command_service.config import MongoSettings

COLLECTION = "scouting_reports"
DUPLICATE_KEY = 11000
# Коди помилок MongoDB, після яких повтор не допоможе: некоректні дані, відхилено правилами колекції. Усі інші коди
# (немає primary, шард недоступний, мережа, зупинка вузла тощо) вважаємо тимчасовими: краще зайвий повтор у межах
# вікна, ніж втрачений документ.
PERMANENT_CODES = frozenset({2, 14, 16, 17, 121, 10334, 13111})
# Скільки клієнт чекає на вибір сервера (має перевищувати тривалість виборів primary, ~10-12 с) і на відповідь.
SERVER_SELECTION_TIMEOUT_MS = 15000
# Одна спроба запису не тримає писаря довше за це: mongos чекає недоступний шард десятки секунд, а повтор безпечний.
SOCKET_TIMEOUT_MS = int(os.getenv("WRITE_SOCKET_TIMEOUT_MS", "10000"))


class WriteFailed(Exception):
    """Запис пакета не вдався повністю або частково.

    inserted / duplicates: скільки документів уже прийнято під час цієї спроби;
    retry_docs: документи, які варто повторити пізніше (тимчасова причина);
    lost_docs: скільки документів база відхилила остаточно (повтор не допоможе);
    cause: початкова помилка драйвера (для метрик).
    """

    def __init__(self, message: str, *, inserted: int = 0, duplicates: int = 0, retry_docs=None,
                 lost_docs: int = 0, cause: BaseException | None = None) -> None:
        super().__init__(message)
        self.inserted, self.duplicates = inserted, duplicates
        self.retry_docs, self.lost_docs, self.cause = retry_docs, lost_docs, cause


def is_retryable(exc: BaseException) -> bool:
    """Тимчасова помилка (повтор має сенс) чи ні."""
    if isinstance(exc, (AutoReconnect, ConnectionFailure, ExecutionTimeout, WriteConcernError)):
        return True      # AutoReconnect охоплює NotPrimaryError, таймаут вибору сервера й мережеві збої
    if isinstance(exc, OperationFailure):
        return exc.code not in PERMANENT_CODES
    return False


class ReportStore:
    def __init__(self, db_factory, logger=None) -> None:
        self._db_factory = db_factory
        self._logger = logger
        self._lock = threading.Lock()
        self._db = None
        self._collections: dict = {}
        self._ready = False

    @classmethod
    def from_env(cls, logger=None) -> "ReportStore":
        settings = MongoSettings.from_env()

        def factory():
            client = MongoClient(settings.uri, serverSelectionTimeoutMS=SERVER_SELECTION_TIMEOUT_MS,
                                 socketTimeoutMS=SOCKET_TIMEOUT_MS, maxPoolSize=64)
            return client[settings.db_name]
        return cls(factory, logger)

    # ---- підключення й підготовка колекції ---------------------------------------------------

    def _database(self):
        with self._lock:
            if self._db is None:
                self._db = self._db_factory()
            return self._db

    def _collection(self, concern: str):
        if concern not in self._collections:
            w = "majority" if concern == "majority" else 1
            self._collections[concern] = self._database()[COLLECTION].with_options(
                write_concern=WriteConcern(w=w, j=(concern == "majority")))
        return self._collections[concern]

    def ensure(self) -> str:
        """Створює колекцію й шардує її за hashed _id. Повертає опис результату для логу."""
        db = self._database()
        if COLLECTION not in db.list_collection_names():
            db.create_collection(COLLECTION)
        try:
            db.client.admin.command("shardCollection", f"{db.name}.{COLLECTION}",
                                    key={"_id": "hashed"}, numInitialChunks=6)
            note = "колекція розшардована за хешем _id"
        except OperationFailure as exc:
            text = str(exc).lower()
            if "already sharded" in text or "already" in text and "shard" in text:
                note = "колекція вже розшардована"
            else:
                note = "шардинг недоступний (не кластер): колекція без шардингу"
        except PyMongoError:
            raise                   # база недоступна: нехай побачить той, хто викликав
        except (AttributeError, TypeError, NotImplementedError):      # підставна база в тестах
            note = "колекція без шардингу"
        self._ready = True
        return note

    # ---- операції ------------------------------------------------------------------------------

    def insert_many(self, docs, concern: str = "majority"):
        """Вставляє пакет без порядку. Повертає (вставлено, дублікатів).

        Якщо частина документів не прийнята, піднімає ``WriteFailed`` з тим, що вже вставлено, і документами для
        повтору: так пакет, який потрапив на кілька шардів, не повторюється весь через один недоступний шард."""
        if not self._ready:
            self.ensure()
        docs = list(docs)
        try:
            result = self._collection(concern).insert_many(docs, ordered=False)
            return len(result.inserted_ids), 0
        except BulkWriteError as exc:
            errors = exc.details.get("writeErrors", [])
            inserted = exc.details.get("nInserted", 0)
            duplicates, retry, lost = 0, [], 0
            for error in errors:
                code, index = error.get("code"), error.get("index")
                if code == DUPLICATE_KEY:
                    duplicates += 1
                elif code in PERMANENT_CODES or index is None:
                    lost += 1
                else:
                    retry.append(docs[index])
            if not retry and not lost:
                return inserted, duplicates
            raise WriteFailed(f"{len(retry)} документів чекають повтору, {lost} відхилено", inserted=inserted,
                              duplicates=duplicates, retry_docs=retry, lost_docs=lost, cause=exc) from exc
        except PyMongoError as exc:
            if is_retryable(exc):         # результат невідомий: повторюємо весь пакет, дублікати безпечні (uuid)
                raise WriteFailed(type(exc).__name__, retry_docs=docs, cause=exc) from exc
            raise WriteFailed(type(exc).__name__, lost_docs=len(docs), cause=exc) from exc

    def count(self) -> int:
        if not self._ready:
            return 0
        return self._database()[COLLECTION].estimated_document_count()

    def clear(self) -> None:
        self._database()[COLLECTION].drop()
        self._collections.clear()
        self._ready = False
        self.ensure()

    def sample_players(self, size: int = 20000) -> list[dict]:
        """Випадкові гравці каталогу: з них генератор бере player_id та імена, а демон читання формує запити."""
        fields = {"_id": 0, "player_id": 1, "name": 1, "position": 1, "citizenship": 1}
        cursor = self._database()["players"].aggregate([{"$sample": {"size": size}}, {"$project": fields}])
        return [p for p in cursor if p.get("player_id") is not None]
