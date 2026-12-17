"""Джерело гравців для побудови пошукового індексу: читає колекцію `players` через mongos."""
from __future__ import annotations

from pymongo import MongoClient

from command_service.config import MongoSettings


class MongoPlayerSource:
    def __init__(self, db_factory) -> None:
        self._db_factory = db_factory
        self._db = None

    @classmethod
    def from_env(cls) -> "MongoPlayerSource":
        settings = MongoSettings.from_env()
        return cls(lambda: MongoClient(settings.uri, serverSelectionTimeoutMS=5000)[settings.db_name])

    def _players(self):
        if self._db is None:
            self._db = self._db_factory()
        return self._db["players"]

    def count(self) -> int:
        return self._players().estimated_document_count()

    def iter_players(self, batch_size: int = 2000):
        # Масив виступів в індекс не йде: це найважча частина документа.
        cursor = self._players().find({}, {"_id": 0, "appearances": 0}, batch_size=batch_size,
                                      allow_partial_results=True)
        yield from cursor
