"""Джерело даних для графа: читає players, clubs і competitions із MongoDB (через mongos)."""
from __future__ import annotations

from collections import Counter

from pymongo import MongoClient

from command_service.config import MongoSettings


class MongoGraphSource:
    def __init__(self, db_factory) -> None:
        self._db_factory = db_factory
        self._db = None

    @classmethod
    def from_env(cls) -> "MongoGraphSource":
        settings = MongoSettings.from_env()
        return cls(lambda: MongoClient(settings.uri, serverSelectionTimeoutMS=5000)[settings.db_name])

    def _col(self, name: str):
        if self._db is None:
            self._db = self._db_factory()
        return self._db[name]

    def count(self) -> int:
        return self._col("players").estimated_document_count()

    def iter_clubs(self):
        for d in self._col("clubs").find({}, {"_id": 0, "club_id": 1, "club_name": 1, "name": 1,
                                              "domestic_competition_id": 1}):
            if d.get("club_id") is not None:
                yield {"club_id": int(d["club_id"]), "name": d.get("club_name") or d.get("name"),
                       "competition_id": d.get("domestic_competition_id")}

    def iter_competitions(self):
        for d in self._col("competitions").find({}, {"_id": 0}):
            if d.get("competition_id"):
                yield {"competition_id": d["competition_id"], "name": d.get("competition_name") or d.get("name"),
                       "country": d.get("country_name")}

    def iter_players(self, batch_size: int = 1000):
        """Гравці з лічильниками матчів за клубами й турнірами. Масив виступів зводиться на сервері до двох
        списків ідентифікаторів, а не передається цілком."""
        pipeline = [{"$project": {
            "_id": 0, "player_id": 1, "name": 1, "position": 1, "sub_position": 1, "foot": 1,
            "avg_performance_score": 1, "market_value_eur": 1, "current_club_id": 1, "current_club_name": 1,
            "clubs": "$appearances.player_club_id", "comps": "$appearances.competition_id"}}]
        for d in self._col("players").aggregate(pipeline, batchSize=batch_size, allowDiskUse=True):
            d["club_matches"] = dict(Counter(c for c in d.pop("clubs", None) or [] if c is not None))
            d["comp_matches"] = dict(Counter(c for c in d.pop("comps", None) or [] if c))
            yield d
