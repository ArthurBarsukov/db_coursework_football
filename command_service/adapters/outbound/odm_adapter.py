"""Етап 17. Адаптер репозиторіїв на ODM (MongoEngine).

Реалізує ті самі порти, що й MongoAdapter (command_service/ports/output.py), тому сервіси,
контролери і вебзастосунок працюють з ним без змін. Різниця тільки всередині адаптера:
замість словників-запитів pymongo тут класи моделей (odm_models.py) і методи QuerySet
(filter, order_by, only, exclude, aggregate).

Гарантії узгодженості такі самі, як у MongoAdapter:
- звичайне читання — secondaryPreferred;
- узгоджене читання і запис виступу — primary, readConcern majority, w=majority, j=true;
- телеметрія — w=1.
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict
from datetime import timedelta
from typing import Any

from mongoengine import ValidationError, connect, disconnect
from pymongo import ReadPreference
from pymongo.read_concern import ReadConcern

from command_service.adapters.outbound.mongo_adapter import (
    ALLOWED_SORT_FIELDS,
    MongoAdapter,
    _to_naive_utc,
)
from command_service.adapters.outbound.odm_models import (
    Appearance,
    Club,
    Competition,
    Player,
    SearchQuery,
)
from command_service.config import MongoSettings
from command_service.dto import (
    AppearanceDTO,
    ClubDTO,
    CompetitionDTO,
    CompetitionStatsDTO,
    DefenderCardsStatsDTO,
    PlayerDTO,
    PlayerFilterCriteria,
    PlayerWithAppearancesDTO,
    SaveResult,
    SearchQueryDTO,
    TelemetrySummaryDTO,
    utc_now_naive,
)
from command_service.ports.output import (
    AnalyticsRepositoryPort,
    AppearanceRepositoryPort,
    PlayerProfileRepositoryPort,
    ReferenceRepositoryPort,
    TelemetryRepositoryPort,
)

CRITICAL_WRITE = {"w": "majority", "j": True}
TELEMETRY_WRITE = {"w": 1}


def connect_odm(settings: MongoSettings | None = None, **client_kwargs: Any) -> None:
    """Підключає MongoEngine до тієї самої бази, що й pymongo (MONGO_URI, MONGO_DB_NAME)."""
    cfg = settings or MongoSettings.from_env()
    connect(
        db=cfg.db_name,
        host=cfg.uri,
        alias="default",
        serverSelectionTimeoutMS=cfg.server_selection_timeout_ms,
        uuidRepresentation="standard",
        **client_kwargs,
    )


def disconnect_odm() -> None:
    disconnect(alias="default")


def _as_dict(document) -> dict[str, Any]:
    """Документ MongoEngine -> звичайний словник без _id (для мапінгу в DTO)."""
    data = document.to_mongo().to_dict()
    data.pop("_id", None)
    return data


class OdmAdapter(
    PlayerProfileRepositoryPort,
    AppearanceRepositoryPort,
    ReferenceRepositoryPort,
    AnalyticsRepositoryPort,
    TelemetryRepositoryPort,
):
    """Репозиторій на ODM. Мапери в DTO спільні з MongoAdapter, щоб результат був ідентичним."""

    # ------------------------------------------------------------------
    # Набори запитів з потрібними налаштуваннями читання
    # ------------------------------------------------------------------

    @staticmethod
    def _players(consistent_read: bool = False):
        if consistent_read:
            return Player.objects.read_preference(ReadPreference.PRIMARY).read_concern(
                ReadConcern("majority").document
            )
        return Player.objects.read_preference(ReadPreference.SECONDARY_PREFERRED)

    @staticmethod
    def _read(model):
        return model.objects.read_preference(ReadPreference.SECONDARY_PREFERRED)

    # ------------------------------------------------------------------
    # Читання профілів та виступів
    # ------------------------------------------------------------------

    def get_player_by_id(
        self, player_id: int, *, consistent_read: bool = False
    ) -> PlayerDTO | None:
        player = (
            self._players(consistent_read)
            .filter(player_id=int(player_id))
            .exclude("appearances")
            .first()
        )
        return MongoAdapter._to_player_dto(_as_dict(player)) if player else None

    def get_player_with_appearances(
        self,
        player_id: int,
        limit: int = 20,
        *,
        consistent_read: bool = False,
        offset: int = 0,
    ) -> PlayerWithAppearancesDTO | None:
        safe_limit = min(max(1, int(limit)), 500)
        player = (
            self._players(consistent_read)
            .filter(player_id=int(player_id))
            .fields(id=0, slice__appearances=[max(0, int(offset)), safe_limit])
            .first()
        )
        if player is None:
            return None
        return MongoAdapter._to_player_with_appearances_dto(_as_dict(player))

    def get_appearances_by_player(
        self,
        player_id: int,
        limit: int = 50,
        *,
        consistent_read: bool = False,
    ) -> list[AppearanceDTO]:
        safe_limit = min(max(1, int(limit)), 500)
        player = (
            self._players(consistent_read)
            .filter(player_id=int(player_id))
            .only("player_id", "appearances")
            .fields(id=0, slice__appearances=safe_limit)
            .first()
        )
        if player is None:
            return []
        return [
            MongoAdapter._to_appearance_dto(app.to_mongo().to_dict(), player_id=int(player_id))
            for app in player.appearances
        ]

    # ------------------------------------------------------------------
    # Багатокритеріальна фільтрація (Категорія 2)
    # ------------------------------------------------------------------

    @staticmethod
    def _player_conditions(criteria: PlayerFilterCriteria) -> dict[str, Any]:
        conditions: dict[str, Any] = {}

        if criteria.name:
            conditions["name__icontains"] = criteria.name.strip()  # MongoEngine сам екранує regex
        if criteria.position is not None:
            conditions["position"] = criteria.position
        if criteria.sub_position is not None:
            conditions["sub_position"] = criteria.sub_position
        if criteria.foot is not None:
            conditions["foot"] = None if criteria.foot == "Missing" else criteria.foot
        if criteria.citizenship is not None:
            conditions["citizenship"] = criteria.citizenship
        if criteria.current_club_id is not None:
            conditions["current_club_id"] = int(criteria.current_club_id)

        if criteria.min_market_value_eur is not None or criteria.max_market_value_eur is not None:
            conditions["market_value_eur__ne"] = None
            if criteria.min_market_value_eur is not None:
                conditions["market_value_eur__gte"] = float(criteria.min_market_value_eur)
            if criteria.max_market_value_eur is not None:
                conditions["market_value_eur__lte"] = float(criteria.max_market_value_eur)

        if criteria.min_avg_score is not None:
            conditions["avg_performance_score__ne"] = None
            conditions["avg_performance_score__gte"] = float(criteria.min_avg_score)

        # Один виступ має задовольняти всі умови одночасно: оператор match = $elemMatch
        elem_match: dict[str, Any] = {}
        if criteria.competition_id is not None:
            elem_match["competition_id"] = criteria.competition_id
        if criteria.min_match_minutes is not None:
            elem_match["minutes_played__gte"] = int(criteria.min_match_minutes)
        if criteria.min_match_goals is not None:
            elem_match["goals__gte"] = int(criteria.min_match_goals)
        if criteria.min_match_score is not None:
            elem_match["performance_score__ne"] = None
            elem_match["performance_score__gte"] = float(criteria.min_match_score)
        if elem_match:
            conditions["appearances__match"] = elem_match
        return conditions

    def list_citizenships(self) -> list[str]:
        return sorted(value for value in self._read(Player).distinct("citizenship")
                      if isinstance(value, str) and value.strip())

    def count_players(self, criteria: PlayerFilterCriteria) -> int:
        return self._read(Player).filter(**self._player_conditions(criteria)).count()

    def filter_players(self, criteria: PlayerFilterCriteria) -> list[PlayerDTO]:
        conditions = self._player_conditions(criteria)
        sort_field = criteria.sort_by if criteria.sort_by in ALLOWED_SORT_FIELDS else "market_value_eur"
        sort_prefix = "+" if criteria.sort_order == 1 else "-"
        safe_limit = min(max(1, int(criteria.limit)), 200)

        players = (
            self._read(Player)
            .filter(**conditions)
            .exclude("appearances")
            .order_by(f"{sort_prefix}{sort_field}", "+player_id")
            .skip(max(0, int(criteria.offset)))
            .limit(safe_limit)
        )
        return [MongoAdapter._to_player_dto(_as_dict(p)) for p in players]

    # ------------------------------------------------------------------
    # Довідники клубів і турнірів
    # ------------------------------------------------------------------

    def get_club_by_id(self, club_id: int) -> ClubDTO | None:
        club = self._read(Club).filter(club_id=int(club_id)).first()
        return MongoAdapter._map_to_dto(ClubDTO, _as_dict(club)) if club else None

    def get_players_by_club(self, club_id: int, limit: int = 50) -> list[PlayerDTO]:
        safe_limit = min(max(1, int(limit)), 200)
        players = (
            self._read(Player)
            .filter(current_club_id=int(club_id))
            .exclude("appearances")
            .order_by("-market_value_eur")
            .limit(safe_limit)
        )
        return [MongoAdapter._to_player_dto(_as_dict(p)) for p in players]

    def get_competitions_by_ids(
        self, competition_ids: Sequence[str]
    ) -> dict[str, CompetitionDTO]:
        unique_ids = list({cid for cid in competition_ids if cid})
        if not unique_ids:
            return {}
        result: dict[str, CompetitionDTO] = {}
        for competition in self._read(Competition).filter(competition_id__in=unique_ids):
            dto = MongoAdapter._map_to_dto(CompetitionDTO, _as_dict(competition))
            result[dto.competition_id] = dto
        return result

    # ------------------------------------------------------------------
    # Атомарний запис виступу
    # ------------------------------------------------------------------

    def save_appearance(self, appearance: AppearanceDTO) -> SaveResult:
        if appearance.player_id is None:
            return SaveResult.PLAYER_NOT_FOUND

        player_id = int(appearance.player_id)

        # ODM перевіряє дані ще до запису: тип полів, обов'язкові поля, межі значень
        embedded = Appearance(
            appearance_id=appearance.appearance_id,
            game_id=appearance.game_id,
            player_club_id=appearance.player_club_id,
            competition_id=appearance.competition_id,
            date=_to_naive_utc(appearance.date),
            goals=int(appearance.goals),
            assists=int(appearance.assists),
            minutes_played=int(appearance.minutes_played),
            yellow_cards=int(appearance.yellow_cards),
            red_cards=int(appearance.red_cards),
            performance_score=appearance.performance_score,
        )
        embedded.validate()  # ValidationError, якщо дані некоректні
        embedded_doc = embedded.to_mongo().to_dict()

        # Вставка, перерахунок підсумків і середньої оцінки — однією атомарною операцією.
        # Для такого оновлення в ODM немає готового методу, тому передаємо pipeline через __raw__.
        update_pipeline = [
            {
                "$set": {
                    "appearances": {
                        "$sortArray": {
                            "input": {
                                "$concatArrays": [
                                    {"$ifNull": ["$appearances", []]},
                                    [{"$literal": embedded_doc}],
                                ]
                            },
                            "sortBy": {"date": -1},
                        }
                    },
                    "total_matches": {"$add": [{"$ifNull": ["$total_matches", 0]}, 1]},
                    "total_goals": {"$add": [{"$ifNull": ["$total_goals", 0]}, embedded.goals]},
                    "total_assists": {"$add": [{"$ifNull": ["$total_assists", 0]}, embedded.assists]},
                    "total_yellow_cards": {
                        "$add": [{"$ifNull": ["$total_yellow_cards", 0]}, embedded.yellow_cards]
                    },
                    "total_red_cards": {"$add": [{"$ifNull": ["$total_red_cards", 0]}, embedded.red_cards]},
                }
            },
            {"$set": {"avg_performance_score": {"$round": [{"$avg": "$appearances.performance_score"}, 2]}}},
        ]

        updated = self._players(consistent_read=True).filter(
            player_id=player_id,
            appearances__appearance_id__ne=appearance.appearance_id,
        ).update_one(__raw__=update_pipeline, write_concern=CRITICAL_WRITE)

        if updated == 1:
            return SaveResult.SAVED
        exists = self._players(consistent_read=True).filter(player_id=player_id).limit(1).count(with_limit_and_skip=True)
        return SaveResult.DUPLICATE if exists else SaveResult.PLAYER_NOT_FOUND

    # ------------------------------------------------------------------
    # Аналітика (Категорія 6)
    # ------------------------------------------------------------------

    def get_defender_cards_stats(self) -> list[DefenderCardsStatsDTO]:
        # Умову $match формує сам QuerySet (filter), далі — стадії агрегації
        pipeline = [
            {
                "$group": {
                    "_id": {"$ifNull": ["$sub_position", "Unknown"]},
                    "players_count": {"$sum": 1},
                    "total_matches": {"$sum": "$total_matches"},
                    "total_yellow_cards": {"$sum": "$total_yellow_cards"},
                    "total_red_cards": {"$sum": "$total_red_cards"},
                }
            },
            {
                "$addFields": {
                    "total_cards": {"$add": ["$total_yellow_cards", "$total_red_cards"]},
                    "yellow_cards_per_match": {"$round": [{"$divide": ["$total_yellow_cards", "$total_matches"]}, 4]},
                    "red_cards_per_match": {"$round": [{"$divide": ["$total_red_cards", "$total_matches"]}, 4]},
                    "cards_per_match": {
                        "$round": [
                            {"$divide": [{"$add": ["$total_yellow_cards", "$total_red_cards"]}, "$total_matches"]},
                            4,
                        ]
                    },
                }
            },
            {"$sort": {"cards_per_match": -1}},
        ]
        rows = self._read(Player).filter(position="Defender", total_matches__gt=0).aggregate(pipeline)
        return [
            DefenderCardsStatsDTO(
                sub_position=row["_id"],
                players_count=int(row["players_count"]),
                total_matches=int(row["total_matches"]),
                total_yellow_cards=int(row["total_yellow_cards"]),
                total_red_cards=int(row["total_red_cards"]),
                total_cards=int(row["total_cards"]),
                yellow_cards_per_match=float(row["yellow_cards_per_match"]),
                red_cards_per_match=float(row["red_cards_per_match"]),
                cards_per_match=float(row["cards_per_match"]),
            )
            for row in rows
        ]

    def get_top_competitions_by_goals_per_match(
        self, limit: int = 10, min_matches: int = 100
    ) -> list[CompetitionStatsDTO]:
        safe_limit = min(max(1, int(limit)), 100)
        safe_min_matches = max(1, int(min_matches))
        pipeline = [
            {"$unwind": "$appearances"},
            {"$match": {"appearances.competition_id": {"$ne": None}}},
            {
                "$group": {
                    "_id": "$appearances.competition_id",
                    "appearances_count": {"$sum": 1},
                    "total_goals": {"$sum": "$appearances.goals"},
                    "total_assists": {"$sum": "$appearances.assists"},
                    "total_minutes": {"$sum": "$appearances.minutes_played"},
                    "avg_performance_score": {"$avg": "$appearances.performance_score"},
                }
            },
            {
                "$lookup": {
                    "from": Competition._get_collection_name(),
                    "localField": "_id",
                    "foreignField": "competition_id",
                    "as": "comp",
                }
            },
            {"$unwind": "$comp"},
            {"$match": {"comp.matches_count": {"$gte": safe_min_matches}}},
            {
                "$addFields": {
                    "goals_per_match": {"$round": [{"$divide": ["$total_goals", "$comp.matches_count"]}, 3]},
                    "avg_performance_score": {"$round": ["$avg_performance_score", 2]},
                }
            },
            {"$sort": {"goals_per_match": -1}},
            {"$limit": safe_limit},
        ]
        rows = self._read(Player).aggregate(pipeline)
        return [
            CompetitionStatsDTO(
                competition_id=row["_id"],
                competition_name=row["comp"].get("competition_name"),
                country_name=row["comp"].get("country_name"),
                appearances_count=int(row["appearances_count"]),
                matches_count=int(row["comp"]["matches_count"]),
                total_goals=int(row["total_goals"]),
                total_assists=int(row["total_assists"]),
                total_minutes=int(row["total_minutes"]),
                goals_per_match=float(row["goals_per_match"]) if row.get("goals_per_match") is not None else None,
                avg_performance_score=(
                    float(row["avg_performance_score"]) if row.get("avg_performance_score") is not None else None
                ),
            )
            for row in rows
        ]

    # ------------------------------------------------------------------
    # Телеметрія запитів (Категорія 7)
    # ------------------------------------------------------------------

    def log_query_metrics(self, metrics: SearchQueryDTO) -> None:
        data = asdict(metrics)
        data["timestamp"] = _to_naive_utc(metrics.timestamp)
        SearchQuery(**data).save(write_concern=TELEMETRY_WRITE)  # save() спершу викликає validate()

    def get_recent_queries(self, limit: int = 20) -> list[SearchQueryDTO]:
        safe_limit = min(max(1, int(limit)), 200)
        queries = SearchQuery.objects.read_preference(ReadPreference.PRIMARY).order_by("-timestamp").limit(safe_limit)
        return [MongoAdapter._map_to_dto(SearchQueryDTO, _as_dict(q)) for q in queries]

    def get_telemetry_summary(
        self, window_minutes: int | None = None
    ) -> TelemetrySummaryDTO:
        queries = SearchQuery.objects.read_preference(ReadPreference.PRIMARY)
        if window_minutes is not None:
            queries = queries.filter(timestamp__gte=utc_now_naive() - timedelta(minutes=int(window_minutes)))

        facet = {
            "$facet": {
                "overall": [
                    {
                        "$group": {
                            "_id": None,
                            "total": {"$sum": 1},
                            "avg_ms": {"$avg": "$execution_time_ms"},
                            "max_ms": {"$max": "$execution_time_ms"},
                            "hits": {"$sum": {"$cond": ["$cache_hit", 1, 0]}},
                        }
                    }
                ],
                "by_type": [
                    {
                        "$group": {
                            "_id": "$query_type",
                            "count": {"$sum": 1},
                            "avg_ms": {"$avg": "$execution_time_ms"},
                            "max_ms": {"$max": "$execution_time_ms"},
                            "cache_hits": {"$sum": {"$cond": ["$cache_hit", 1, 0]}},
                        }
                    },
                    {"$sort": {"count": -1}},
                ],
            }
        }
        facet_res = list(queries.aggregate([facet]))[0]
        overall_list = facet_res.get("overall") or []
        if not overall_list:
            return TelemetrySummaryDTO()

        overall = overall_list[0]
        total = int(overall["total"])
        hits = int(overall["hits"])
        return TelemetrySummaryDTO(
            total_queries=total,
            avg_execution_time_ms=round(float(overall["avg_ms"] or 0.0), 2),
            max_execution_time_ms=round(float(overall["max_ms"] or 0.0), 2),
            cache_hits=hits,
            cache_hit_rate_pct=round(hits / total * 100.0, 2) if total > 0 else 0.0,
            by_query_type=[
                {
                    "query_type": item["_id"],
                    "count": int(item["count"]),
                    "avg_execution_time_ms": round(float(item["avg_ms"] or 0.0), 2),
                    "max_execution_time_ms": round(float(item["max_ms"] or 0.0), 2),
                    "cache_hits": int(item["cache_hits"]),
                }
                for item in (facet_res.get("by_type") or [])
            ],
        )


__all__ = ["OdmAdapter", "ValidationError", "connect_odm", "disconnect_odm"]
