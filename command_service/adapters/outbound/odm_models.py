"""Етап 17. ODM-моделі (ORM для MongoDB) на основі MongoEngine.

Кожна колекція описана як клас Python: поля, їхні типи та прості правила перевірки.
Моделі описують ті самі документи, які створює ETL (scripts/etl_load_mongo.py),
тому дані в базі не змінюються і перезавантажувати їх не потрібно.

- strict=False: якщо в документі є поле, якого немає в моделі, MongoEngine його пропускає,
  а не падає з помилкою;
- auto_create_index=False: індексами керує scripts/setup_indexes.py, ODM їх не створює.
"""
from __future__ import annotations

from mongoengine import (
    BooleanField,
    DateTimeField,
    DictField,
    Document,
    EmbeddedDocument,
    EmbeddedDocumentListField,
    FloatField,
    IntField,
    StringField,
)

COMMON_META = {"strict": False, "auto_create_index": False}


class Appearance(EmbeddedDocument):
    """Виступ гравця в матчі. Вбудований документ у масиві players.appearances."""

    meta = {"strict": False}

    appearance_id = StringField(required=True)
    game_id = IntField()
    player_club_id = IntField()
    competition_id = StringField()
    date = DateTimeField(required=True)
    goals = IntField(default=0, min_value=0)
    assists = IntField(default=0, min_value=0)
    minutes_played = IntField(default=0, min_value=0, max_value=150)
    yellow_cards = IntField(default=0, min_value=0, max_value=2)
    red_cards = IntField(default=0, min_value=0, max_value=1)
    performance_score = FloatField()


class Player(Document):
    """Профіль футболіста разом із кар'єрними агрегатами та вбудованими виступами."""

    meta = {"collection": "players", **COMMON_META}

    player_id = IntField(required=True)
    name = StringField()
    first_name = StringField()
    last_name = StringField()
    last_season = IntField()
    current_club_id = IntField()
    current_club_name = StringField()
    current_club_domestic_competition_id = StringField()
    country_of_birth = StringField()
    city_of_birth = StringField()
    citizenship = StringField()
    date_of_birth = DateTimeField()
    position = StringField()
    sub_position = StringField()
    foot = StringField()
    height_in_cm = IntField()
    market_value_eur = FloatField()
    highest_market_value_eur = FloatField()
    total_matches = IntField(default=0)
    total_goals = IntField(default=0)
    total_assists = IntField(default=0)
    total_yellow_cards = IntField(default=0)
    total_red_cards = IntField(default=0)
    avg_performance_score = FloatField()
    appearances = EmbeddedDocumentListField(Appearance)


class Club(Document):
    """Клуб з довідника clubs."""

    meta = {"collection": "clubs", **COMMON_META}

    club_id = IntField(required=True)
    club_code = StringField()
    club_name = StringField()
    domestic_competition_id = StringField()
    squad_size = IntField()
    average_age = FloatField()
    foreigners_number = IntField()
    foreigners_percentage = FloatField()
    national_team_players = IntField()
    stadium_name = StringField()
    stadium_seats = IntField()
    coach_name = StringField()
    last_season = IntField()
    players_count = IntField(default=0)
    matches_count = IntField(default=0)


class Competition(Document):
    """Турнір з довідника competitions."""

    meta = {"collection": "competitions", **COMMON_META}

    competition_id = StringField(required=True)
    competition_code = StringField()
    competition_name = StringField()
    type = StringField()
    sub_type = StringField()
    country_id = IntField()
    country_name = StringField()
    domestic_league_code = StringField()
    confederation = StringField()
    domestic_players_count = IntField(default=0)
    matches_count = IntField(default=0)


class SearchQuery(Document):
    """Запис телеметрії запиту (колекція search_queries)."""

    meta = {"collection": "search_queries", **COMMON_META}

    query_type = StringField(required=True)
    raw_query = StringField()
    parameters = DictField()
    execution_time_ms = FloatField(required=True, min_value=0)
    results_count = IntField(required=True, min_value=0)
    cache_hit = BooleanField(default=False)
    timestamp = DateTimeField(required=True)
