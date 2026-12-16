"""Етап 17. Перевірка ODM-адаптера (MongoEngine) на in-memory MongoDB (mongomock).

1. Усі HTTP-тести з test_web.py проганяються ще раз, але вже через OdmAdapter.
2. Обидва адаптери (pymongo і ODM) на тих самих даних мають повертати однакові DTO.
3. ODM-валідація не пускає в базу некоректні дані.
"""
import unittest
from datetime import datetime

import mongomock
from mongoengine import ValidationError, connect, disconnect
from mongoengine.connection import get_db

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.adapters.outbound.odm_adapter import OdmAdapter
from command_service.dto import AppearanceDTO, PlayerFilterCriteria, SearchQueryDTO
from tests import test_web  # модуль, а не клас: інакше unittest запустить WebFlowTests ще раз


def connect_mock_odm():
    disconnect()
    connect("football_scouting", host="mongodb://localhost", mongo_client_class=mongomock.MongoClient)
    return get_db()


class OdmWebFlowTests(test_web.WebFlowTests):
    """Ті самі сценарії, що й для pymongo, але репозиторій — OdmAdapter."""

    def make_db(self):
        return connect_mock_odm()

    def make_repository(self):
        return OdmAdapter()

    def tearDown(self):
        disconnect()


class SameResultsTests(unittest.TestCase):
    """pymongo-адаптер і ODM-адаптер дивляться в ту саму базу й мають давати однакові відповіді."""

    def setUp(self):
        self.db = connect_mock_odm()
        self.db.players.insert_many([
            {"player_id": 1, "name": "Miroslav Klose", "position": "Attack", "sub_position": "Centre-Forward",
             "foot": "right", "market_value_eur": 1_000_000.0, "current_club_id": 398,
             "total_matches": 2, "total_goals": 3, "total_yellow_cards": 1, "total_red_cards": 0,
             "avg_performance_score": 7.5,
             "appearances": [
                 {"appearance_id": "a2", "date": datetime(2025, 5, 10), "competition_id": "IT1",
                  "goals": 2, "minutes_played": 90, "performance_score": 8.0},
                 {"appearance_id": "a1", "date": datetime(2025, 4, 1), "competition_id": "L1",
                  "goals": 1, "minutes_played": 30, "performance_score": 7.0},
             ]},
            {"player_id": 2, "name": "Defender One", "position": "Defender", "sub_position": "Centre-Back",
             "market_value_eur": 500_000.0, "current_club_id": 398, "total_matches": 10,
             "total_yellow_cards": 4, "total_red_cards": 1, "appearances": []},
            {"player_id": 3, "name": "Defender Two", "position": "Defender", "sub_position": "Left-Back",
             "market_value_eur": None, "current_club_id": 5, "total_matches": 5,
             "total_yellow_cards": 1, "total_red_cards": 0, "appearances": []},
        ])
        self.db.clubs.insert_one({"club_id": 398, "club_name": "Lazio"})
        self.db.competitions.insert_many([
            {"competition_id": "IT1", "competition_name": "Serie A"},
            {"competition_id": "L1", "competition_name": "Bundesliga"},
        ])
        self.pymongo_repo = MongoAdapter(self.db)
        self.odm_repo = OdmAdapter()

    def tearDown(self):
        disconnect()

    def assertSame(self, method, *args, **kwargs):
        expected = getattr(self.pymongo_repo, method)(*args, **kwargs)
        actual = getattr(self.odm_repo, method)(*args, **kwargs)
        self.assertEqual(actual, expected, method)
        return actual

    def test_reads_are_identical(self):
        self.assertEqual(self.assertSame("get_player_by_id", 1).name, "Miroslav Klose")
        self.assertIsNone(self.assertSame("get_player_by_id", 999))
        page = self.assertSame("get_player_with_appearances", 1, limit=1, offset=1)
        self.assertEqual([a.appearance_id for a in page.appearances], ["a1"])
        self.assertEqual(len(self.assertSame("get_appearances_by_player", 1, limit=5)), 2)
        self.assertEqual(self.assertSame("get_club_by_id", 398).club_name, "Lazio")
        self.assertEqual(len(self.assertSame("get_players_by_club", 398)), 2)
        self.assertEqual(set(self.assertSame("get_competitions_by_ids", ["IT1", "L1", "XX"])), {"IT1", "L1"})

    def test_filters_are_identical(self):
        cases = [
            PlayerFilterCriteria(position="Defender"),
            PlayerFilterCriteria(name="klo"),
            PlayerFilterCriteria(max_market_value_eur=600_000),
            PlayerFilterCriteria(sort_by="market_value_eur", sort_order=1),
            # Один і той самий виступ: IT1 і >= 60 хвилин -> Klose знайдеться
            PlayerFilterCriteria(competition_id="IT1", min_match_minutes=60),
            # L1 є, >= 60 хвилин теж є, але в різних виступах -> $elemMatch нікого не знайде
            PlayerFilterCriteria(competition_id="L1", min_match_minutes=60),
        ]
        results = []
        for criteria in cases:
            with self.subTest(criteria=criteria):
                results.append([p.player_id for p in self.assertSame("filter_players", criteria)])
        self.assertEqual(results[4], [1])
        self.assertEqual(results[5], [])

    # Аналітичні агрегації ($round, $sortArray) mongomock не підтримує,
    # їх порівнює scripts/compare_orm.py на справжній MongoDB.

    def test_telemetry_write_and_read(self):
        self.odm_repo.log_query_metrics(SearchQueryDTO(
            query_type="filter_players", raw_query="position=Defender", parameters={"position": "Defender"},
            execution_time_ms=12.5, results_count=2, cache_hit=False, timestamp=datetime(2026, 12, 1, 10, 0),
        ))
        self.assertEqual(self.db.search_queries.count_documents({}), 1)
        self.assertEqual(self.assertSame("get_recent_queries", 5)[0].query_type, "filter_players")
        self.assertEqual(self.assertSame("get_telemetry_summary").total_queries, 1)


class OdmValidationTests(unittest.TestCase):
    """ODM перевіряє дані до запису, тому некоректний документ у базу не потрапляє."""

    def setUp(self):
        self.db = connect_mock_odm()
        self.db.players.insert_one({"player_id": 1, "name": "Test", "appearances": []})
        self.repo = OdmAdapter()

    def tearDown(self):
        disconnect()

    def appearance(self, **changes):
        data = dict(appearance_id="new", player_id=1, date=datetime(2026, 5, 20), goals=1, minutes_played=90)
        data.update(changes)
        return AppearanceDTO(**data)

    def test_bad_appearance_is_rejected(self):
        for bad in ({"goals": -1}, {"minutes_played": 500}, {"red_cards": 3}):
            with self.subTest(bad=bad), self.assertRaises(ValidationError):
                self.repo.save_appearance(self.appearance(**bad))
        self.assertEqual(self.db.players.find_one({"player_id": 1})["appearances"], [])

    def test_bad_telemetry_is_rejected(self):
        with self.assertRaises(ValidationError):
            self.repo.log_query_metrics(SearchQueryDTO(
                query_type="x", raw_query="", parameters={}, execution_time_ms=-5,
                results_count=0, cache_hit=False, timestamp=datetime(2026, 12, 1),
            ))
        self.assertEqual(self.db.search_queries.count_documents({}), 0)


if __name__ == "__main__":
    unittest.main()
