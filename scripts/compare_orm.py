"""Етап 17. Порівняння двох реалізацій репозиторію на справжній базі.

    python -m scripts.compare_orm

Скрипт нічого не записує в базу. Він виконує ті самі запити через MongoAdapter (pymongo)
і через OdmAdapter (MongoEngine), перевіряє, що результати однакові, і показує час.
Наприкінці показує, як ODM-валідація відхиляє некоректний виступ ще до запису.
"""
from __future__ import annotations

import time
from datetime import datetime

from command_service.adapters.outbound.mongo_adapter import MongoAdapter
from command_service.adapters.outbound.odm_adapter import (
    OdmAdapter,
    ValidationError,
    connect_odm,
    disconnect_odm,
)
from command_service.config import MongoSettings, create_mongo_client, get_database
from command_service.dto import AppearanceDTO, PlayerFilterCriteria

REPEATS = 5


def timed(func):
    started = time.perf_counter()
    for _ in range(REPEATS):
        result = func()
    return result, (time.perf_counter() - started) * 1000 / REPEATS


def main() -> None:
    settings = MongoSettings.from_env()
    client = create_mongo_client(settings)
    connect_odm(settings)
    pymongo_repo = MongoAdapter(get_database(client, settings))
    odm_repo = OdmAdapter()

    checks = [
        ("Гравець за ID (Klose, 10)", lambda r: r.get_player_by_id(10)),
        ("Гравець + 20 виступів", lambda r: r.get_player_with_appearances(10, limit=20)),
        ("Фільтр: нападники до 15 млн", lambda r: r.filter_players(PlayerFilterCriteria(
            position="Attack", sub_position="Centre-Forward", max_market_value_eur=15_000_000, limit=20))),
        ("Фільтр: $elemMatch (GB1, 90 хв, 2+ голи)", lambda r: r.filter_players(PlayerFilterCriteria(
            competition_id="GB1", min_match_minutes=90, min_match_goals=2, limit=20))),
        ("Пошук за іменем 'messi'", lambda r: r.filter_players(PlayerFilterCriteria(name="messi"))),
        ("Гравці клубу 398", lambda r: r.get_players_by_club(398, limit=20)),
        ("Аналітика: картки захисників", lambda r: r.get_defender_cards_stats()),
        ("Аналітика: топ-10 турнірів", lambda r: r.get_top_competitions_by_goals_per_match(10, 100)),
        ("Телеметрія: зведення", lambda r: r.get_telemetry_summary()),
    ]

    print(f"{'Запит':45} {'pymongo, мс':>12} {'ODM, мс':>10}  Однаково")
    print("-" * 82)
    all_same = True
    try:
        for title, query in checks:
            expected, t_pymongo = timed(lambda: query(pymongo_repo))
            actual, t_odm = timed(lambda: query(odm_repo))
            same = expected == actual
            all_same &= same
            print(f"{title:45} {t_pymongo:12.1f} {t_odm:10.1f}  {'так' if same else 'НІ'}")
        print("-" * 82)
        print("Усі результати однакові" if all_same else "Є розбіжності, див. рядки з 'НІ'")

        print("\nODM-валідація (у базу нічого не записується):")
        bad = AppearanceDTO(appearance_id="BAD_DEMO", player_id=10, date=datetime(2026, 5, 20),
                            goals=-1, minutes_played=500)
        try:
            odm_repo.save_appearance(bad)
            print("  некоректний виступ пройшов — так не має бути")
        except ValidationError as error:
            print("  відхилено:", error)
    finally:
        disconnect_odm()
        client.close()


if __name__ == "__main__":
    main()
