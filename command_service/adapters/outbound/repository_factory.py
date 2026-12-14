"""Етап 17. Вибір реалізації репозиторію: pymongo (MongoAdapter) або ODM (OdmAdapter).

Яку використовувати, задає змінна REPOSITORY_BACKEND у .env:
    REPOSITORY_BACKEND=pymongo   # за замовчуванням, як було до етапу 17
    REPOSITORY_BACKEND=odm       # MongoEngine
Обидва адаптери реалізують ті самі порти, тому решта коду не змінюється.
"""
from __future__ import annotations

import os
from collections.abc import Callable

from command_service.config import MongoSettings, create_mongo_client, get_database

BACKENDS = ("pymongo", "odm")


def get_backend_name() -> str:
    backend = os.getenv("REPOSITORY_BACKEND", "pymongo").strip().lower()
    if backend not in BACKENDS:
        raise ValueError(f"REPOSITORY_BACKEND має бути одним з {BACKENDS}, отримано: {backend!r}")
    return backend


def create_repository(settings: MongoSettings | None = None, backend: str | None = None):
    """Повертає (репозиторій, функція закриття підключення)."""
    cfg = settings or MongoSettings.from_env()
    backend = (backend or get_backend_name()).lower()

    if backend == "odm":
        from command_service.adapters.outbound.odm_adapter import (
            OdmAdapter,
            connect_odm,
            disconnect_odm,
        )

        connect_odm(cfg)
        return OdmAdapter(), disconnect_odm

    from command_service.adapters.outbound.mongo_adapter import MongoAdapter

    client = create_mongo_client(cfg)
    close: Callable[[], None] = client.close
    return MongoAdapter(get_database(client, cfg)), close
