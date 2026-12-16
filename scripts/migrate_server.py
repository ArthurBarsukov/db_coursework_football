"""Етап 16. Міграція бази даних MongoDB на інший сервер або в іншу базу даних.

Скрипт переносить колекції разом з індексами і перевіряє, що все перенеслося.
Джерело тільки читається. Цільова база має бути порожньою (або явно очищеною
через --drop-target), тому випадково затерти дані неможливо.

Приклади запуску (з кореня репозиторію):

    # перегляд без змін: що і куди буде перенесено
    python -m scripts.migrate_server --target-uri "mongodb://localhost:27020/?directConnection=true" --dry-run

    # міграція на інший сервер (джерело береться з MONGO_URI у .env)
    python -m scripts.migrate_server --target-uri "mongodb://localhost:27020/?directConnection=true"

    # міграція в іншу базу даних на тому ж сервері
    python -m scripts.migrate_server --target-uri "mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0" --target-db football_scouting_copy
"""
from __future__ import annotations

import argparse
import time

from bson import encode
from pymongo import IndexModel, MongoClient
from pymongo.collection import Collection
from pymongo.database import Database

from command_service.config import (
    MongoSettings,
    create_mongo_client,
    get_critical_collection,
    get_database,
)

# Колекції проєкту: дані (ETL) та телеметрія пошукових запитів
DEFAULT_COLLECTIONS = ("players", "clubs", "competitions", "search_queries")

# Службові поля опису індексу, які не передаються при створенні індексу на новому сервері
INDEX_SERVICE_FIELDS = {"v", "key", "ns", "background"}

# Скільки випадкових документів порівнювати повністю після перенесення
SAMPLE_SIZE = 5


# ----------------------------------------------------------------------
# Підключення та опис серверів
# ----------------------------------------------------------------------

def describe_server(client: MongoClient, label: str) -> dict:
    """Друкує тип і версію сервера та повертає відповідь команди hello."""
    hello = client.admin.command("hello")
    version = client.server_info().get("version", "?")
    if hello.get("msg") == "isdbgrid":
        kind = "шардований кластер (mongos)"
    elif hello.get("setName"):
        kind = f"replica set '{hello['setName']}', вузли: {', '.join(hello.get('hosts', []))}"
    else:
        kind = "окремий сервер (standalone)"
    print(f"[{label}] MongoDB {version}, {kind}")
    return hello


def server_members(hello: dict, uri: str) -> set[str]:
    """Набір адрес вузлів сервера; для mongos/standalone - сам URI."""
    members = set(hello.get("hosts", []))
    if hello.get("me"):
        members.add(hello["me"])
    return members or {uri}


# ----------------------------------------------------------------------
# Індекси
# ----------------------------------------------------------------------

def read_indexes(collection: Collection) -> tuple[list[IndexModel], list[IndexModel], list[str]]:
    """Читає індекси колекції-джерела.

    Повертає (унікальні, інші, назви). Унікальні створюємо ДО копіювання даних,
    щоб одразу контролювати унікальність, інші - ПІСЛЯ, щоб не сповільнювати вставку
    (так само, як у scripts/setup_indexes.py: --stage pre і --stage post).
    """
    unique_models: list[IndexModel] = []
    other_models: list[IndexModel] = []
    names: list[str] = []
    for index in collection.list_indexes():
        if index["name"] == "_id_":
            continue  # індекс по _id MongoDB створює сам
        keys = list(index["key"].items())
        options = {k: v for k, v in index.items() if k not in INDEX_SERVICE_FIELDS}
        model = IndexModel(keys, **options)
        names.append(index["name"])
        if index.get("unique"):
            unique_models.append(model)
        else:
            other_models.append(model)
    return unique_models, other_models, names


def index_names(collection: Collection) -> set[str]:
    return {index["name"] for index in collection.list_indexes()} - {"_id_"}


# ----------------------------------------------------------------------
# Копіювання та перевірка
# ----------------------------------------------------------------------

def copy_documents(source: Collection, target: Collection, batch_size: int) -> int:
    """Копіює документи пакетами через insert_many. Повертає кількість скопійованих."""
    total = source.count_documents({})
    copied = 0
    batch: list[dict] = []
    for doc in source.find({}, batch_size=batch_size):
        batch.append(doc)
        if len(batch) == batch_size:
            target.insert_many(batch, ordered=True)
            copied += len(batch)
            batch = []
            print(f"      {target.name}: {copied} / {total}", flush=True)
    if batch:
        target.insert_many(batch, ordered=True)
        copied += len(batch)
    return copied


def verify_collection(source: Collection, target: Collection) -> dict:
    """Порівнює кількість документів, індекси та кілька випадкових документів повністю."""
    src_count = source.count_documents({})
    dst_count = target.count_documents({})

    src_indexes = index_names(source)
    dst_indexes = index_names(target)

    sample_ok = 0
    sample_total = 0
    if src_count > 0:
        for doc in source.aggregate([{"$sample": {"size": SAMPLE_SIZE}}]):
            sample_total += 1
            copy = target.find_one({"_id": doc["_id"]})
            # порівнюємо BSON-байти: так збігаються навіть типи полів і значення NaN
            if copy is not None and encode(copy) == encode(doc):
                sample_ok += 1

    ok = (
        src_count == dst_count
        and src_indexes == dst_indexes
        and sample_ok == sample_total
    )
    return {
        "collection": source.name,
        "source": src_count,
        "target": dst_count,
        "indexes": f"{len(dst_indexes)}/{len(src_indexes)}",
        "sample": f"{sample_ok}/{sample_total}",
        "ok": ok,
    }


def print_summary(rows: list[dict]) -> None:
    print("\nПідсумок перевірки:")
    print(f"  {'колекція':<16}{'джерело':>10}{'ціль':>10}{'індекси':>10}{'вибірка':>10}   статус")
    for r in rows:
        status = "OK" if r["ok"] else "ПОМИЛКА"
        print(
            f"  {r['collection']:<16}{r['source']:>10}{r['target']:>10}"
            f"{r['indexes']:>10}{r['sample']:>10}   {status}"
        )


# ----------------------------------------------------------------------
# Основна логіка
# ----------------------------------------------------------------------

def migrate(
    source_db: Database,
    target_db: Database,
    collections: list[str],
    batch_size: int,
    drop_target: bool,
    dry_run: bool,
) -> bool:
    existing = set(source_db.list_collection_names())
    to_copy = [name for name in collections if name in existing]
    for name in collections:
        if name not in existing:
            print(f"[SKIP] Колекції '{name}' немає в джерелі, пропускаємо.")

    # Перевірка цільової бази: копіюємо тільки в порожні колекції
    not_empty = [
        name for name in to_copy
        if target_db.get_collection(name).estimated_document_count() > 0
    ]

    print("\nПлан міграції:")
    for name in to_copy:
        src = source_db.get_collection(name)
        unique_models, other_models, names = read_indexes(src)
        mark = " (у цілі вже є дані!)" if name in not_empty else ""
        print(
            f"  {name}: документів {src.count_documents({})}, "
            f"індексів {len(names)} {names}{mark}"
        )

    if not_empty and not drop_target:
        raise RuntimeError(
            f"Цільові колекції не порожні: {not_empty}. Нічого не змінено. "
            "Оберіть іншу базу (--target-db) або очистіть ціль явно (--drop-target)."
        )

    if dry_run:
        print("\n[DRY-RUN] Режим перегляду: жодних змін не внесено.")
        return True

    if drop_target and not_empty:
        for name in not_empty:
            target_db.drop_collection(name)
            print(f"[DROP] Цільову колекцію '{name}' видалено (--drop-target).")

    rows = []
    for name in to_copy:
        print(f"\n[COPY] {name}")
        src = get_critical_collection(source_db, name)   # читання з primary, readConcern majority
        dst = get_critical_collection(target_db, name)   # запис з w='majority', j=True
        unique_models, other_models, _ = read_indexes(src)

        start = time.perf_counter()
        if unique_models:
            dst.create_indexes(unique_models)
            print(f"      [PRE] унікальних індексів створено: {len(unique_models)}")
        copied = copy_documents(src, dst, batch_size)
        if other_models:
            dst.create_indexes(other_models)
            print(f"      [POST] інших індексів створено: {len(other_models)}")
        elapsed = time.perf_counter() - start
        print(f"      скопійовано {copied} документів за {elapsed:.1f} с")

        rows.append(verify_collection(src, dst))

    print_summary(rows)
    return all(r["ok"] for r in rows)


def main() -> None:
    env = MongoSettings.from_env()

    parser = argparse.ArgumentParser(description="Міграція MongoDB на інший сервер або в іншу БД")
    parser.add_argument("--source-uri", default=env.uri, help="звідки (за замовчуванням MONGO_URI з .env)")
    parser.add_argument("--source-db", default=env.db_name, help="база-джерело (за замовчуванням MONGO_DB_NAME)")
    parser.add_argument("--target-uri", required=True, help="куди: URI нового сервера")
    parser.add_argument("--target-db", default=None, help="цільова база (за замовчуванням така сама назва, як у джерела)")
    parser.add_argument("--collections", nargs="+", default=list(DEFAULT_COLLECTIONS))
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--drop-target", action="store_true", help="очистити непорожні цільові колекції перед копіюванням")
    parser.add_argument("--dry-run", action="store_true", help="тільки показати план, нічого не змінювати")
    args = parser.parse_args()

    target_db_name = args.target_db or args.source_db

    source_client = create_mongo_client(MongoSettings(uri=args.source_uri, db_name=args.source_db))
    target_client = create_mongo_client(MongoSettings(uri=args.target_uri, db_name=target_db_name))
    try:
        src_hello = describe_server(source_client, "ДЖЕРЕЛО")
        dst_hello = describe_server(target_client, "ЦІЛЬ")
        print(f"База: {args.source_db} -> {target_db_name}")

        # Захист: не можна мігрувати базу саму в себе
        same_server = bool(
            server_members(src_hello, args.source_uri) & server_members(dst_hello, args.target_uri)
        )
        if same_server and target_db_name == args.source_db:
            raise RuntimeError(
                "Джерело і ціль - той самий сервер і та сама база. "
                "Вкажіть інший сервер (--target-uri) або іншу базу (--target-db)."
            )

        source_db = get_database(source_client, MongoSettings(uri=args.source_uri, db_name=args.source_db))
        target_db = get_database(target_client, MongoSettings(uri=args.target_uri, db_name=target_db_name))

        ok = migrate(
            source_db,
            target_db,
            args.collections,
            args.batch_size,
            args.drop_target,
            args.dry_run,
        )
    except RuntimeError as error:
        print(f"\n[СТОП] {error}")
        raise SystemExit(1)
    finally:
        source_client.close()
        target_client.close()

    if not ok:
        print("\nМіграцію завершено з помилками перевірки.")
        raise SystemExit(1)
    if not args.dry_run:
        print("\nМіграцію завершено успішно.")
        print("Щоб застосунок працював з новим сервером, змініть у файлі .env:")
        print(f"  MONGO_URI={args.target_uri}")
        print(f"  MONGO_DB_NAME={target_db_name}")


if __name__ == "__main__":
    main()
