"""Бенчмарк запису для кластера «3 шарди × 3 вузли» (docker-compose.cluster.yml).

Замінює пару benchmark_1_shard.py / benchmark_3_shards.py для середовища C. Обидва виміри робляться
в одному кластері, одними й тими самими даними та налаштуваннями, тож порівняння чесне:

* ``bench_one_shard``    : НЕшардована колекція. Вона лежить на первинному шарді бази, тобто пише в один replica set;
* ``bench_three_shards`` : колекція з ключем {player_id: "hashed"}, чанки розкладено по трьох replica set-ах.

Колекції ``players``, ``clubs``, ``competitions`` скрипт не чіпає: працює лише з двома ``bench_*``,
які створює й наприкінці видаляє.

Запуск (cmd, з кореня проєкту, mongos кластера на 27030):
    python -m tests.benchmark_cluster
    python -m tests.benchmark_cluster --w 1                # без очікування реплік (швидше, менше гарантій)
    python -m tests.benchmark_cluster --mode three --runs 5
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import bson
from bson import json_util
from pymongo import MongoClient
from pymongo.write_concern import WriteConcern

DEFAULT_URI = os.getenv("MONGO_URI", "mongodb://localhost:27030")
DEFAULT_DB = os.getenv("MONGO_DB_NAME", "football_scouting")
DEFAULT_SOURCE = Path("data/stage12-seed/players.bson")

ONE_SHARD = "bench_one_shard"
THREE_SHARDS = "bench_three_shards"
EXPECTED_SHARDS = 3
EXPECTED_NODES_PER_SHARD = 3


# ------------------------------------------------------------------ дані

def load_documents(path: Path, limit: int | None = None) -> list[dict[str, Any]]:
    if not path.exists():
        raise FileNotFoundError(f"Файл '{path}' не знайдено (запускайте з кореня проєкту).")
    suffix = path.suffix.lower()
    if suffix == ".bson":
        docs = bson.decode_all(path.read_bytes())
    elif suffix in {".jsonl", ".ndjson"}:
        docs = [json_util.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    elif suffix == ".json":
        docs = json_util.loads(path.read_text(encoding="utf-8"))
    else:
        raise ValueError(f"Непідтримуваний формат: {suffix}")
    if not isinstance(docs, list) or not docs:
        raise ValueError("Файл не містить непорожнього списку документів.")
    if "player_id" not in docs[0]:
        raise KeyError("У документах немає поля 'player_id' (ключ шардінгу).")
    return docs[:limit] if limit else docs


def chunk_list(data: list, size: int) -> list[list]:
    return [data[i:i + size] for i in range(0, len(data), size)]


# ------------------------------------------------------------------ кластер

def hosts_of(shard: dict) -> list[str]:
    """'shard1RS/fs-s1a:27018,fs-s1b:27018' -> ['fs-s1a:27018', 'fs-s1b:27018']."""
    host = shard.get("host", "")
    return [h for h in host.split("/", 1)[-1].split(",") if h]


def check_cluster(client: MongoClient, db_name: str) -> dict:
    """Перевіряє топологію (3 шарди по 3 вузли), нічого не змінюючи."""
    shards = client.admin.command("listShards").get("shards", [])
    names = [s["_id"] for s in shards]
    if len(shards) != EXPECTED_SHARDS:
        raise RuntimeError(
            f"Очікувалось {EXPECTED_SHARDS} шарди, знайдено {len(shards)}: {names}. "
            "Для чесного порівняння потрібні всі три (docker exec -e SHARD=... fs-mongos mongosh /cluster/add_shard.js)."
        )
    nodes = {s["_id"]: len(hosts_of(s)) for s in shards}
    short = {n: c for n, c in nodes.items() if c < EXPECTED_NODES_PER_SHARD}
    if short:
        print(f"      УВАГА: у шардах менше {EXPECTED_NODES_PER_SHARD} вузлів у конфігурації: {short}")
    meta = client["config"]["databases"].find_one({"_id": db_name}) or {}
    return {"shards": names, "nodes": nodes, "primary_shard": meta.get("primary")}


def prepare_collection(client: MongoClient, db_name: str, name: str, sharded: bool, initial_chunks: int) -> None:
    """Створює порожню колекцію: звичайну або шардовану за {player_id: hashed}."""
    ns = f"{db_name}.{name}"
    client[db_name].drop_collection(name)
    if sharded:
        client.admin.command("enableSharding", db_name)
        client.admin.command(
            "shardCollection", ns, key={"player_id": "hashed"}, numInitialChunks=initial_chunks
        )
    else:
        client[db_name].create_collection(name)


def distribution(client: MongoClient, db_name: str, name: str) -> list[dict]:
    """Скільки документів і мегабайт лежить на кожному шарді (після свіжого запису без міграцій)."""
    try:
        rows = list(client[db_name][name].aggregate([{"$collStats": {"storageStats": {}}}]))
    except Exception as exc:  # noqa: BLE001: розподіл лише інформативний
        print(f"      Розподіл недоступний: {exc}")
        return []
    out = []
    for r in sorted(rows, key=lambda x: x.get("shard", "")):
        st = r.get("storageStats", {})
        out.append({"shard": r.get("shard", "-"), "docs": st.get("count", 0),
                    "mb": round(st.get("size", 0) / (1024 * 1024), 2)})
    return out


# ------------------------------------------------------------------ вимірювання

def write_concern(w: str) -> WriteConcern:
    if w == "majority":
        return WriteConcern(w="majority", j=True)
    return WriteConcern(w=int(w))


def insert_batch(collection, batch: list[dict]) -> tuple[int, int]:
    collection.insert_many(batch, ordered=False)
    return len(batch), sum(len(d.get("appearances", [])) for d in batch)


def run_inserts(collection, batches: list[list[dict]], workers: int) -> dict:
    docs = apps = 0
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(insert_batch, collection, b) for b in batches]
        for f in as_completed(futures):
            d, a = f.result()
            docs += d
            apps += a
    elapsed = time.perf_counter() - start
    return {"elapsed": elapsed, "docs": docs, "appearances": apps,
            "docs_per_sec": docs / elapsed, "appearances_per_sec": apps / elapsed}


def bench_collection(client, db_name, name, sharded, docs, args) -> dict:
    label = "3 шарди (hashed)" if sharded else "1 шард (нешардована)"
    print(f"\n=== {label}: колекція {db_name}.{name}, w={args.w}, {args.workers} потоків, батч {args.batch} ===")
    prepare_collection(client, db_name, name, sharded, args.initial_chunks)
    col = client[db_name].get_collection(name, write_concern=write_concern(args.w))
    batches = chunk_list(docs, args.batch)
    runs = []
    for i in range(1, args.runs + 1):
        col.delete_many({})                      # лише bench-колекція; чанки лишаються на місці
        m = run_inserts(col, batches, args.workers)
        stored = col.count_documents({})
        if stored != len(docs):
            raise RuntimeError(f"Втрата даних: записано {len(docs)}, у колекції {stored}.")
        m["verified_count"] = stored
        runs.append(m)
        print(f"  прогін {i}/{args.runs}: {m['elapsed']:.2f} с | {m['docs_per_sec']:,.0f} док/с | "
              f"{m['appearances_per_sec']:,.0f} виступів/с | у колекції {stored:,} (збігається)")
    dist = distribution(client, db_name, name)
    for row in dist:
        print(f"  {row['shard']:<10} {row['docs']:>8,} док. {row['mb']:>8.2f} MB")
    rate = [r["docs_per_sec"] for r in runs]
    return {"label": label, "collection": name, "runs": runs, "distribution": dist,
            "avg_docs_per_sec": statistics.mean(rate),
            "stdev_docs_per_sec": statistics.pstdev(rate) if len(rate) > 1 else 0.0}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--uri", default=DEFAULT_URI)
    p.add_argument("--db", default=DEFAULT_DB)
    p.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    p.add_argument("--mode", choices=["both", "one", "three"], default="both")
    p.add_argument("--w", choices=["majority", "1"], default="majority", help="рівень підтвердження запису")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--batch", type=int, default=1000)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--limit", type=int, default=None, help="узяти лише перші N документів")
    p.add_argument("--initial-chunks", type=int, default=6, help="початкових чанків для hashed (по 2 на шард)")
    p.add_argument("--pause", type=int, default=20, help="пауза (с) між вимірюваннями, щоб кластер заспокоївся")
    p.add_argument("--keep", action="store_true", help="не видаляти bench-колекції наприкінці")
    p.add_argument("--out", type=Path, default=None, help="зберегти результат у JSON")
    args = p.parse_args(argv)

    print(f"[1/4] Читання {args.source} ...")
    docs = load_documents(args.source, args.limit)
    apps = sum(len(d.get("appearances", [])) for d in docs)
    print(f"      {len(docs):,} профілів, {apps:,} виступів")

    client = MongoClient(args.uri, maxPoolSize=args.workers * 2, serverSelectionTimeoutMS=8000)
    result: dict[str, Any] = {"w": args.w, "workers": args.workers, "batch": args.batch,
                              "profiles": len(docs), "appearances": apps}
    try:
        print("[2/4] Перевірка кластера ...")
        topo = check_cluster(client, args.db)
        result["topology"] = topo
        print(f"      шарди {topo['shards']}, вузлів у шарді {topo['nodes']}, "
              f"первинний шард бази: {topo['primary_shard']} (на ньому лежить нешардована колекція)")

        print("[3/4] Вимірювання запису ...")
        plan = {"one": [(ONE_SHARD, False)], "three": [(THREE_SHARDS, True)],
                "both": [(ONE_SHARD, False), (THREE_SHARDS, True)]}[args.mode]
        for n, (name, sharded) in enumerate(plan):
            if n and args.pause:
                print(f"\n  пауза {args.pause} с (репліки й чекпойнти попереднього вимірювання)...")
                time.sleep(args.pause)
            result["three" if sharded else "one"] = bench_collection(client, args.db, name, sharded, docs, args)
            if not args.keep:                      # не лишаємо 400+ МБ на шарді, поки міряємо наступний варіант
                client[args.db].drop_collection(name)

        print("\n[4/4] Підсумок")
        if "one" in result and "three" in result:
            one, three = result["one"]["avg_docs_per_sec"], result["three"]["avg_docs_per_sec"]
            print(f"  1 шард : {one:>10,.0f} док/с (±{result['one']['stdev_docs_per_sec']:,.0f})")
            print(f"  3 шарди: {three:>10,.0f} док/с (±{result['three']['stdev_docs_per_sec']:,.0f})")
            print(f"  прискорення: ×{three / one:.2f}  (w={args.w}, {args.workers} потоків)")
            result["speedup"] = three / one
    finally:
        if not args.keep:
            for name in (ONE_SHARD, THREE_SHARDS):
                try:
                    client[args.db].drop_collection(name)
                except Exception:  # noqa: BLE001
                    pass
        client.close()
    if args.out:
        args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        print(f"Результат збережено: {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
