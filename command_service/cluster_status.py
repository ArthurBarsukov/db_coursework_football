"""Стан кластера MongoDB для вкладки «Кластер».

Працює і з mongos (шарди з replica set), і зі звичайним replica set (старий rs0),
і зі standalone. Нічого не змінює в базі, лише читає:
  * listShards (через mongos) - які шарди підключені;
  * $collStats по колекції players - скільки документів на кожному шарді;
  * config.collections - ключ шардування;
  * hello на кожному вузлі напряму - роль вузла (PRIMARY / SECONDARY / недоступний).
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from pymongo import MongoClient
from pymongo.errors import ExecutionTimeout, PyMongoError

PROBE_TIMEOUT_MS = 800
# Підрахунок документів зачіпає всі шарди; недоступний шард не повинен підвішувати сторінку.
COUNT_MAX_TIME_MS = 4000


def split_hosts(spec: str) -> tuple[str | None, list[str]]:
    """'shard1RS/s1a:27018,s1b:27018' -> ('shard1RS', ['s1a:27018', 's1b:27018'])."""
    name, _, hosts = spec.rpartition("/")
    return (name or None), [h for h in hosts.split(",") if h]


def probe_member(host: str, timeout_ms: int = PROBE_TIMEOUT_MS) -> dict:
    """Роль одного вузла. Підключення пряме, з коротким тайм-аутом."""
    client = MongoClient(host, directConnection=True, serverSelectionTimeoutMS=timeout_ms,
                         connectTimeoutMS=timeout_ms)
    try:
        info = client.admin.command("hello")
        state = "PRIMARY" if info.get("isWritablePrimary") else "SECONDARY" if info.get("secondary") else "OTHER"
        return {"host": host, "state": state}
    except PyMongoError:
        return {"host": host, "state": "UNREACHABLE"}
    finally:
        client.close()


def probe_members(hosts: list[str], prober=probe_member) -> list[dict]:
    if not hosts:
        return []
    with ThreadPoolExecutor(max_workers=min(len(hosts), 12)) as pool:
        return list(pool.map(prober, hosts))


def _shard_counts(client, db_name: str, collection: str) -> dict[str, int]:
    """
    Скільки документів колекції належить кожному шарду.
    $shardedDataDistribution рахує лише «свої» документи (numOwnedDocuments) і не враховує
    тимчасові копії після перенесення чанків; шард без даних дає 0. Якщо цього етапу
    немає (старіша версія MongoDB), беремо $collStats: він рахує все, що лежить на диску.
    """
    ns = f"{db_name}.{collection}"
    try:
        for row in client.admin.aggregate([{"$shardedDataDistribution": {}}], maxTimeMS=COUNT_MAX_TIME_MS):
            if row.get("ns") == ns:
                return {sh["shardName"]: int(sh.get("numOwnedDocuments", 0)) for sh in row.get("shards", [])}
    except ExecutionTimeout:
        return {}   # шард не відповідає: другу спробу не робимо, лічильники будуть «невідомо»
    except PyMongoError:
        pass
    counts: dict[str, int] = {}
    for row in client[db_name][collection].aggregate([{"$collStats": {"storageStats": {}}}], maxTimeMS=COUNT_MAX_TIME_MS):
        counts[row.get("shard", "")] = int(row.get("storageStats", {}).get("count", 0))
    return counts


def config_members(client, prober=probe_member) -> list[dict]:
    """Вузли config-серверів (їх повідомляє mongos через getShardMap). Порожній список, якщо дізнатись не вдалося."""
    try:
        spec = client.admin.command("getShardMap").get("map", {}).get("config", "")
    except PyMongoError:
        return []
    return probe_members(split_hosts(spec)[1], prober)


def collect(client, db_name: str, collection: str = "players", prober=probe_member,
            with_counts: bool = True, with_config: bool = False) -> dict:
    """Збирає знімок стану. Кидає PyMongoError, якщо базу не видно взагалі."""
    hello = client.admin.command("hello")
    if hello.get("msg") == "isdbgrid":
        mode = "sharded"
    elif hello.get("setName"):
        mode = "replica_set"
    else:
        mode = "standalone"

    result = {"mode": mode, "database": db_name, "collection": collection,
              "shard_key": None, "shards": [], "total_docs": None}

    if mode == "sharded":
        try:
            meta = client["config"]["collections"].find_one({"_id": f"{db_name}.{collection}"})
            if meta and not meta.get("dropped"):
                result["shard_key"] = {k: v for k, v in meta["key"].items()}
        except PyMongoError:
            pass
        counts = {}
        if with_counts:   # $collStats зачіпає всі шарди, тому для швидкої перевірки здоров'я його пропускають
            try:
                counts = _shard_counts(client, db_name, collection)
            except PyMongoError:
                counts = {}
        for shard in client.admin.command("listShards")["shards"]:
            name, hosts = split_hosts(shard["host"])
            members = probe_members(hosts, prober)
            result["shards"].append({"name": shard["_id"], "docs": counts.get(shard["_id"], 0 if counts else None),
                                     "members": members})
    elif mode == "replica_set":
        hosts = hello.get("hosts", [])
        try:
            docs = client[db_name][collection].estimated_document_count()
        except PyMongoError:
            docs = None
        # Для швидкої перевірки здоров'я (with_counts=False) вузли не опитуємо:
        # відмова шарда має сенс лише для шардованого кластера.
        result["shards"].append({"name": hello["setName"], "docs": docs,
                                 "members": probe_members(hosts, prober) if with_counts else []})
    else:
        try:
            docs = client[db_name][collection].estimated_document_count()
        except PyMongoError:
            docs = None
        result["shards"].append({"name": "standalone", "docs": docs, "members": []})

    if with_config and mode == "sharded":
        result["config_servers"] = config_members(client, prober)
    known = [s["docs"] for s in result["shards"] if s["docs"] is not None]
    result["total_docs"] = sum(known) if known else None
    for shard in result["shards"]:
        states = [m["state"] for m in shard["members"]]
        shard["healthy"] = bool(states) and states.count("PRIMARY") == 1 and "UNREACHABLE" not in states
    return result


def degraded(data: dict) -> dict:
    """
    Які шарди не повністю працюють (за результатом collect).
      unavailable - жоден вузол не відповідає: даних цього шарда немає;
      read_only   - вузли є, але немає PRIMARY: читання можливе, запис ні.
    Для не шардованого розгортання повертає порожні списки.
    """
    out = {"unavailable": [], "read_only": []}
    if data.get("mode") != "sharded":
        return out
    for shard in data.get("shards", []):
        states = [m["state"] for m in shard.get("members", [])]
        if not states:
            continue
        if all(st == "UNREACHABLE" for st in states):
            out["unavailable"].append(shard["name"])
        elif "PRIMARY" not in states:
            out["read_only"].append(shard["name"])
    return out


def shard_hosts(data: dict) -> dict:
    """Адреси вузлів кожного шарда: {'shard1RS': ['s1a:27018', ...]} (лише для шардованого кластера)."""
    if data.get("mode") != "sharded":
        return {}
    return {sh["name"]: [m["host"] for m in sh.get("members", [])] for sh in data.get("shards", [])}
