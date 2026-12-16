"""
Завдання 14: збір даних одного запиту з різних шардів через Spark (map-reduce).

Запит: агрегати гравців за позиціями (position) для вибраної країни (громадянство,
тобто за паспортом) і діапазону ринкової вартості [min; max] (межі включно).
Для кожної позиції: кількість гравців, сума голів, сума матчів, голи за матч,
середня оцінка. Країну й діапазон задає користувач у вебінтерфейсі.

Схема роботи:
    1. Читаємо колекцію football_db.players з КОЖНОГО шарда окремо
       (напряму, повз mongos) і об'єднуємо в один DataFrame з колонкою shard.
       Фільтр (країна + вартість) виконує MongoDB ($match) ще на шарді -
       у Spark потрапляють лише потрібні гравці.
    2. map:    кожен документ -> ((shard, position), (суми, лічильники)).
    3. reduce: reduceByKey складає суми спочатку по (shard, position)
               (часткові результати шардів), потім по position (підсумок).
    4. Результат (підсумок + внесок кожного шарда + час) пишемо у JSON,
       який читає вебінтерфейс.

Запуск (усередині контейнера spark):
    python /app/spark_job.py [--country Ukraine] [--min 0] [--max 1000000]
"""

import argparse
import json
import math
import os
import time
from datetime import datetime
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

# ============================== НАЛАШТУВАННЯ ==============================
DB_NAME = "football_db"
COLLECTION_NAME = "players"
OUTPUT_PATH = "/app/results/spark_result.json"   # ./spark/results на хості
QUERY_TITLE = "Агрегати гравців за позиціями"
RESULT_VERSION = 4   # версія формату JSON; сторінка відкидає старі файли

# Адреси шардів у внутрішній мережі Docker (mongo-sharded-net).
# Підключаємось до replica set кожного шарда напряму, а не через mongos,
# щоб бачити, скільки даних зберігає кожен шард.
SHARDS = {
    "shard1RS": "mongodb://shard-1:27018/?replicaSet=shard1RS",
    "shard2RS": "mongodb://shard-2:27018/?replicaSet=shard2RS",
    "shard3RS": "mongodb://shard-3:27018/?replicaSet=shard3RS",
}

# $project забирає лише 4 потрібних поля. Без нього Spark тягнув би весь
# документ разом з масивом appearances (~420 МіБ у сумі).
PROJECT = {
    "$project": {
        "_id": 0, "position": 1, "total_goals": 1,
        "total_matches": 1, "avg_performance_score": 1,
    }
}

# Схема задана явно: Spark не робить окремого проходу inferSchema,
# а порожні вибірки (країна без гравців у діапазоні) не ламають читання.
SCHEMA = StructType(
    [
        StructField("position", StringType(), True),
        StructField("total_goals", LongType(), True),
        StructField("total_matches", LongType(), True),
        StructField("avg_performance_score", DoubleType(), True),
    ]
)
# ==========================================================================


def build_spark() -> SparkSession:
    """Створює локальну Spark-сесію з MongoDB Spark Connector."""
    spark = (
        SparkSession.builder.appName("players-by-position")
        .master("local[*]")  # усі ядра контейнера
        .config(
            "spark.jars.packages",
            # Конектор для Spark 3.x / Scala 2.12; jar завантажується
            # з Maven Central при першому запуску (кешується у томі spark_ivy).
            "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")  # менше службових логів
    return spark


def build_pipeline(country, min_value, max_value) -> str:
    """
    Pipeline для конектора: $match (країна + діапазон вартості) і $project.

    Діапазон: межі включно; якщо задано лише одну, друга відкрита (нижня - 0).
    Без жодної межі гравці без оцінки вартості теж враховуються.
    Гравці без вартості (null) під заданий діапазон не підпадають.
    """
    match = {}
    if country:
        match["citizenship"] = country
    if min_value is not None or max_value is not None:
        cond = {"$gte": min_value if min_value is not None else 0}
        if max_value is not None:
            cond["$lte"] = max_value
        match["market_value_eur"] = cond
    stages = ([{"$match": match}] if match else []) + [PROJECT]
    return json.dumps(stages)


def read_shard(spark: SparkSession, name: str, uri: str, pipeline: str) -> DataFrame:
    """Читає з одного шарда гравців діапазону й додає колонку shard."""
    return (
        spark.read.format("mongodb")
        .schema(SCHEMA)
        .option("connection.uri", uri)
        .option("database", DB_NAME)
        .option("collection", COLLECTION_NAME)
        .option("aggregation.pipeline", pipeline)
        .load()
        .withColumn("shard", lit(name))  # звідки прийшов рядок
    )


# ------------------------------- MAP / REDUCE -------------------------------
def to_pair(row):
    """
    MAP: один документ гравця -> (ключ, значення).

    Ключ:     (shard, position)
    Значення: (гравців, голи, матчі, сума оцінок, скільки гравців мають оцінку)

    У значенні лежать суми й лічильники, а не середні: тільки їх можна
    коректно складати по шардах (reduce має бути асоціативним і комутативним).
    """
    score = row.avg_performance_score
    # У гравців без виступів оцінка null (або NaN) - їх не враховуємо у середній.
    has_score = score is not None and not (
        isinstance(score, float) and math.isnan(score)
    )
    return (
        (row.shard, row.position or "Unknown"),
        (
            1,                                   # гравців
            row.total_goals or 0,                # голи
            row.total_matches or 0,              # матчі
            float(score) if has_score else 0.0,  # сума оцінок
            1 if has_score else 0,               # кількість гравців з оцінкою
        ),
    )


def add(a, b):
    """REDUCE: поелементне додавання двох кортежів сум."""
    return tuple(x + y for x, y in zip(a, b))


def aggregate(players: DataFrame):
    """Виконує map-reduce й повертає (partials, final, duration)."""
    mapped = players.rdd.map(to_pair)

    # Рівень 1: часткові результати (shard, position) -> суми на шарді.
    # cache(), щоб не читати шарди з MongoDB вдруге для підсумку.
    partial = mapped.reduceByKey(add).cache()

    # Рівень 2: підсумок position -> загальні суми по всіх шардах.
    final_kv = partial.map(lambda kv: (kv[0][1], kv[1])).reduceByKey(add)

    # collect() запускає обчислення; міряємо час від читання до готового результату.
    t0 = time.perf_counter()
    partials = partial.collect()
    final = final_kv.collect()
    duration = time.perf_counter() - t0
    return partials, final, duration


def build_result(partials, final, duration, shard_names, params) -> dict:
    """Перетворює результати reduce на JSON-структуру для інтерфейсу."""
    # Кількість гравців на шарді = сума в його часткових результатах
    # (окремий запит count не потрібен).
    docs_per_shard = {name: 0 for name in shard_names}
    for (shard, _position), values in partials:
        docs_per_shard[shard] += values[0]

    partials_out = [
        {
            "shard": shard,
            "position": position,
            "players": v[0],
            "goals": v[1],
            "matches": v[2],
        }
        for (shard, position), v in sorted(partials)
    ]

    final_out = []
    for position, (n, goals, matches, score_sum, scored) in sorted(
        final, key=lambda kv: (-kv[1][0], kv[0])  # від найчисленнішої позиції
    ):
        final_out.append(
            {
                "position": position,
                "players": n,
                "goals": goals,
                "matches": matches,
                # Середні рахуємо лише тут, після reduce; без округлення,
                # щоб збігалося з агрегацією MongoDB у verify.py.
                "goals_per_match": goals / matches if matches else None,
                "avg_score": score_sum / scored if scored else None,
            }
        )

    return {
        "version": RESULT_VERSION,
        "query": QUERY_TITLE,
        "params": params,
        "run_at": datetime.now().isoformat(timespec="seconds"),
        "duration_sec": round(duration, 2),
        "shards": [{"name": n, "docs": docs_per_shard[n]} for n in shard_names],
        "partials": partials_out,
        "final": final_out,
    }


def parse_args():
    ap = argparse.ArgumentParser(description="Spark: агрегати за позиціями для країни й діапазону вартості")
    ap.add_argument("--country", default=None, help="громадянство (як у даних, напр. Ukraine); без нього - усі країни")
    ap.add_argument("--min", type=float, default=None, dest="min_value", help="нижня межа, EUR (включно)")
    ap.add_argument("--max", type=float, default=None, dest="max_value", help="верхня межа, EUR (включно)")
    args = ap.parse_args()
    for v in (args.min_value, args.max_value):
        if v is not None and (math.isnan(v) or math.isinf(v) or v < 0):
            ap.error("межі мають бути скінченними невід'ємними числами")
    if None not in (args.min_value, args.max_value) and args.min_value > args.max_value:
        ap.error("нижня межа більша за верхню")
    return args


def main() -> None:
    args = parse_args()
    params = {"country": args.country, "min_value": args.min_value, "max_value": args.max_value}
    pipeline = build_pipeline(args.country, args.min_value, args.max_value)
    spark = build_spark()

    # --- Зчитування з кожного шарда й об'єднання ---
    players = reduce(
        DataFrame.unionByName,
        [read_shard(spark, name, uri, pipeline) for name, uri in SHARDS.items()],
    )

    # --- map-reduce ---
    partials, final, duration = aggregate(players)
    result = build_result(partials, final, duration, list(SHARDS), params)

    # --- Збереження JSON для інтерфейсу ---
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)

    print("Параметри:", json.dumps(params, ensure_ascii=False))
    print("Гравців по шардах:", json.dumps(result["shards"], ensure_ascii=False))
    print("Позицій у підсумку:", len(result["final"]))
    print("Усього гравців:", sum(r["players"] for r in result["final"]))
    print("Час виконання, с:", result["duration_sec"])
    print("Результат записано у", OUTPUT_PATH)

    spark.stop()


if __name__ == "__main__":
    main()
