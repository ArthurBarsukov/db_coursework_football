"""Зведений стан системи для `/api/health` і вкладки «Здоров'я».

Модуль нічого не опитує сам: web_app збирає сирі знімки (кластер MongoDB, Redis, Elasticsearch, Neo4j, Spark, буфер
запису), а тут вони перетворюються на картки компонентів: статус (ok / degraded / down), що саме через це не працює,
що працює далі, лічильники circuit breaker. Так логіку можна перевірити без жодного контейнера.
"""
from __future__ import annotations

OK, DEGRADED, DOWN, OFF = "ok", "degraded", "down", "unconfigured"
LABELS = {OK: "OK", DEGRADED: "Деградація", DOWN: "Вимкнено", OFF: "Не підключено"}
_RANK = {OFF: 0, OK: 0, DEGRADED: 1, DOWN: 2}
REPLICAS = 3        # вузлів у кожному replica set і config-серверів


def card(key, title, status, summary, *, impact=(), works=(), details=(), breaker=None, group="", nodes=()) -> dict:
    return {"nodes": [{"host": n["host"], "state": n["state"]} for n in nodes], "key": key, "title": title, "group": group, "status": status, "label": LABELS[status], "summary": summary,
            "impact": list(impact), "works": list(works), "details": [{"label": k, "value": v} for k, v in details],
            "breaker": breaker}


def _nodes(members):
    up = [m for m in members if m["state"] != "UNREACHABLE"]
    primary = next((m for m in members if m["state"] == "PRIMARY"), None)
    return up, primary


def shard_card(shard: dict) -> dict:
    members = shard.get("members", [])
    name = shard["name"]
    up, primary = _nodes(members)
    total = max(len(members), REPLICAS)
    details = [("Вузлів живих", f"{len(up)} з {total}"), ("Primary", primary["host"] if primary else "немає"),
               ("Вибори primary", "так, тривають" if up and not primary and len(up) * 2 > total else "ні"),
               ("Доступний для запису", "так" if primary else "ні")]
    if shard.get("docs") is not None:
        details.append(("Документів", shard["docs"]))
    if not members:
        return card(f"shard:{name}", f"Шард {name}", DEGRADED, "склад вузлів невідомий", details=details, group="mongo")
    if not up:
        return card(f"shard:{name}", f"Шард {name}", DOWN,  "жоден вузол не відповідає", group="mongo", details=details,
                    impact=[f"Дані шарда {name} недоступні для читання: у каталозі їх немає, сайт показує попередження про неповні дані",
                            "Нові звіти, що потрапляють на цей шард, не записуються й чекають у буфері повторів"],
                    works=["Інші шарди читаються напряму, пошук працює з наявними даними", "Решта компонентів працює"])
    if not primary:
        majority = len(up) * 2 > total
        why = ("тривають вибори нового primary (зазвичай до 10-12 с)" if majority
               else "немає більшості вузлів, вибори неможливі, доки не повернеться ще один вузол")
        return card(f"shard:{name}", f"Шард {name}", DEGRADED, "немає primary: " + why, group="mongo", details=details,
                    impact=[f"Запис на шард {name} зупинено, доки не з'явиться primary",
                            "Документи для цього шарда чекають у буфері повторів і запишуться після виборів"],
                    works=["Читання з secondary-вузлів триває", "Запис на інші шарди триває"])
    if len(up) < total:
        lost = total - len(up)
        extra = "" if len(up) * 2 > total else " Ще один збій зупинить запис."
        return card(f"shard:{name}", f"Шард {name}", DEGRADED, f"не відповідає вузлів: {lost}", group="mongo", details=details,
                    impact=[f"Менше реплік: відмовостійкість знижена.{extra}"],
                    works=["Читання й запис працюють (primary є, більшість вузлів жива)"])
    return card(f"shard:{name}", f"Шард {name}", OK, "усі вузли відповідають, primary є", group="mongo", details=details,
                works=["Читання й запис"])


def config_card(members) -> dict | None:
    if not members:
        return None
    up = [m for m in members if m["state"] != "UNREACHABLE"]
    primary = any(m["state"] == "PRIMARY" for m in members)
    details = [("Вузлів живих", f"{len(up)} з {max(len(members), REPLICAS)}"), ("Primary", "є" if primary else "немає")]
    if len(up) == len(members) and primary:
        return card("config", "Config-сервери", OK, "усі вузли відповідають", details=details, group="mongo",
                    works=["Карта чанків і метадані кластера доступні"])
    if primary and len(up) * 2 > len(members):
        return card("config", "Config-сервери", DEGRADED, f"не відповідає вузлів: {len(members) - len(up)}", details=details,
                    group="mongo", impact=["Менше реплік метаданих: ще одна відмова зупинить зміни метаданих"],
                    works=["Читання й запис працюють"])
    if up and len(up) * 2 > len(members):
        return card("config", "Config-сервери", DEGRADED, "немає primary: тривають вибори (до ~12 с)", details=details,
                    group="mongo", impact=["На час виборів не можна змінювати метадані (балансування чанків, нове шардування)"],
                    works=["Читання й запис працюють: mongos користується закешованою картою чанків"])
    return card("config", "Config-сервери", DOWN, "немає більшості вузлів або primary", details=details, group="mongo",
                impact=["Не можна змінювати метадані: балансування чанків, нове шардування, запуск нового mongos",
                        "Запуск (перезапуск) mongos неможливий: він не отримає карту чанків"],
                works=["mongos, що вже працює, продовжує маршрутизацію за закешованою картою чанків"])


def mongos_card(reachable: bool, latency_ms=None, error: str = "") -> dict:
    if reachable:
        return card("mongos", "mongos (маршрутизатор)", OK, "відповідає", group="mongo",
                    details=[("Затримка відповіді, мс", latency_ms)] if latency_ms is not None else (),
                    works=["Каталог, досьє, запис і аналітика ідуть через нього"])
    return card("mongos", "mongos (маршрутизатор)", DOWN, "не відповідає" + (f": {error}" if error else ""), group="mongo",
                impact=["Каталог, досьє, запис нових звітів і аналітика недоступні: вхід у кластер один",
                        "Стан шардів невідомий, поки mongos не повернеться"],
                works=["Сторінка сайту, вкладки Spark і «Здоров'я»", "Нові звіти не втрачаються: чекають у буфері повторів"])


def redis_card(info: dict, breaker) -> dict:
    if not info.get("configured"):
        return card("redis", "Redis (кеш досьє)", OFF, "не підключено (REDIS_URL не задано)", group="cache")
    details = [("Влучення в кеш, %", info.get("hit_rate_pct", 0)), ("Ключів у кеші", info.get("keys", 0)),
               ("Пам'ять", info.get("used_memory") or "—"), ("TTL, с", info.get("ttl", 0))]
    state = (breaker or {}).get("state")
    if state == "open" or not info.get("up"):
        return card("redis", "Redis (кеш досьє)", DOWN, "недоступний, circuit breaker відкрито" if state == "open" else "недоступний",
                    group="cache", details=details, breaker=breaker,
                    impact=["Кеш вимкнено: кожне досьє читається з MongoDB, відповіді повільніші, навантаження на шарди більше"],
                    works=["Каталог, досьє, пошук і запис працюють без кешу", "Redis ніхто не чекає: після кількох збоїв запити до нього зупинено"])
    if state == "half_open":
        return card("redis", "Redis (кеш досьє)", DEGRADED, "перевіряється пробним запитом", group="cache", details=details,
                    breaker=breaker, impact=["Кеш ще не повернувся в роботу"], works=["Усе працює через MongoDB"])
    return card("redis", "Redis (кеш досьє)", OK, "відповідає", group="cache", details=details, breaker=breaker,
                works=["Готові досьє віддаються з пам'яті"])


def elastic_card(info, breaker) -> dict:
    if info is None:
        return card("elasticsearch", "Elasticsearch (пошук)", OFF, "не підключено (ELASTICSEARCH_URL не задано)", group="search")
    details = [("Індекс players", "є" if info.get("index_exists") else "немає"), ("Документів в індексі", info.get("docs", 0))]
    state = (breaker or {}).get("state")
    fallback = ["Пошук за ім'ям іде через MongoDB: точний, без нечіткості й підсвічування, повільніший"]
    if state == "open" or not info.get("up"):
        return card("elasticsearch", "Elasticsearch (пошук)", DOWN, "недоступний, circuit breaker відкрито" if state == "open" else "недоступний",
                    group="search", details=details, breaker=breaker, impact=fallback,
                    works=["Каталог, фільтри, досьє й запис працюють", "Пошук не зупиняється: резервно читає MongoDB"])
    if not info.get("index_exists") or not info.get("docs"):
        return card("elasticsearch", "Elasticsearch (пошук)", DEGRADED, "індекс порожній або відсутній", group="search", details=details,
                    breaker=breaker, impact=fallback, works=["Усе інше працює; індекс будується на вкладці «Кластер»"])
    return card("elasticsearch", "Elasticsearch (пошук)", OK, "відповідає, індекс готовий", group="search", details=details,
                breaker=breaker, works=["Нечіткий пошук за ім'ям"])


def neo4j_card(info, breaker) -> dict:
    if info is None:
        return card("neo4j", "Neo4j (рекомендації)", OFF, "не підключено (NEO4J_URI не задано)", group="graph")
    details = [("Гравців у графі", info.get("players", 0)), ("Клубів", info.get("clubs", 0))]
    state = (breaker or {}).get("state")
    if state == "open" or not info.get("up"):
        return card("neo4j", "Neo4j (рекомендації)", DOWN, "недоступний, circuit breaker відкрито" if state == "open" else "недоступний",
                    group="graph", details=details, breaker=breaker,
                    impact=["У досьє немає «Тактичних аналогів» і «Партнерів по клубах», недоступний пошук шляху між гравцями",
                            "Досьє, зібрані без графа, не кешуються, тож частка влучень у кеш може впасти"],
                    works=["Каталог, пошук, досьє (без блоку рекомендацій) і запис працюють"])
    if not info.get("players"):
        return card("neo4j", "Neo4j (рекомендації)", DEGRADED, "граф порожній", group="graph", details=details, breaker=breaker,
                    impact=["Рекомендацій ще немає: граф не побудовано"], works=["Усе інше працює; граф будується на вкладці «Кластер»"])
    return card("neo4j", "Neo4j (рекомендації)", OK, "відповідає, граф побудовано", group="graph", details=details,
                breaker=breaker, works=["Аналоги, партнери по клубах, шлях між гравцями"])


def spark_card(reachable: bool, error: str = "") -> dict:
    if reachable:
        return card("spark", "Spark (аналітика)", OK, "контейнер відповідає", group="analytics", works=["Map-reduce за країною"])
    return card("spark", "Spark (аналітика)", DOWN, "контейнер не відповідає" + (f": {error}" if error else ""), group="analytics",
                impact=["Вкладка Spark не може запускати обчислення"],
                works=["Каталог, пошук, досьє, запис і решта вкладок працюють"])


def writer_card(snap: dict | None) -> dict | None:
    if snap is None:
        return None
    retry, hold = snap["retry"], snap["backpressure"]
    lost = snap["failed"] + snap["dropped_docs"]
    details = [("Генератор", "працює" if snap["running"] else "зупинено"),
               ("Середня тривалість запису пакета, мс", snap["attempt_ms"] if snap.get("attempt_ms") is not None else "—"), ("Черга, пакетів", f"{snap['queue']} / {snap['queue_limit']}"),
               ("У буфері повторів, док.", retry["pending_docs"]), ("Відновлено повтором, док.", retry["recovered_docs"]),
               ("Втрачено, док.", lost), ("Генератор притримано, с", hold["wait_sec"])]
    if retry["oldest_wait_sec"] is not None:
        details.append(("Найстаріший у буфері, с", retry["oldest_wait_sec"]))
    if lost:
        return card("writer", "Черга й буфер запису", DEGRADED, f"втрачено документів: {lost}", group="write", details=details,
                    impact=[f"Документи, які не вдалося записати за {int(retry['window_sec'])} с, відкинуто й пораховано"],
                    works=["Нові звіти пишуться"])
    if retry["pending_docs"]:
        return card("writer", "Черга й буфер запису", DEGRADED, f"{retry['pending_docs']} док. чекають повторного запису", group="write",
                    details=details, impact=["База тимчасово не приймає частину документів (шард без primary або недоступний)"],
                    works=["Документи не втрачені: повторюються, поки база не прийме"])
    return card("writer", "Черга й буфер запису", OK, "буфер порожній", group="write", details=details,
                works=["Усі прийняті документи записано"])


def _nodes_list(members):
    return [{"host": m["host"], "state": m["state"]} for m in members]


def _by_key(cards):
    return {c["key"]: c for c in cards}


def features(cards) -> list[dict]:
    """Що працює з погляду користувача: пошук, досьє, запис, рекомендації, аналітика."""
    c = _by_key(cards)
    shards = [x for x in cards if x["key"].startswith("shard:")]
    dead = [x["title"] for x in shards if x["status"] == DOWN]
    readonly = [x["title"] for x in shards if x["status"] == DEGRADED and "немає primary" in x["summary"]]
    mongos_down = c.get("mongos", {}).get("status") == DOWN
    out = []

    def add(title, status, text):
        out.append({"title": title, "status": status, "label": LABELS[status], "text": text})

    if mongos_down:
        add("Пошук і каталог", DOWN, "mongos недоступний: даних немає")
    elif dead:
        es = c.get("elasticsearch", {}).get("status") == OK
        add("Пошук і каталог", DEGRADED, f"працює з наявними даними, немає даних: {', '.join(dead)}" + ("; нечіткий пошук через Elasticsearch" if es else ""))
    elif c.get("elasticsearch", {}).get("status") in (DOWN, DEGRADED):
        add("Пошук і каталог", DEGRADED, "працює через MongoDB: без нечіткості, повільніше")
    else:
        add("Пошук і каталог", OK, "працює повністю")
    if mongos_down:
        add("Досьє гравця", DOWN, "mongos недоступний")
    elif dead:
        add("Досьє гравця", DEGRADED, f"гравці з шарда {', '.join(dead)} недоступні, решта читається")
    elif c.get("redis", {}).get("status") == DOWN:
        add("Досьє гравця", DEGRADED, "працює без кешу: повільніше")
    else:
        add("Досьє гравця", OK, "працює повністю")
    if mongos_down:
        add("Запис звітів", DOWN, "mongos недоступний: документи чекають у буфері повторів")
    elif dead or readonly:
        add("Запис звітів", DEGRADED, "частина документів чекає у буфері повторів, поки шард "
                                       + ("повернеться" if dead else "обере primary"))
    else:
        add("Запис звітів", OK, "працює повністю")
    if "neo4j" in c and c["neo4j"]["status"] != OFF:
        add("Рекомендації (граф)", c["neo4j"]["status"], "працюють" if c["neo4j"]["status"] == OK else "недоступні: досьє показується без аналогів і партнерів")
    if "spark" in c:
        add("Аналітика Spark", c["spark"]["status"], "працює" if c["spark"]["status"] == OK else "недоступна")
    return out


def overall(cards) -> dict:
    worst = max((_RANK[x["status"]] for x in cards), default=0)
    status = {0: OK, 1: DEGRADED, 2: DOWN}[worst]
    problems = [x["title"] for x in cards if x["status"] in (DEGRADED, DOWN)]
    text = {OK: "Усі підключені компоненти працюють",
            DEGRADED: "Працює з обмеженнями: " + ", ".join(problems),
            DOWN: "Частина компонентів вимкнена: " + ", ".join(problems)}[status]
    return {"status": status, "label": LABELS[status], "text": text}


def build(*, cluster: dict | None, cluster_error: str = "", mongos_ms=None, redis: dict, redis_breaker=None, elastic=None,
          elastic_breaker=None, graph=None, graph_breaker=None, spark_ok: bool = True, spark_error: str = "",
          writer: dict | None = None) -> dict:
    """Збирає зведення. cluster: результат cluster_status.collect (None, якщо mongos не відповів)."""
    cards = [mongos_card(cluster is not None, mongos_ms, cluster_error)]
    if cluster is not None:
        for shard in cluster.get("shards", []):
            cards.append({**shard_card(shard), "nodes": _nodes_list(shard.get("members", []))})
        cfg = config_card(cluster.get("config_servers") or [])
        if cfg:
            cards.append({**cfg, "nodes": _nodes_list(cluster["config_servers"])})
    cards += [redis_card(redis, redis_breaker), elastic_card(elastic, elastic_breaker), neo4j_card(graph, graph_breaker),
              spark_card(spark_ok, spark_error)]
    writer_cards = writer_card(writer)
    if writer_cards:
        cards.append(writer_cards)
    return {"overall": overall(cards), "components": cards, "features": features(cards)}
