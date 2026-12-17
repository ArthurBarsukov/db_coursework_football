"""Демонстрація кешу досьє: показує, як другий і наступні запити ідуть із пам'яті Redis.

Потрібен запущений сайт. Приклад (cmd, з кореня проєкту):
    python -m scripts.demo_dossier_cache --player 10 --ttl 5
Скрипт ставить TTL, робить кілька запитів, чекає, поки запис «протухне», і запитує знову.
Наприкінці повертає TTL, який був раніше.
"""
from __future__ import annotations

import argparse
import json
import time
import urllib.error
import urllib.request


def call(url: str, data: dict | None = None):
    request = urllib.request.Request(
        url, data=json.dumps(data).encode() if data is not None else None,
        headers={"Content-Type": "application/json"}, method="POST" if data is not None else "GET")
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            body, headers = json.loads(response.read()), response.headers
    except urllib.error.HTTPError as exc:
        body, headers = json.loads(exc.read() or b"{}"), exc.headers
    return body, headers, (time.perf_counter() - started) * 1000


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="http://127.0.0.1:8780")
    parser.add_argument("--player", type=int, default=10)
    parser.add_argument("--ttl", type=int, default=5, help="TTL на час демонстрації, секунд")
    args = parser.parse_args()

    status = call(f"{args.url}/api/cache")[0].get("data", {})
    if not status.get("configured") or not status.get("up"):
        print("Redis не підключено або не відповідає: кеш не працює (перевірте контейнер fs-redis).")
        return 1
    previous = status["ttl"]
    call(f"{args.url}/api/cache", {"ttl": args.ttl, "clear": True})
    print(f"TTL = {args.ttl} с, кеш очищено. Гравець {args.player}.\n")

    def request(label: str) -> None:
        _, headers, ms = call(f"{args.url}/api/players/{args.player}")
        print(f"  {label:<28} X-Cache: {headers.get('X-Cache'):<5} {ms:7.1f} мс")

    request("1-й запит (перший користувач)")
    for n in range(2, 5):
        request(f"{n}-й запит (інші користувачі)")
    wait = args.ttl + 1
    print(f"\nЧекаємо {wait} с, поки запис у пам'яті закінчиться...\n")
    time.sleep(wait)
    request("запит після закінчення TTL")
    request("наступний запит")

    final = call(f"{args.url}/api/cache")[0]["data"]
    print(f"\nУсього: з кешу {final['hits']}, з бази {final['misses']}, частка з кешу {final['hit_rate_pct']}%")
    call(f"{args.url}/api/cache", {"ttl": previous})
    print(f"TTL повернено до {previous} с.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
