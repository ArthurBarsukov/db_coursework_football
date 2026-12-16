# Stage 17 — ORM-механізм (ODM для MongoDB)

## Що зроблено

MongoDB зберігає документи, а не таблиці, тому замість класичного ORM використано
**ODM** (Object-Document Mapper) — бібліотеку **MongoEngine**. Колекції описані класами Python,
а запити пишуться через методи цих класів, без «сирих» словників pymongo.

| Файл | Призначення |
|---|---|
| `command_service/adapters/outbound/odm_models.py` | моделі: `Player`, `Appearance` (вбудований документ), `Club`, `Competition`, `SearchQuery` |
| `command_service/adapters/outbound/odm_adapter.py` | `OdmAdapter` — репозиторій на ODM, реалізує ті самі порти, що й `MongoAdapter` |
| `command_service/adapters/outbound/repository_factory.py` | вибір реалізації через `REPOSITORY_BACKEND` у `.env` |
| `scripts/compare_orm.py` | порівняння pymongo і ODM на справжній базі: результати і час |
| `tests/test_odm.py` | тести ODM на in-memory MongoDB (mongomock) |

Змінено: `main.py` і `web_app.py` (репозиторій тепер створює фабрика), `requirements.txt`
(додано `mongoengine`), `.env.example` (додано `REPOSITORY_BACKEND`), `tests/test_web.py`
(дві маленькі функції-хуки, щоб ті самі тести можна було запустити для ODM).

## Як це влаштовано

1. **Моделі** (`odm_models.py`) описують ті самі документи, які створює ETL, тому дані
   перезавантажувати не потрібно. Для кожного поля вказано тип, а для виступу ще й межі:
   голи ≥ 0, хвилини 0–150, жовтих карток ≤ 2, червоних ≤ 1.
   - `strict: False` — якщо в документі є зайве поле, ODM його пропускає, а не падає.
   - `auto_create_index: False` — індексами, як і раніше, керує `scripts/setup_indexes.py`.
2. **Адаптер** (`odm_adapter.py`) реалізує 5 портів: профілі, виступи, довідники, аналітику
   і телеметрію. Приклади того, як запити виглядають в ODM:

   | Що робимо | pymongo (`MongoAdapter`) | ODM (`OdmAdapter`) |
   |---|---|---|
   | гравець без виступів | `find_one({"player_id": 10}, {"appearances": 0})` | `Player.objects(player_id=10).exclude("appearances").first()` |
   | сторінка виступів | `{"appearances": {"$slice": [0, 20]}}` | `.fields(slice__appearances=[0, 20])` |
   | пошук за іменем | `{"name": {"$regex": re.escape(x), "$options": "i"}}` | `name__icontains=x` |
   | діапазон ціни | `{"market_value_eur": {"$gte": a, "$lte": b}}` | `market_value_eur__gte=a, market_value_eur__lte=b` |
   | умова на один виступ | `{"appearances": {"$elemMatch": {...}}}` | `appearances__match={"competition_id": "GB1", "minutes_played__gte": 90}` |
   | сортування, сторінки | `.sort(...).skip(n).limit(k)` | `.order_by("-market_value_eur", "+player_id").skip(n).limit(k)` |
   | телеметрія | `insert_one({...})` | `SearchQuery(...).save()` |

3. **Гарантії узгодженості не змінилися:**
   - звичайне читання — `read_preference(SECONDARY_PREFERRED)`;
   - узгоджене читання — `PRIMARY` + `read_concern("majority")`;
   - запис виступу — `write_concern={"w": "majority", "j": True}`;
   - телеметрія — `write_concern={"w": 1}`.
4. **Запис виступу** лишився атомарним: це одна операція `update_one`, яка додає виступ,
   сортує масив за датою і перераховує підсумки. Для такого оновлення (pipeline з `$sortArray`)
   в ODM немає готового методу, тому pipeline передається через `update_one(__raw__=[...])`.
   Але **перед записом** ODM перевіряє дані моделлю `Appearance`: якщо, наприклад,
   `goals = -1`, виникає `ValidationError` і в базу нічого не потрапляє.
5. **Аналітика** (картки захисників, топ турнірів, зведення телеметрії) — агрегації через
   `Player.objects(...).aggregate([...])`. Умову `$match` формує сам QuerySet.
6. **Перемикання.** Обидва адаптери реалізують однакові порти, тому сервіси, контролери і
   вебінтерфейс не змінювалися. Яку реалізацію брати, вирішує одна змінна в `.env`:

   ```
   REPOSITORY_BACKEND=pymongo   # як було до етапу 17 (за замовчуванням)
   REPOSITORY_BACKEND=odm       # MongoEngine
   ```

   Мапери в DTO спільні з `MongoAdapter`, тому обидві реалізації повертають однакові DTO.

## Запуск (Windows, PowerShell)

Передумова: replica set `rs0` запущений, дані завантажені (див. `README.md`).

1. Встановити нову залежність:

   ```powershell
   pip install -r requirements.txt
   ```

2. Тести (pymongo і ODM, без справжньої бази):

   ```powershell
   pip install -r requirements-dev.txt
   python -m pytest tests/test_web.py tests/test_odm.py -q
   ```

3. Порівняння на справжній базі (нічого не записує):

   ```powershell
   $env:PYTHONUTF8=1
   python -m scripts.compare_orm
   ```

   Скрипт виконує однакові запити через обидва адаптери, показує час і `так`/`НІ` —
   чи збігаються результати. Наприкінці показує, як ODM відхиляє некоректний виступ.

4. Запустити застосунок на ODM — у `.env` поставити `REPOSITORY_BACKEND=odm`, потім:

   ```powershell
   python main.py
   ```

   Перший рядок виводу покаже `Репозиторій: odm`. Вебінтерфейс (`python web_app.py`) теж
   працюватиме через ODM.

## Переваги і недоліки ODM

Переваги:
- схема даних описана в коді в одному місці, її легко прочитати;
- перевірка типів і меж значень до запису;
- запити коротші й читаються як Python, `re.escape` і перетворення типів ODM робить сам.

Недоліки:
- ODM трохи повільніший: він перетворює кожен документ на об'єкт Python
  (різницю видно в `compare_orm.py`);
- складні операції MongoDB (pipeline-оновлення, агрегації) однаково пишуться як pipeline;
- ще одна залежність.

Тому pymongo лишився реалізацією за замовчуванням, а ODM вмикається однією змінною.
