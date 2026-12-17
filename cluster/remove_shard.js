// Плановий вивід шарда з кластера з перенесенням його даних на решту шардів.
// Запуск (shard задається змінною SHARD):
//   docker exec -e SHARD=shard3RS fs-mongos mongosh --quiet /cluster/remove_shard.js
// Шард має бути ЖИВИМ (є PRIMARY): переносити дані з недоступного шарда неможливо.
// Скрипт можна запускати повторно, він продовжить із того місця, де зупинився.
const DB = "football_scouting";
const shard = process.env.SHARD;
if (!shard) { print("Вкажіть шард: -e SHARD=shard3RS"); quit(1); }

const shards = db.adminCommand({ listShards: 1 }).shards.map(s => s._id);
if (!shards.includes(shard)) { print(`Шарда ${shard} немає в кластері. Є: ${shards.join(", ")}`); quit(1); }
const rest = shards.filter(s => s !== shard);
if (rest.length < 1) { print("Не можна вивести останній шард."); quit(1); }

// Балансувальник виконує перенесення чанків, тож він має бути ввімкнений.
if (!sh.getBalancerState()) { print("Балансувальник вимкнено, вмикаю."); sh.startBalancer(); }

// Не шардовані колекції (clubs, competitions, search_queries) живуть на первинному шарді бази.
// Якщо це наш шард, його не можна вивести, поки ці колекції не перенесені.
const meta = db.getSiblingDB("config").databases.findOne({ _id: DB });
if (meta && meta.primary === shard) {
  print(`${shard} є первинним шардом бази ${DB}: переношу clubs, competitions, search_queries на ${rest[0]}`);
  printjson(db.adminCommand({ movePrimary: DB, to: rest[0] }));
}

print(`Вивід шарда ${shard}; дані підуть на: ${rest.join(", ")}`);
const started = Date.now();
const LIMIT_MS = 60 * 60 * 1000;
while (true) {
  const r = db.adminCommand({ removeShard: shard });
  if (r.ok !== 1) { printjson(r); quit(1); }
  if (r.state === "completed") { print(`Шард ${shard} вилучено з кластера.`); break; }
  const rem = r.remaining || {};
  print(`[${Math.round((Date.now() - started) / 1000)} с] ${r.state}: чанків лишилось ${rem.chunks}` +
        (rem.dbs ? `, баз для переносу ${rem.dbs}` : ""));
  if (r.dbsToMove && r.dbsToMove.length) {
    r.dbsToMove.forEach(d => { print(`Переношу первинний шард бази ${d} на ${rest[0]}`); printjson(db.adminCommand({ movePrimary: d, to: rest[0] })); });
  }
  if (Date.now() - started > LIMIT_MS) { print("Перевищено ліміт часу 60 хв. Запустіть скрипт знову."); quit(1); }
  sleep(3000);
}

print("Документів у players після перенесення (через mongos):");
print(db.getSiblingDB(DB).players.countDocuments({}));
print("Шарди, що лишилися:");
db.adminCommand({ listShards: 1 }).shards.forEach(s => print("  " + s._id + " -> " + s.host));
print(`Тепер контейнери ${shard} можна зупиняти: docker stop fs-<вузли шарда>`);
