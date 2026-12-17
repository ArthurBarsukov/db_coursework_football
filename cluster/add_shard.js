// Повернення раніше вилученого (або нового) шарда в кластер.
// Запуск: docker exec -e SHARD=shard3RS fs-mongos mongosh --quiet /cluster/add_shard.js
// Вузли шарда (fs-s3a, fs-s3b, fs-s3c) мають бути запущені, а replica set ініціалізований.
// Ім'я shardNRS -> вузли sNa, sNb, sNc на порту 27018 (як у docker-compose.cluster.yml).
const DB = "football_scouting";
const shard = process.env.SHARD;
const m = /^shard(\d)RS$/.exec(shard || "");
if (!m) { print("Вкажіть шард: -e SHARD=shard3RS"); quit(1); }
const n = m[1];
const hosts = ["a", "b", "c"].map(l => `s${n}${l}:27018`);

if (db.adminCommand({ listShards: 1 }).shards.some(s => s._id === shard)) { print(`${shard} уже в кластері.`); quit(0); }

// Вилучений шард зберігає стару копію бази. MongoDB не дозволить додати шард із базою,
// яка вже існує в кластері, тому стару копію видаляємо (актуальні дані вже на інших шардах).
try {
  const direct = new Mongo(`mongodb://${hosts.join(",")}/?replicaSet=${shard}`);
  print(`Очищаю стару копію бази ${DB} на ${shard}`);
  direct.getDB(DB).dropDatabase();
} catch (e) {
  print("Не вдалося очистити старі дані на шарді: " + e.message);
  print("Запасний варіант: видалити томи цього шарда й ініціалізувати його заново (див. інструкцію, розділ про відновлення).");
  quit(1);
}

printjson(sh.addShard(`${shard}/${hosts.join(",")}`));
sh.startBalancer();
print("Шард додано. Щоб одразу рівномірно розкласти дані, виконайте:");
print("  docker exec fs-mongos mongosh --quiet /cluster/spread_chunks.js");
print("Стежити: вкладка «Кластер» (кількість документів на шарді) або sh.status().");
