// Рівномірно розкладає чанки players між усіма шардами.
// Потрібен, коли балансувальник вважає розподіл «достатнім» (мало великих чанків після
// removeShard + automerge, наприклад 1 + 1 + 0) і сам нічого не переносить.
// Запуск: docker exec fs-mongos mongosh --quiet /cluster/spread_chunks.js
// Безпечний і повторюваний: розбиває діапазон хешу на 6 рівних частин, потім переносить
// чанки з шардів, де їх більше за норму, на шарди, де менше.
const NS = "football_scouting.players";
const cfg = db.getSiblingDB("config");
const shards = db.adminCommand({ listShards: 1 }).shards.map(s => s._id).sort();
if (shards.length < 2) { print("Потрібно щонайменше 2 шарди."); quit(1); }

// 1. Межі: хеш займає діапазон від -2^63 до 2^63; ділимо на 6 рівних частин.
const STEP = BigInt("3074457345618258602");
const bounds = [-2n, -1n, 0n, 1n, 2n].map(k => (k * STEP).toString());   // -6.1e18, -3.07e18, 0, 3.07e18, 6.1e18
bounds.forEach(b => {
  // split кидає виняток, якщо така межа вже існує: це нормально, пропускаємо
  try {
    const r = db.adminCommand({ split: NS, middle: { player_id: Long(b) } });
    print(`split ${b}: ` + (r.ok === 1 ? "створено" : (r.errmsg || "пропущено")));
  } catch (e) {
    print(`split ${b}: пропущено (${/boundary key/.test(e.message) ? "межа вже існує" : e.message})`);
  }
});

// 2. Поточний розподіл
const meta = cfg.collections.findOne({ _id: NS });
const chunksOf = () => cfg.chunks.find({ uuid: meta.uuid }).sort({ min: 1 }).toArray();
const counts = () => {
  const c = Object.fromEntries(shards.map(s => [s, 0]));
  chunksOf().forEach(ch => { c[ch.shard] = (c[ch.shard] || 0) + 1; });
  return c;
};
let c = counts();
print("Чанків до: " + JSON.stringify(c));
const total = Object.values(c).reduce((a, b) => a + b, 0);
const quota = Math.ceil(total / shards.length);

// 3. Переносимо з переповнених шардів на найменш заповнені
for (const from of shards) {
  while (counts()[from] > quota) {
    const cur = counts();
    const to = shards.filter(s => s !== from).sort((a, b) => cur[a] - cur[b])[0];
    if (cur[to] >= cur[from] - 1) break;   // далі переносити немає сенсу
    const chunk = chunksOf().filter(ch => ch.shard === from).pop();
    try {
      const r = db.adminCommand({ moveChunk: NS, bounds: [chunk.min, chunk.max], to: to });
      print(`moveChunk ${from} -> ${to}: ` + (r.ok === 1 ? "готово" : r.errmsg));
      if (r.ok !== 1) quit(1);
    } catch (e) {
      print(`moveChunk ${from} -> ${to}: помилка: ${e.message}`);
      quit(1);
    }
  }
}
print("Чанків після: " + JSON.stringify(counts()));
print("Документів по шардах:");
db.getSiblingDB("football_scouting").players.aggregate([{ $collStats: { storageStats: {} } }])
  .forEach(r => print("  " + r.shard + ": " + r.storageStats.count));
