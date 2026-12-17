#!/usr/bin/env bash
# Одноразове налаштування кластера: 3 шарди × 3 вузли + config RS × 3 + mongos.
# Ідемпотентний: уже зроблені кроки пропускаються, тож повторний запуск безпечний.
#   1. rs.initiate для cfgRS, shard1RS, shard2RS, shard3RS (перший вузол отримує priority 2);
#   2. чекає, поки в кожному replica set з'явиться PRIMARY і всі 3 вузли будуть живі;
#   3. чекає на mongos (він стартує, лише коли cfgRS готовий);
#   4. sh.addShard для трьох шардів (рядок підключення містить усі 3 вузли);
#   5. вмикає шардування бази й колекції players за ключем player_id (hashed).
set -u

DB="football_scouting"

sh_eval() { mongosh --host "$1" --port "$2" --quiet --eval "$3"; }

wait_ping() {
  local host=$1 port=$2 tries=0
  until [ "$(sh_eval "$host" "$port" "db.adminCommand('ping').ok" 2>/dev/null | tail -n1)" = "1" ]; do
    tries=$((tries + 1))
    if [ "$tries" -gt 90 ]; then echo "ПОМИЛКА: $host:$port не відповідає"; exit 1; fi
    sleep 2
  done
}

# init_rs <ім'я RS> <config|shard> <порт> <вузол1> <вузол2> <вузол3>
init_rs() {
  local name=$1 kind=$2 port=$3; shift 3
  local members="" i=0 prio
  for host in "$@"; do
    prio=1; [ "$i" -eq 0 ] && prio=2
    members="${members}{_id:${i},host:'${host}:${port}',priority:${prio}},"
    i=$((i + 1))
  done
  local conf="{_id:'${name}',members:[${members}]"
  [ "$kind" = "config" ] && conf="${conf},configsvr:true"
  conf="${conf}}"
  echo "== ${name}: ініціалізація (${*})"
  sh_eval "$1" "$port" "try { rs.status(); print('уже ініціалізовано') } catch (e) { printjson(rs.initiate(${conf})) }"
}

# wait_rs <вузол> <порт> <ім'я>: чекає на PRIMARY і 3 живих вузли
wait_rs() {
  local host=$1 port=$2 name=$3 tries=0 state=""
  until [ "$state" = "ready" ]; do
    state=$(sh_eval "$host" "$port" "const m = rs.status().members; print(m.filter(x => x.stateStr === 'PRIMARY').length === 1 && m.filter(x => ['PRIMARY','SECONDARY'].includes(x.stateStr)).length === 3 ? 'ready' : 'wait')" 2>/dev/null | tail -n1)
    tries=$((tries + 1))
    if [ "$tries" -gt 90 ]; then echo "ПОМИЛКА: ${name} не став готовим"; exit 1; fi
    [ "$state" = "ready" ] || sleep 2
  done
  echo "== ${name}: PRIMARY обрано, 3 вузли працюють"
}

echo "Чекаємо на всі вузли..."
for h in cfg1 cfg2 cfg3; do wait_ping "$h" 27019; done
for s in s1 s2 s3; do for l in a b c; do wait_ping "${s}${l}" 27018; done; done

init_rs cfgRS    config 27019 cfg1 cfg2 cfg3
init_rs shard1RS shard  27018 s1a s1b s1c
init_rs shard2RS shard  27018 s2a s2b s2c
init_rs shard3RS shard  27018 s3a s3b s3c

wait_rs cfg1 27019 cfgRS
wait_rs s1a  27018 shard1RS
wait_rs s2a  27018 shard2RS
wait_rs s3a  27018 shard3RS

echo "Чекаємо на mongos (він запуститься, коли cfgRS готовий)..."
wait_ping mongos 27017

add_shard() {
  local name=$1; shift
  local hosts
  hosts=$(printf '%s:27018,' "$@"); hosts=${hosts%,}
  sh_eval mongos 27017 "if (db.adminCommand({listShards: 1}).shards.some(s => s._id === '${name}')) { print('${name}: уже додано') } else { printjson(sh.addShard('${name}/${hosts}')) }"
}
add_shard shard1RS s1a s1b s1c
add_shard shard2RS s2a s2b s2c
add_shard shard3RS s3a s3b s3c

echo "== Шардування ${DB}.players за {player_id: 'hashed'}"
sh_eval mongos 27017 "
  printjson(sh.enableSharding('${DB}'));
  const meta = db.getSiblingDB('config').collections.findOne({_id: '${DB}.players'});
  if (meta) { print('players уже шардована: ' + JSON.stringify(meta.key)) }
  else { printjson(sh.shardCollection('${DB}.players', {player_id: 'hashed'})) }
"

echo "== Перевірка: унікальний індекс по player_id при хешованому ключі шардування"
sh_eval mongos 27017 "
  try {
    printjson(db.getSiblingDB('${DB}').players.createIndex({player_id: 1}, {unique: true, name: 'idx_players_player_id_unique'}));
  } catch (e) {
    print('УВАГА: унікальний індекс не створено: ' + e.message);
    print('Запасний варіант: sh.shardCollection з ключем {player_id: 1} (див. STAGE20.md).');
  }
"

echo "== Підсумок"
sh_eval mongos 27017 "db.adminCommand({listShards: 1}).shards.forEach(s => print(s._id + ' -> ' + s.host))"
echo "Кластер готовий. Далі: python -m scripts.setup_indexes --stage pre та ETL (див. інструкцію)."
