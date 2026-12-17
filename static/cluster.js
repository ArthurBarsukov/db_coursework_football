"use strict";
const number = new Intl.NumberFormat('uk-UA');
const statusText = document.querySelector('#cluster-status');
const box = document.querySelector('#cluster');
const modes = {sharded: 'Шардування + репліки', replica_set: 'Replica set', standalone: 'Один вузол'};

function node(tag, text, cls) {
  const el = document.createElement(tag);
  if (text !== undefined) el.textContent = text;
  if (cls) el.className = cls;
  return el;
}

function render(d) {
  document.querySelector('#cMode').textContent = modes[d.mode] || d.mode;
  document.querySelector('#cShards').textContent = d.shards.length;
  document.querySelector('#cDocs').textContent = d.total_docs == null ? '—' : number.format(d.total_docs);
  document.querySelector('#cKey').textContent = d.shard_key ? JSON.stringify(d.shard_key) : 'не шардовано';
  const cards = document.querySelector('#shardCards');
  cards.replaceChildren();
  d.shards.forEach(sh => {
    const card = node('div', undefined, 'shard' + (sh.healthy ? '' : ' bad'));
    card.append(node('h3', sh.name),
      node('p', sh.docs == null ? 'Кількість документів невідома' : `Документів: ${number.format(sh.docs)}`, 'docs'));
    const list = node('ul');
    sh.members.forEach(m => {
      const li = node('li');
      li.append(node('span', m.host), node('span', m.state, 'pill ' + m.state));
      list.append(li);
    });
    if (!sh.members.length) list.append(node('li', 'Склад вузлів недоступний'));
    card.append(list);
    cards.append(card);
  });
  box.hidden = false;
  const bad = d.shards.filter(s => !s.healthy).length;
  statusText.className = bad ? 'error' : '';
  statusText.textContent = bad ? `Увага: проблеми у шардів: ${bad}.` : 'Усі вузли відповідають, у кожному replica set є PRIMARY.';
}

async function load() {
  statusText.className = ''; statusText.textContent = 'Завантаження…';
  const abort = new AbortController();
  const timer = setTimeout(() => abort.abort(), 20000);   // не чекаємо вічно, якщо кластер не відповідає
  try {
    const resp = await fetch('/api/cluster', {signal: abort.signal});
    const data = await resp.json();
    if (!resp.ok) { box.hidden = true; statusText.className = 'error'; statusText.textContent = data.message; return; }
    render(data.data);
  } catch (e) {
    box.hidden = true; statusText.className = 'error';
    statusText.textContent = e.name === 'AbortError' ? 'Кластер не відповів за 20 секунд. Спробуйте «Оновити».' : 'Немає зв’язку із сервером.';
  } finally {
    clearTimeout(timer);
  }
}
document.querySelector('#refresh').addEventListener('click', load);
load();

// ---------------- Кеш Redis ----------------
const cacheText = document.querySelector('#cache-status');
const cacheBox = document.querySelector('#cache-box');
const ttlInput = document.querySelector('#ttl');

function renderCache(c) {
  cacheBox.hidden = !c.configured;
  cacheText.className = '';
  if (!c.configured) {
    cacheText.textContent = 'Redis не підключено (змінна REDIS_URL не задана): кеш вимкнено, досьє читаються з бази.';
    return;
  }
  if (!c.up) {
    cacheBox.hidden = true;
    cacheText.className = 'error';
    cacheText.textContent = 'Redis не відповідає. Сайт працює без кешу, досьє читаються з бази.';
    return;
  }
  cacheText.textContent = c.ttl > 0 ? `Кеш працює, запис живе ${c.ttl} с.` : 'Кеш вимкнено (TTL = 0): досьє читаються з бази.';
  document.querySelector('#kTtl').textContent = c.ttl;
  document.querySelector('#kHits').textContent = number.format(c.hits);
  document.querySelector('#kMiss').textContent = number.format(c.misses);
  document.querySelector('#kRate').textContent = c.hits + c.misses ? `${c.hit_rate_pct}%` : '—';
  document.querySelector('#kKeys').textContent = number.format(c.keys);
  if (document.activeElement !== ttlInput) ttlInput.value = c.ttl;   // не затираємо те, що користувач зараз вводить
}

async function cacheRequest(method, body) {
  try {
    const resp = await fetch('/api/cache', {method, headers: {'Content-Type': 'application/json'},
      body: body ? JSON.stringify(body) : undefined});
    const data = await resp.json();
    if (!resp.ok) { cacheText.className = 'error'; cacheText.textContent = data.message || 'Не вдалося змінити кеш.'; return; }
    renderCache(data.data);
  } catch (e) {
    cacheBox.hidden = true; cacheText.className = 'error'; cacheText.textContent = 'Немає зв’язку з сервером.';
  }
}

document.querySelector('#cache-form').addEventListener('submit', e => {
  e.preventDefault();
  cacheRequest('POST', {ttl: ttlInput.value});
});
document.querySelector('#cache-clear').addEventListener('click', () => cacheRequest('POST', {clear: true}));
document.querySelector('#cache-reset').addEventListener('click', () => cacheRequest('POST', {reset_stats: true}));
cacheRequest('GET');
setInterval(() => { if (!document.hidden) cacheRequest('GET'); }, 3000);


// ---------- пошуковий індекс Elasticsearch ----------
const esText = document.querySelector('#es-status');
const esBox = document.querySelector('#es-box');
const nfEs = new Intl.NumberFormat('uk-UA');
const buildLabels = {idle: 'не запускалась', running: 'виконується…', done: 'завершена', failed: 'перервана'};
async function esRequest(method, body) {
  try {
    const resp = await fetch(method === 'GET' ? '/api/search-index' : '/api/search-index/build',
      method === 'GET' ? {} : {method, headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body || {})});
    const data = await resp.json();
    if (!resp.ok && method !== 'GET') { esText.className = 'error'; esText.textContent = data.message || 'Не вдалося запустити побудову індексу.'; return; }
    renderEs(method === 'GET' ? data.data : null);
    if (method !== 'GET') esRequest('GET');
  } catch (e) { esBox.hidden = true; esText.className = 'error'; esText.textContent = 'Немає зв’язку з сервером.'; }
}
function renderEs(d) {
  if (!d) return;
  esText.className = '';
  if (!d.configured) { esBox.hidden = true; esText.textContent = 'Elasticsearch не підключено (змінна ELASTICSEARCH_URL не задана): каталог шукає в MongoDB.'; return; }
  if (!d.up) { esBox.hidden = true; esText.className = 'error'; esText.textContent = 'Elasticsearch не відповідає. Каталог шукає в MongoDB.'; return; }
  esBox.hidden = false;
  esText.textContent = d.index_exists && d.docs > 0 ? 'Elasticsearch працює, пошук за іменем іде через нього.' :
    'Elasticsearch працює, але індекс порожній: поки що каталог шукає в MongoDB. Натисніть «Побудувати / оновити індекс».';
  document.querySelector('#esHealth').textContent = d.health || '—';
  document.querySelector('#esDocs').textContent = nfEs.format(d.docs);
  const b = d.build, progress = document.querySelector('#es-progress');
  document.querySelector('#esBuild').textContent = b ? buildLabels[b.state] || b.state : '—';
  progress.hidden = !b || b.state === 'idle';
  if (b && b.state !== 'idle') progress.textContent = b.state === 'running'
    ? `Проіндексовано ${nfEs.format(b.indexed)} із ${nfEs.format(b.expected)} · ${b.elapsed_sec} с`
    : `${b.message} (${b.elapsed_sec} с)`;
  document.querySelector('#es-build').disabled = document.querySelector('#es-rebuild').disabled = !!b && b.state === 'running';
}
document.querySelector('#es-build').addEventListener('click', () => esRequest('POST', {}));
document.querySelector('#es-rebuild').addEventListener('click', () => {
  if (confirm('Видалити індекс і побудувати його заново? На цей час каталог шукатиме в MongoDB.')) esRequest('POST', {recreate: true});
});
esRequest('GET');
setInterval(() => { if (!document.hidden) esRequest('GET'); }, 2000);


// ---------- граф Neo4j ----------
const gText = document.querySelector('#graph-status');
const gBox = document.querySelector('#graph-box');
const gStages = {schema: 'схема', refs: 'клуби й турніри', players: 'гравці', similar: 'схожість'};
async function graphRequest(method, body) {
  try {
    const resp = await fetch(method === 'GET' ? '/api/graph' : '/api/graph/build',
      method === 'GET' ? {} : {method, headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body || {})});
    const data = await resp.json();
    if (!resp.ok && method !== 'GET') { gText.className = 'error'; gText.textContent = data.message || 'Не вдалося запустити побудову графа.'; return; }
    if (method === 'GET') renderGraph(data.data); else graphRequest('GET');
  } catch (e) { gBox.hidden = true; gText.className = 'error'; gText.textContent = 'Немає зв’язку з сервером.'; }
}
function renderGraph(d) {
  gText.className = '';
  if (!d.configured) { gBox.hidden = true; gText.textContent = 'Neo4j не підключено (змінна NEO4J_URI не задана): досьє показується без аналогів і партнерів.'; return; }
  if (!d.up) { gBox.hidden = true; gText.className = 'error'; gText.textContent = 'Neo4j не відповідає. Досьє показується без аналогів і партнерів.'; return; }
  gBox.hidden = false;
  gText.textContent = d.players > 0 ? 'Neo4j працює, граф заповнений.' : 'Neo4j працює, але граф порожній. Натисніть «Побудувати / оновити граф».';
  const set = (id, v) => { document.querySelector(id).textContent = nfEs.format(v); };
  set('#gPlayers', d.players); set('#gClubs', d.clubs); set('#gComps', d.competitions);
  set('#gEdges', d.played_for + d.played_in); set('#gSimilar', d.similar_to);
  const b = d.build, progress = document.querySelector('#graph-progress');
  document.querySelector('#gBuild').textContent = b ? buildLabels[b.state] || b.state : '—';
  progress.hidden = !b || b.state === 'idle';
  if (b && b.state !== 'idle') progress.textContent = b.state === 'running'
    ? `Етап: ${gStages[b.stage] || b.stage}` + (b.stage === 'players' ? ` · ${nfEs.format(b.done)} із ${nfEs.format(b.expected)} гравців` : '') + ` · ${b.elapsed_sec} с`
    : `${b.message} (${b.elapsed_sec} с)`;
  document.querySelector('#graph-build').disabled = document.querySelector('#graph-rebuild').disabled = !!b && b.state === 'running';
}
document.querySelector('#graph-build').addEventListener('click', () => graphRequest('POST', {}));
document.querySelector('#graph-rebuild').addEventListener('click', () => {
  if (confirm('Видалити граф і побудувати його заново? На цей час досьє показуватиметься без аналогів.')) graphRequest('POST', {recreate: true});
});
document.querySelector('#path-form').addEventListener('submit', async e => {
  e.preventDefault();
  const out = document.querySelector('#path-result');
  out.className = ''; out.textContent = 'Шукаю…';
  try {
    const a = document.querySelector('#path-a').value, b = document.querySelector('#path-b').value;
    const resp = await fetch(`/api/graph/path?from=${encodeURIComponent(a)}&to=${encodeURIComponent(b)}`);
    const data = await resp.json();
    if (!resp.ok) { out.className = resp.status === 404 ? '' : 'error'; out.textContent = data.message || 'Не вдалося знайти зв’язок.'; return; }
    out.textContent = data.data.map(n => (n.kind === 'Club' ? `[${n.name}]` : n.name || `#${n.id}`)).join(' → ');
  } catch (err) { out.className = 'error'; out.textContent = 'Немає зв’язку з сервером.'; }
});
graphRequest('GET');
setInterval(() => { if (!document.hidden) graphRequest('GET'); }, 2000);

