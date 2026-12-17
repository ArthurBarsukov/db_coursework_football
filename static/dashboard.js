"use strict";
const $ = s => document.querySelector(s);
const nf = new Intl.NumberFormat('uk-UA');

function el(tag, text, cls) { const e = document.createElement(tag); if (text !== undefined) e.textContent = text; if (cls) e.className = cls; return e; }

// ---------- кластер ----------
async function loadCluster() {
  const status = $('#d-cluster-status'), box = $('#d-shards');
  const abort = new AbortController(); const timer = setTimeout(() => abort.abort(), 15000);
  try {
    const resp = await fetch('/api/cluster', {signal: abort.signal});
    const data = await resp.json();
    if (!resp.ok) { status.className = 'dash-status error'; status.textContent = data.message; box.replaceChildren(); return; }
    const d = data.data; box.replaceChildren();
    for (const sh of d.shards) {
      const card = el('div', undefined, 'd-shard' + (sh.healthy ? '' : ' bad'));
      card.append(el('h3', sh.name), el('p', sh.docs == null ? 'документів: невідомо' : `документів: ${nf.format(sh.docs)}`));
      const ul = el('ul');
      for (const m of sh.members) { const li = el('li'); li.append(el('span', m.host), el('span', m.state, 'pill ' + m.state)); ul.append(li); }
      if (!sh.members.length) ul.append(el('li', 'вузли недоступні'));
      card.append(ul); box.append(card);
    }
    const bad = d.shards.filter(s => !s.healthy).length;
    status.className = 'dash-status' + (bad ? ' error' : '');
    status.textContent = bad ? `Увага: проблеми у шардів: ${bad}.` : `Усі вузли відповідають. Гравців у колекції: ${d.total_docs == null ? '—' : nf.format(d.total_docs)}.`;
  } catch (e) {
    status.className = 'dash-status error'; status.textContent = e.name === 'AbortError' ? 'Кластер не відповів за 15 секунд.' : 'Немає зв’язку із сервером.';
  } finally { clearTimeout(timer); }
}

// ---------- кеш ----------
async function loadCache() {
  const status = $('#d-cache-status'), box = $('#d-cache');
  try {
    const c = (await (await fetch('/api/cache')).json()).data;
    box.hidden = !(c.configured && c.up);
    status.className = 'dash-status' + (c.configured && !c.up ? ' error' : '');
    status.textContent = !c.configured ? 'Redis не підключено: кеш вимкнено.' : !c.up ? 'Redis не відповідає, сайт працює без кешу.' :
      (c.ttl > 0 ? `Кеш працює, запис живе ${c.ttl} с.` : 'Кеш вимкнено (TTL = 0).');
    if (c.configured && c.up) {
      $('#dTtl').textContent = c.ttl; $('#dHits').textContent = nf.format(c.hits); $('#dMiss').textContent = nf.format(c.misses);
      $('#dRate').textContent = c.hits + c.misses ? `${c.hit_rate_pct}%` : '—';
    }
  } catch (e) { status.className = 'dash-status error'; status.textContent = 'Немає зв’язку із сервером.'; }
}

// ---------- навантаження ----------
let loadSince = 0;
const loadLog = $('#d-load-log');
async function loadStatus() {
  try {
    const resp = await fetch(`/api/load/status?since=${loadSince}`);
    const body = await resp.json();
    if (!resp.ok) { $('#d-load-status').textContent = body.message || 'Навантаження недоступне.'; return; }
    const d = body.data, w = d.write, r = d.read, tl = d.timeline, cur = tl.length ? tl[tl.length - 1] : null;
    const active = w.running || r.running;
    $('#d-stop').disabled = !active;
    const st = $('#d-load-status'); st.className = 'dash-status';
    st.textContent = active ? `Працює: ${w.running ? `запис ${w.rate} док/с` : 'запис вимкнено'}, ${r.running ? `читання ${r.rate} зап/с` : 'читання вимкнено'}.`
      : 'Навантаження не запущено. Запустіть його на вкладці «Навантаження».';
    $('#lWrite').textContent = cur ? nf.format(cur.write) : '—'; $('#lSaved').textContent = nf.format(w.saved);
    $('#lRead').textContent = cur ? nf.format(cur.read) : '—'; $('#lP95').textContent = r.p95_ms == null ? '—' : Math.round(r.p95_ms);
    $('#lErr').textContent = nf.format(r.errors + r.dropped + w.failed + w.dropped_batches);
    drawChart($('#d-chart'), {alignRight: true, minPoints: 60, xLeft: `−${Math.max(tl.length, 1)} с`, xRight: 'зараз', threshold: 100, thresholdAxis: 'right', series: [
      {values: tl.map(e => e.write), color: '#2f7d5a'}, {values: tl.map(e => e.read), color: '#2f6fb0'},
      {values: tl.map(e => e.p95), color: '#c0392b', axis: 'right'}]});
    if (d.log.length) {
      const stick = loadLog.scrollTop + loadLog.clientHeight >= loadLog.scrollHeight - 30;
      for (const row of d.log) { const line = el('div', undefined, row.level); line.append(el('span', row.time + ' ', 't'), document.createTextNode(`${row.level.padEnd(7)} ${row.message}`)); loadLog.append(line); }
      if (stick) loadLog.scrollTop = loadLog.scrollHeight;
    }
    loadSince = d.log_last;
  } catch (e) { $('#d-load-status').textContent = 'Немає зв’язку із сервером.'; }
}
$('#d-stop').addEventListener('click', async () => { await fetch('/api/load/stop', {method: 'POST'}); loadStatus(); });

// ---------- статистика пошуку ----------
async function loadSearch() {
  try {
    const d = (await (await fetch('/api/search-stats?limit=15')).json()).data;
    $('#sTotal').textContent = nf.format(d.total); $('#sFound').textContent = nf.format(d.found); $('#sEmpty').textContent = nf.format(d.empty);
    $('#sBad').textContent = nf.format(d.invalid + d.error); $('#sMs').textContent = d.avg_ms == null ? '—' : d.avg_ms;
    const body = $('#s-rows'); body.replaceChildren();
    if (!d.recent.length) { const tr = el('tr'); const td = el('td', 'Запитів ще не було. Спробуйте пошук у каталозі.', 'muted'); td.colSpan = 6; tr.append(td); body.append(tr); return; }
    for (const r of d.recent) {
      const tr = el('tr'); const badge = el('span', r.label, 'sbadge ' + r.status); const st = el('td'); st.append(badge);
      tr.append(el('td', new Date(r.time).toLocaleTimeString('uk-UA')), el('td', r.query), st,
        el('td', r.total == null ? '—' : nf.format(r.total)), el('td', String(r.ms)), el('td', r.engine));
      body.append(tr);
    }
  } catch (e) { /* сторінка оновиться наступним опитуванням */ }
}
$('#s-reset').addEventListener('click', async () => { await fetch('/api/search-stats/reset', {method: 'POST'}); loadSearch(); });

// ---------- журнал подій (потік SSE) ----------
const feed = $('#d-log'); const FEED_MAX = 60;
function startFeed() {
  const src = new EventSource('/api/logs/stream');
  src.onmessage = ev => {
    const batch = JSON.parse(ev.data);
    if (batch.reset) feed.replaceChildren();
    const stick = feed.scrollTop + feed.clientHeight >= feed.scrollHeight - 30;
    for (const r of batch.entries) {
      const row = el('div', undefined, r.level);
      const time = new Date(r.time).toLocaleTimeString('uk-UA');
      row.append(el('span', time + ' ', 't'), document.createTextNode(`${r.level.padEnd(7)} ${r.message}${r.ms != null ? ` · ${r.ms} мс` : ''}`));
      feed.append(row);
    }
    while (feed.childElementCount > FEED_MAX) feed.firstChild.remove();
    if (stick) feed.scrollTop = feed.scrollHeight;
  };
}

loadCluster(); loadCache(); loadStatus(); loadSearch(); startFeed();
setInterval(() => { if (!document.hidden) { loadCache(); loadStatus(); loadSearch(); } }, 2000);
setInterval(() => { if (!document.hidden) loadCluster(); }, 8000);
