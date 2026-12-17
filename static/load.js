"use strict";
const $ = s => document.querySelector(s);
const nf = new Intl.NumberFormat('uk-UA');
const W = {min: 10, max: 5000}, R = {min: 1, max: 500};

// Повзунок логарифмічний: на малих швидкостях точніше, на великих грубіше.
const fromSlider = (v, lim) => Math.round(Math.exp(Math.log(lim.min) + (Math.log(lim.max) - Math.log(lim.min)) * v / 1000));
const toSlider = (rate, lim) => Math.round(1000 * (Math.log(rate) - Math.log(lim.min)) / (Math.log(lim.max) - Math.log(lim.min)));
const nice = (n, lim) => { const step = n >= 1000 ? 100 : n >= 100 ? 10 : n >= 20 ? 5 : 1; return Math.min(lim.max, Math.max(lim.min, Math.round(n / step) * step)); };

const state = {write: false, read: false, lastLog: 0};
const logEl = $('#load-log'), statusLine = $('#status-line');

async function api(url, body) {
  try {
    const r = await fetch(url, body === undefined ? {} : {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
    return {ok: r.ok, data: await r.json()};
  } catch (e) { return {ok: false, data: {message: 'Немає зв’язку із сервером.'}}; }
}
function say(text, error) { statusLine.textContent = text || ''; statusLine.className = 'status-line' + (error ? ' error' : ''); }

function bindRate(kind, lim) {
  const slider = $(`#${kind}-slider`), input = $(`#${kind}-rate`);
  let timer = null;
  const push = () => { if (state[kind]) { clearTimeout(timer); timer = setTimeout(() => send(kind, true), 300); } };
  slider.addEventListener('input', () => { input.value = nice(fromSlider(+slider.value, lim), lim); push(); });
  input.addEventListener('change', () => { const v = Math.min(lim.max, Math.max(lim.min, +input.value || lim.min)); input.value = v; slider.value = toSlider(v, lim); push(); });
  input.value = kind === 'write' ? 200 : 20; slider.value = toSlider(+input.value, lim);
}
async function send(kind, running) {
  const body = {running, rate: +$(`#${kind}-rate`).value};
  if (kind === 'write') body.write_concern = $('#write-concern').value;
  const r = await api(`/api/load/${kind}`, body);
  if (!r.ok) { say(r.data.message || 'Не вдалося виконати дію.', true); await poll(); return; }
  say(''); render(r.data.data, true);
}
$('#write-btn').addEventListener('click', () => send('write', !state.write));
$('#read-btn').addEventListener('click', () => send('read', !state.read));
$('#flush-cache').addEventListener('click', async () => {
  const r = await api('/api/cache', {clear: true});
  say(r.ok ? 'Кеш Redis очищено.' : (r.data.message || 'Не вдалося очистити кеш.'), !r.ok);
});
$('#clear-btn').addEventListener('click', async () => {
  if (!confirm('Видалити всі звіти з колекції scouting_reports? Каталог гравців не зміниться.')) return;
  const r = await api('/api/load/clear', {});
  if (!r.ok) { say(r.data.message || 'Не вдалося очистити колекцію.', true); return; }
  state.lastLog = 0; logEl.replaceChildren(); say('Колекцію очищено, лічильники скинуто.'); render(r.data.data, true);
});

function setBtn(btn, on) { btn.textContent = on ? 'Зупинити' : 'Запустити'; btn.classList.toggle('on', on); }
function render(d, fromPost) {
  const w = d.write, r = d.read, tl = d.timeline, last = tl.length ? tl[tl.length - 1] : null;
  state.write = w.running; state.read = r.running;
  setBtn($('#write-btn'), w.running); setBtn($('#read-btn'), r.running);
  $('#write-concern').disabled = w.running;
  $('#clear-btn').disabled = w.running || r.running;
  $('#tWriteNow').textContent = nf.format(last ? last.write : 0);
  $('#tGenerated').textContent = nf.format(w.generated);
  $('#tSaved').textContent = nf.format(w.saved);
  $('#tCount').textContent = d.in_collection == null ? '—' : nf.format(d.in_collection);
  $('#tQueue').textContent = `${w.queue} / ${w.queue_limit}`;
  $('#tDropped').textContent = nf.format(w.failed + w.dropped_docs);
  $('#tReadNow').textContent = nf.format(last ? last.read : 0);
  $('#tLat').textContent = r.avg_ms == null ? '— / —' : `${Math.round(r.avg_ms)} / ${Math.round(r.p95_ms)}`;
  $('#tRepeat').textContent = r.repeat_pct == null ? '—' : `${Math.round(r.repeat_pct)} %`;
  $('#tReadErr').textContent = nf.format(r.errors + r.dropped);
  $('#tWriteErr').textContent = nf.format(w.retry.pending_docs);
  $('#tRecovered').textContent = nf.format(w.retry.recovered_docs);
  $('#tOldest').textContent = w.retry.oldest_wait_sec == null ? '—' : w.retry.oldest_wait_sec;
  $('#tHold').textContent = w.backpressure.wait_sec;
  $('#tCache').textContent = r.cache_hit_pct == null ? '—' : `${r.cache_hit_pct} %`;
  $('#tDropped').parentElement.classList.toggle('bad', w.failed + w.dropped_docs > 0);
  $('#tReadErr').parentElement.classList.toggle('bad', r.errors + r.dropped > 0);
  $('#tWriteErr').parentElement.classList.toggle('warn', w.retry.pending_docs > 0);
  $('#tHold').parentElement.classList.toggle('warn', w.backpressure.events > 0);
  $('#tLat').parentElement.classList.toggle('bad', r.p95_ms != null && r.p95_ms > 100);
  $('#updated').textContent = 'Оновлено ' + new Date().toLocaleTimeString('uk-UA');
  drawChart($('#chart'), {alignRight: true, minPoints: 60, xLeft: `−${Math.max(tl.length, 1)} с`, xRight: 'зараз',
    threshold: 100, thresholdAxis: 'right', unitRight: '', series: [
      {values: tl.map(e => e.write), color: '#2f7d5a'},
      {values: tl.map(e => e.read), color: '#2f6fb0'},
      {values: tl.map(e => e.p95), color: '#c0392b', axis: 'right'}]});
  // Відповіді на POST містять увесь лог від початку: рядки додає лише щосекундне опитування, щоб не було дублів.
  if (!fromPost && d.log.length) {
    const stick = logEl.scrollTop + logEl.clientHeight >= logEl.scrollHeight - 30;
    for (const row of d.log) {
      const line = document.createElement('div'); line.className = row.level;
      const t = document.createElement('span'); t.className = 't'; t.textContent = row.time + ' ';
      line.append(t, document.createTextNode(`${row.level.padEnd(7)} ${row.message}`)); logEl.append(line);
    }
    if (stick) logEl.scrollTop = logEl.scrollHeight;
  }
  if (!fromPost) state.lastLog = d.log_last;
}
async function poll() {
  const r = await api(`/api/load/status?since=${state.lastLog}`);
  if (r.ok) { render(r.data.data); } else { say(r.data.message || 'Немає зв’язку із сервером.', true); }
}
bindRate('write', W); bindRate('read', R);
poll();
setInterval(() => { if (!document.hidden) poll(); }, 1000);
