"use strict";
const form = document.querySelector('#filters');
const runBtn = document.querySelector('#run');
const statusText = document.querySelector('#status');
const errorBox = document.querySelector('#error');
const warning = document.querySelector('#filter-error');
const resultBox = document.querySelector('#result');
const RESULT_VERSION = 4;
const number = new Intl.NumberFormat('uk-UA');
const money = new Intl.NumberFormat('uk-UA', {style: 'currency', currency: 'EUR', maximumFractionDigits: 0});
const fmtMoney = v => money.format(v);
const fmtNum = (v, d) => v == null ? '—' : v.toFixed(d);
const positions = {Attack: 'Нападник', Midfield: 'Півзахисник', Defender: 'Захисник', Goalkeeper: 'Воротар', Missing: 'Не вказано'};
const positionName = p => positions[p] ? `${p} · ${positions[p]}` : p;
let pollTimer = null;

function node(tag, text, cls) {
  const el = document.createElement(tag);
  if (text !== undefined) el.textContent = text;
  if (cls) el.className = cls;
  return el;
}
function addRow(body, cells, tag) {   // cells: [текст | {text, cls, strong}]
  const tr = node('tr');
  cells.forEach(c => {
    const td = node(tag || 'td');
    if (typeof c === 'object') { td.className = c.cls || ''; td.append(c.strong ? node('strong', c.text) : c.text); }
    else td.textContent = c;
    tr.append(td);
  });
  body.append(tr);
}
const num = text => ({text, cls: 'num'});
function setStatus(text, isError) {
  statusText.textContent = text;
  statusText.className = isError ? 'error' : '';
}
function showFieldError(message, field) {
  warning.textContent = message;
  warning.hidden = false;
  const el = field && form.elements.namedItem(field);
  if (el) { el.setAttribute('aria-invalid', 'true'); el.focus(); }
}
function clearFieldErrors() {
  warning.hidden = true;
  form.querySelectorAll('[aria-invalid]').forEach(el => el.removeAttribute('aria-invalid'));
}
function parseMoney(raw) {   // null — порожнє, NaN — некоректне
  const text = raw.trim().replace(/[\s ]/g, '').replace(',', '.');
  if (!text) return null;
  const value = Number(text);
  return Number.isFinite(value) && value >= 0 ? value : NaN;
}
function validate() {
  const lo = parseMoney(form.min_value.value), hi = parseMoney(form.max_value.value);
  if (Number.isNaN(lo)) return ['Нижня межа має бути невід’ємним числом, наприклад 0.', 'min_value'];
  if (Number.isNaN(hi)) return ['Верхня межа має бути невід’ємним числом, наприклад 1000000.', 'max_value'];
  if (lo !== null && hi !== null && lo > hi) return ['Нижня межа не може бути більшою за верхню.', 'min_value'];
  return null;
}
function describe(p) {
  const where = p.country || 'усі країни';
  const lo = p.min_value, hi = p.max_value;
  let range = 'будь-яка вартість';
  if (lo != null && hi != null) range = `${fmtMoney(lo)} – ${fmtMoney(hi)}`;
  else if (lo != null) range = `від ${fmtMoney(lo)}`;
  else if (hi != null) range = `до ${fmtMoney(hi)}`;
  return `${where} · ${range}`;
}

function showPartial(data) {
  const box = document.querySelector('#partial');
  const lost = data.unavailable_shards || [];
  box.textContent = lost.length
    ? `Шарди недоступні й пропущені: ${lost.join(', ')}. Підсумки враховують лише решту шардів, тому гравців менше, ніж у повній базі.`
    : '';
  box.hidden = !lost.length;
}

function renderResult(data) {
  showPartial(data);
  const total = data.final.reduce((s, r) => s + r.players, 0);
  document.querySelector('#mPlayers').textContent = number.format(total);
  document.querySelector('#mDuration').textContent = data.duration_sec.toFixed(2) + ' с';
  document.querySelector('#mShards').textContent = data.shards.length;
  document.querySelector('#mRunAt').textContent = data.run_at.replace('T', ' ');
  setStatus(total
    ? `${describe(data.params)} · знайдено ${number.format(total)} гравців.`
    : `${describe(data.params)} · гравців не знайдено. Змініть країну або межі вартості.`);

  const finalBody = document.querySelector('#finalBody'), finalFoot = document.querySelector('#finalFoot');
  finalBody.replaceChildren(); finalFoot.replaceChildren();
  let goals = 0, matches = 0;
  data.final.forEach(r => {
    goals += r.goals; matches += r.matches;
    addRow(finalBody, [{text: positionName(r.position), strong: true}, num(number.format(r.players)),
      num(number.format(r.goals)), num(number.format(r.matches)),
      num(fmtNum(r.goals_per_match, 3)), num(fmtNum(r.avg_score, 3))]);
  });
  if (data.final.length) addRow(finalFoot, ['Разом', num(number.format(total)), num(number.format(goals)),
    num(number.format(matches)), num(matches ? (goals / matches).toFixed(3) : '—'), num('')]);

  const shards = document.querySelector('#shardBody');
  shards.replaceChildren();
  data.shards.forEach(sh => {
    const pct = total ? sh.docs / total * 100 : 0;
    const tr = node('tr');
    tr.append(node('td', sh.name), node('td', number.format(sh.docs), 'num'));
    const share = node('td', pct.toFixed(2) + '%', 'num');
    const bar = node('span', '', 'bar'); bar.style.width = Math.max(pct * 1.2, 2) + 'px';
    share.append(bar); tr.append(share); shards.append(tr);
  });

  const names = data.shards.map(s => s.name);
  const head = document.querySelector('#pivotHead'); head.replaceChildren();
  const hr = node('tr'); ['Позиція', ...names, 'Разом'].forEach((t, i) => hr.append(node('th', t, i ? 'num' : ''))); head.append(hr);
  const grid = {};
  data.partials.forEach(p => { (grid[p.position] = grid[p.position] || {})[p.shard] = p.players; });
  const body = document.querySelector('#pivotBody'); body.replaceChildren();
  data.final.forEach(r => addRow(body, [positionName(r.position),
    ...names.map(n => num(number.format((grid[r.position] || {})[n] || 0))), num(number.format(r.players))]));
  resultBox.hidden = false;
}

async function loadResult() {
  const resp = await fetch('/api/spark/result');
  if (!resp.ok) return false;
  const data = await resp.json();
  if (data.version !== RESULT_VERSION) {
    resultBox.hidden = true;
    setStatus('Збережений результат має старий формат. Оберіть країну й діапазон та запустіть запит.');
    return false;
  }
  renderResult(data);
  return true;
}
function stopPolling() { if (pollTimer) { clearInterval(pollTimer); pollTimer = null; } }

async function poll() {
  let st;
  try { st = await (await fetch('/api/spark/status')).json(); }
  catch (e) { setStatus('Немає зв’язку із сервером.', true); return; }
  if (st.status === 'running') {
    const elapsed = Math.max(0, Math.round(st.now - st.started_at));
    setStatus(`Spark виконує запит… ${elapsed} с`);
    runBtn.disabled = true;
    return;
  }
  stopPolling(); runBtn.disabled = false;
  if (st.status === 'error') {
    setStatus('Помилка виконання Spark.', true);
    errorBox.textContent = st.error || ''; errorBox.hidden = false;
  } else if (st.status === 'done' || st.has_result) {
    errorBox.hidden = true;
    await loadResult();
  } else {
    setStatus('Результату ще немає. Оберіть країну й діапазон вартості та запустіть запит.');
  }
}
function startPolling() { stopPolling(); poll(); pollTimer = setInterval(poll, 1000); }

async function loadCountries() {
  try {
    const data = await (await fetch('/api/spark/countries')).json();
    const list = document.querySelector('#countries');
    data.countries.forEach(c => { const o = document.createElement('option'); o.value = c; list.append(o); });
    if (!data.available) document.querySelector('#countriesHint').textContent =
      'Список країн тимчасово недоступний (MongoDB не відповідає). Введіть назву англійською вручну.';
  } catch (e) { /* підказки не критичні */ }
}

form.addEventListener('submit', async event => {
  event.preventDefault();
  clearFieldErrors();
  const problem = validate();
  if (problem) { showFieldError(...problem); return; }
  runBtn.disabled = true; errorBox.hidden = true; setStatus('Запуск…');
  try {
    const resp = await fetch('/api/spark/run', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(Object.fromEntries(new FormData(form))),
    });
    if (resp.status === 400) {
      const data = await resp.json(); runBtn.disabled = false; setStatus('Перевірте параметри запиту.', true);
      showFieldError(data.message, data.field); return;
    }
  } catch (e) { setStatus('Не вдалося запустити завдання.', true); runBtn.disabled = false; return; }
  startPolling();
});
form.addEventListener('reset', clearFieldErrors);
loadCountries();
poll();   // стан при відкритті сторінки
