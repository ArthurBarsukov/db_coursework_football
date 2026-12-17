"use strict";
const nf = new Intl.NumberFormat('uk-UA');
const stateNames = {closed: 'закрито (працює)', open: 'відкрито (вимкнено)', half_open: 'напівзакрито (пробує)'};

function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text !== undefined) e.textContent = text;
  if (cls) e.className = cls;
  return e;
}
function when(ts) { return ts ? new Date(typeof ts === 'number' ? ts * 1000 : ts).toLocaleTimeString('uk-UA') : '—'; }
function list(title, items) {
  const box = el('div');
  if (!items.length) return box;
  box.append(el('h4', title));
  const ul = el('ul');
  items.forEach(i => ul.append(el('li', i)));
  box.append(ul);
  return box;
}

function breakerBox(b) {
  const box = el('div', undefined, 'breaker');
  const head = el('div'); head.append('Circuit breaker: ', el('span', stateNames[b.state] || b.state, 'bstate ' + b.state));
  box.append(head,
    el('div', `Збоїв поспіль: ${b.consecutive_failures} з ${b.failure_threshold} · усього збоїв: ${nf.format(b.failures_total)}`),
    el('div', `Відкривався разів: ${b.opened_count} · запитів відхилено: ${nf.format(b.rejected_count)}`),
    el('div', b.last_error ? `Остання помилка: ${b.last_error} (${when(b.last_error_at)})` : 'Помилок ще не було'));
  if (b.state === 'open') box.append(el('div', `Наступна спроба через ${Math.ceil(b.retry_in_sec)} с`));
  return box;
}

function render(d) {
  const o = d.overall;
  $('#overall').className = 'overall ' + o.status;
  $('#overall-label').textContent = o.label;
  $('#overall-text').textContent = o.text;
  $('#checked').textContent = 'Перевірено ' + when(d.checked_at);
  const feats = $('#features'); feats.replaceChildren();
  d.features.forEach(f => {
    const c = el('div', undefined, 'feature ' + f.status);
    c.append(el('b', `${f.title}: ${f.label}`), el('span', f.text, 't'));
    feats.append(c);
  });
  const box = $('#components'); box.replaceChildren();
  d.components.forEach(c => {
    const card = el('article', undefined, 'hcard ' + c.status);
    const head = el('div', undefined, 'hhead'); head.append(el('h3', c.title), el('span', c.label, 'hbadge ' + c.status));
    card.append(head, el('p', c.summary));
    if (c.details.length) {
      const dl = el('dl');
      c.details.forEach(x => { dl.append(el('dt', x.label), el('dd', typeof x.value === 'number' ? nf.format(x.value) : String(x.value))); });
      card.append(dl);
    }
    if (c.nodes && c.nodes.length) {
      const ul = el('ul', undefined, 'nodes');
      c.nodes.forEach(n => { const li = el('li'); li.append(el('span', n.host), el('span', n.state, 'npill ' + n.state)); ul.append(li); });
      card.append(ul);
    }
    if (c.breaker) card.append(breakerBox(c.breaker));
    card.append(list('Що не працює через це', c.impact), list('Що працює далі', c.works));
    box.append(card);
  });
}
function $(s) { return document.querySelector(s); }

let busy = false;
async function refresh() {
  if (busy || document.hidden) return;
  busy = true;
  try {
    const r = await fetch('/api/health');
    const body = await r.json();
    if (body.status === 'success') render(body.data);
  } catch (e) {
    $('#overall').className = 'overall down';
    $('#overall-label').textContent = 'Сайт не відповідає';
    $('#overall-text').textContent = 'Веб-застосунок (fs-web) недоступний або перезапускається.';
  } finally { busy = false; }
}
refresh();
setInterval(refresh, 2000);
