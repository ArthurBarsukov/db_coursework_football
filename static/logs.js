"use strict";
const byId = id => document.getElementById(id);
const query = byId("query"), filter = byId("filter"), threshold = byId("threshold");
const connection = byId("connection"), feedback = byId("feedback");
let entries = [], frozen = null, currentLevel, saving = false, scheduled = false;

function draw() {
  scheduled = false;
  const source = frozen ?? entries;
  const term = query.value.trim().toLowerCase();
  const body = document.createDocumentFragment();
  let matches = 0;
  for (const event of source) {
    if (filter.value && filter.value !== event.level) continue;
    const date = new Date(event.time);
    const time = date.toLocaleTimeString("uk-UA") + "." + event.time.slice(20, 23);
    const values = [time, event.level, event.message, event.status ?? "—", event.ms ?? "—"];
    if (!values.join(" ").toLowerCase().includes(term)) continue;
    const row = document.createElement("tr");
    row.title = date.toLocaleString("uk-UA");
    values.forEach((value, i) => {
      const cell = row.insertCell();
      if (i === 1) {
        const tag = document.createElement("span");
        tag.className = "level " + event.level;
        tag.textContent = value;
        cell.append(tag);
      } else cell.textContent = value;
    });
    body.append(row);
    matches++;
  }
  byId("events").replaceChildren(body);
  byId("count").textContent = "Показано " + matches + " із " + source.length;
  byId("empty").hidden = matches > 0;
  byId("empty").textContent = source.length ? "За цими умовами подій немає." : "Очікуємо на події…";
}

function refresh() {
  if (!scheduled) {
    scheduled = true;
    setTimeout(draw, 100);
  }
}

query.oninput = filter.onchange = refresh;
byId("pause").onclick = () => {
  frozen = frozen ? null : entries;
  byId("pause").textContent = frozen ? "Продовжити" : "Призупинити";
  refresh();
};

const stream = new EventSource("/api/logs/stream");
stream.onmessage = ({data}) => {
  const batch = JSON.parse(data);
  connection.textContent = "Підключено";
  connection.classList.add("live");
  currentLevel = batch.level;
  if (!saving) {
    threshold.value = currentLevel;
    threshold.disabled = false;
  }
  entries = batch.entries.reverse().concat(batch.reset ? [] : entries).slice(0, batch.capacity);
  if (!frozen) refresh();
};
stream.onerror = () => {
  connection.textContent = "Повторне підключення…";
  connection.classList.remove("live");
  threshold.disabled = true;
};

threshold.onchange = async () => {
  saving = threshold.disabled = true;
  feedback.hidden = true;
  try {
    const response = await fetch("/api/logs/level", {
      method: "POST", headers: {"Content-Type":"application/json"},
      body: JSON.stringify({level:threshold.value})
    });
    if (!response.ok) throw new Error();
  } catch {
    threshold.value = currentLevel;
    feedback.hidden = false;
    feedback.textContent = "Не вдалося змінити поріг. Повторіть спробу.";
  } finally {
    saving = false;
    threshold.disabled = stream.readyState !== EventSource.OPEN;
  }
};
