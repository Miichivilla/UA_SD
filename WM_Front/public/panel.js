// Panel de WaterManagement (Release 2). Toda la información se pide a API_Central (API REST).
const API = (window.API_CENTRAL || "").replace(/\/+$/, "");

const BADGE = {
  AVAILABLE: "AVAILABLE / Disponible",
  WATERING: "WATERING / Regando",
  LEAK: "LEAK / Fuga",
  OUT_OF_SERVICE: "OUT_OF_SERVICE / Fuera de servicio",
  DISCONNECTED: "DISCONNECTED / Desconectada",
};
const REASON = {
  TIEMPO: "TIEMPO / Tiempo cumplido", MANUAL_WS: "MANUAL_WS / Finalizado en la WS", FUGA: "FUGA / Fuga / avería",
  BLOQUEO: "BLOQUEO / Bloqueada por Central", MONITOR: "MONITOR / Monitor caído", CENTRAL: "CENTRAL / Parada por Central",
  INTERRUMPIDO: "INTERRUMPIDO / Engine interrumpido", FO: "FO / Finalizado por el operario",
};

const $ = (id) => document.getElementById(id);
const cards = {};
const hhmmss = (ts) => (ts ? new Date(ts * 1000).toLocaleTimeString() : "—");

// ------------------------------------------------------------------ órdenes (API REST de API_Central)
const ORDERS = {
  start: { name: "Iniciar riego", method: "POST", path: (ws) => `/api/ws/${ws}/watering`, body: (d) => ({ duration: d }) },
  block: { name: "Bloquear", method: "PUT", path: (ws) => `/api/ws/${ws}`, body: () => ({ blocked: true }) },
  activate: { name: "Activar", method: "PUT", path: (ws) => `/api/ws/${ws}`, body: () => ({ blocked: false }) },
  revoke: { name: "Restaurar claves", method: "DELETE", path: (ws) => `/api/ws/${ws}/key`, body: () => null },
};

async function sendCmd(action, ws, duration) {
  const o = ORDERS[action];
  if (action === "revoke" &&
      !confirm(`¿Restaurar (revocar) las claves de ${ws}? Quedará fuera de servicio hasta que se reautentique.`)) return;
  try {
    const body = o.body(Number(duration) || 30);
    const r = await fetch(API + o.path(encodeURIComponent(ws)), {
      method: o.method,
      headers: body ? { "Content-Type": "application/json" } : {},
      body: body ? JSON.stringify(body) : undefined,
    });
    if (r.ok) toast(`Orden enviada: ${o.name} · ${ws === "ALL" ? "todas las WS" : ws}`);
    else {
      const d = await r.json().catch(() => ({}));
      toast(`La orden no se pudo enviar: ${d.error || r.status}`);
    }
  } catch {
    toast("Imposible conectar con API_Central");
  }
}

document.addEventListener("click", (e) => {
  const b = e.target.closest("button[data-action]");
  if (!b) return;
  const ws = b.dataset.ws;
  const dur = ws === "ALL" ? $("dur-all").value : cards[ws]?.dur.value;
  sendCmd(b.dataset.action, ws, dur);
});

let toastTimer;
function toast(text) {
  const t = $("toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => t.classList.remove("show"), 2600);
}

// utilidades DOM (textContent: los textos de la Central se muestran tal cual, sin interpretar HTML)
function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = text;
  return e;
}

function stat() {
  const box = el("div", "stat");
  const label = el("small");
  const value = el("b");
  box.append(label, value);
  return { box, label, value };
}

function button(cls, text, action, ws) {
  const b = el("button", `btn sm ${cls}`, text);
  b.dataset.action = action;
  b.dataset.ws = ws;
  return b;
}

function fillRows(tbody, rows, cols, emptyText) {
  tbody.innerHTML = "";
  if (!rows.length) {
    const tr = el("tr");
    const td = el("td", "muted", emptyText);
    td.colSpan = cols;
    tr.append(td);
    tbody.append(tr);
    return;
  }
  for (const cells of rows) {
    const tr = el("tr");
    for (const [cls, text] of cells) tr.append(el("td", cls, text));
    tbody.append(tr);
  }
}

// ------------------------------------------------------------------ tarjetas de las WS
function createCard(id) {
  const root = el("article", "card");
  const head = el("div", "card-head");
  head.append(el("div", "card-id", id));
  const badge = el("div", "badge");
  head.append(badge);

  const location = el("div", "location");
  const supplied = el("div", "supplied");
  const reason = el("div", "reason");
  const stats = el("div", "stats");
  const s = [stat(), stat(), stat()];
  stats.append(...s.map((x) => x.box));
  const progress = el("div", "progress");
  const bar = el("div");
  progress.append(bar);
  const sec = el("div", "security");            // registro, activación, token, clave
  const weather = el("div", "weather");

  const actions = el("div", "actions");
  const dur = el("input");
  dur.type = "number";
  dur.min = "1";
  dur.value = "30";
  dur.title = "Duración del riego (s)";
  actions.append(dur,
    button("start", "▶ Regar", "start", id),
    button("block", "■ Bloquear", "block", id),
    button("activate", "✔ Activar", "activate", id),
    button("revoke", "🔑 Restaurar claves", "revoke", id));

  root.append(head, location, supplied, reason, stats, progress, sec, weather, actions);
  return { root, badge, location, supplied, reason, s, progress, bar, dur, sec, weather };
}

function setStat(st, label, value, unit = "") {
  st.label.textContent = label;
  st.value.textContent = value;
  if (unit) st.value.append(el("span", "unit", ` ${unit}`));
  st.value.title = `${value} ${unit}`.trim();
}

function secLine(label, value, cls) {
  const row = el("div", `sec-row ${cls || ""}`);
  row.append(el("span", "sec-label", label), el("span", "sec-value", value));
  return row;
}

function updateCard(c, w, st = {}) {
  c.root.className = `card ${w.state}`;
  c.badge.textContent = w.label === "Paused" ? "PAUSED / Parado" : (BADGE[w.state] || w.label);
  c.location.textContent = w.location || "—";

  const watering = w.state === "WATERING";
  c.supplied.hidden = !watering;
  c.progress.hidden = !watering;
  const reasonText = w.state === "LEAK" ? w.reason : w.detail;
  c.reason.hidden = !reasonText;
  c.reason.textContent = reasonText || "";

  if (watering) {
    c.supplied.innerHTML = "";
    c.supplied.append("Agua suministrada total: ", el("b", "", `${(w.total + w.volume).toFixed(2)} L`));
    setStat(c.s[0], "Caudal", w.flow.toFixed(1), "L/min");
    setStat(c.s[1], "Volumen", w.volume.toFixed(2), "L");
    setStat(c.s[2], "Operario", w.op || "?");
    const pct = w.duration ? Math.min(100, (100 * w.elapsed) / w.duration) : 0;
    c.bar.style.width = `${pct}%`;
    c.progress.title = `${w.elapsed}/${w.duration} s`;
  } else {
    setStat(c.s[0], "Agua total", w.total.toFixed(2), "L");
    setStat(c.s[1], "Estado monitor", w.health || "—");
    setStat(c.s[2], "Bloqueo", w.blocked ? "sí" : "no");
    c.bar.style.width = "0";
  }

  // Seguridad: registro (WM_Registry), activación (autenticación + clave) y token
  const tokenOk = w.token_exp && w.token_exp * 1000 > Date.now();
  c.sec.innerHTML = "";
  c.sec.append(
    secLine("Registro", w.registered === false ? "dada de baja" : (w.registered ? "registrada" : "¿?"),
      w.registered === false ? "bad" : ""),
    secLine("Activación", w.revoked ? "claves revocadas" : (w.authenticated ? "autenticada" : "sin autenticar"),
      w.revoked || !w.authenticated ? "bad" : ""),
    secLine("Token", w.token_exp ? `${tokenOk ? "válido hasta" : "caducado"} ${hhmmss(w.token_exp)}` : "—",
      tokenOk ? "" : "warn"),
    secLine("Clave", w.key_fp ? `huella ${w.key_fp}` : "—", w.crypto_error ? "bad" : ""),
  );
  if (w.ip) c.sec.append(secLine("IP monitor", w.ip));

  // Clima (WM_W -> API_Central): siempre visible, y si no hay datos se explica por qué
  const wt = w.weather;
  c.weather.hidden = false;
  if (wt && !wt.error) {
    const temp = wt.temp !== null && wt.temp !== undefined ? `${Number(wt.temp).toFixed(1)} ºC` : "—";
    c.weather.textContent = `☁ ${wt.city}: ${temp} · ${wt.desc || ""}${wt.alert ? ` · ALERTA: ${wt.reason}` : ""}`;
    c.weather.className = `weather ${wt.alert ? "alert" : ""}`;
  } else if (wt) {
    c.weather.textContent = `☁ ${wt.city}: ${wt.error}`;
    c.weather.className = "weather warn";
  } else {
    c.weather.textContent = st.wm_w
      ? "☁ Sin datos de clima: asigna una ciudad a esta WS en WM_W (opción 2 o ciudades.txt)"
      : "☁ Clima no disponible: WM_W no está informando a API_Central";
    c.weather.className = "weather muted";
  }
}

function renderCards(list, st = {}) {
  const grid = $("grid");
  $("empty").hidden = list.length > 0;
  const seen = new Set();
  for (const w of list) {
    seen.add(w.id);
    if (!cards[w.id]) {
      cards[w.id] = createCard(w.id);
      grid.append(cards[w.id].root);
    }
    updateCard(cards[w.id], w, st);
  }
  for (const id of Object.keys(cards)) {
    if (!seen.has(id)) {
      cards[id].root.remove();
      delete cards[id];
    }
  }
}

// ------------------------------------------------------------------ servicios, alertas y tablas
function chip(name, ok, title) {
  const c = el("span", `chip ${ok === true ? "ok" : ok === false ? "bad" : "unk"}`);
  c.append(el("span", "dot"), document.createTextNode(` ${name}: ${ok === true ? "OK" : ok === false ? "caído" : "…"}`));
  if (title) c.title = title;
  return c;
}

function renderServices(st, apiOk) {
  const box = $("services");
  box.innerHTML = "";
  box.append(
    chip("API_Central", apiOk),
    chip("WM_Central", apiOk ? st.central : null),
    chip("Kafka", apiOk ? st.kafka : null),
    chip("WM_Registry", st.registry, st.registry_msg),
    chip("WM_W", st.wm_w),
    chip("OpenWeather", st.openweather, st.openweather_msg),
  );
}

function renderAlerts(state, apiOk) {
  const msgs = [];
  const st = state.status || {};
  if (!apiOk) msgs.push(["red", "Imposible conectar con API_Central."]);
  else if (!st.central) msgs.push(["red", "Imposible conectar con WM_Central. Se muestran los últimos datos recibidos."]);
  if (apiOk && st.central) {
    if (st.registry === false) msgs.push(["red", `WM_Registry no responde. ${st.registry_msg || ""}`]);
    if (st.wm_w === false) msgs.push(["red", "WM_W no disponible: sin informes meteorológicos."]);
    if (st.openweather === false) msgs.push(["red", st.openweather_msg || "Imposible acceder al clima. Conexión con OpenWeather no disponible."]);
  }
  for (const w of state.ws || []) {
    if (w.crypto_error) msgs.push(["red", w.crypto_error]);
    else if (w.state === "LEAK") msgs.push(["red", `Fuga/avería en ${w.id}: ${w.reason}`]);
    else if (w.weather_alert) msgs.push(["orange", `Alerta climática en ${w.id} (${w.weather?.city || "?"}: ${w.weather?.reason || ""}). ${w.detail}`]);
    else if (w.revoked) msgs.push(["orange", `WS ${w.id} no disponible. WS fuera de servicio (claves revocadas).`]);
    else if (w.state === "OUT_OF_SERVICE") msgs.push(["orange", `WS ${w.id} no disponible. WS fuera de servicio. ${w.detail || ""}`]);
    if (w.weather?.error) msgs.push(["orange", `WM_W · ${w.id}: ${w.weather.error}`]);
  }
  $("alerts-box").hidden = msgs.length === 0;
  const ul = $("alerts");
  ul.innerHTML = "";
  for (const [col, text] of msgs) ul.append(el("li", col, text));
}

function renderEvents(list) {
  const ul = $("events");
  const prev = ul.scrollTop;
  const atTop = prev < 10;
  ul.innerHTML = "";
  for (const ev of list.slice().reverse()) {          // el más reciente arriba
    const li = el("li", ev.col || "");
    li.append(el("span", "ts", ev.ts), document.createTextNode(ev.msg));
    ul.append(li);
  }
  ul.scrollTop = atTop ? 0 : prev;
}

function renderWaterings(list) {
  fillRows($("waterings"), list.map((r) => [
    ["", r.ts ? new Date(r.ts * 1000).toLocaleTimeString() : ""], ["", r.ws], ["", r.op || "?"],
    [`st-${r.state}`, r.state], ["", Number(r.volume || 0).toFixed(2)], ["", REASON[r.reason] || r.reason || ""],
  ]), 6, "Sin riegos todavía");
}

function renderOperators(list) {
  fillRows($("operators"), list.map((o) => [
    ["", o.id], ["", o.ip || "—"],
    [o.watering ? "st-ACTIVE" : "", o.watering ? `Regando en ${o.watering}` : (o.active ? "Activo" : "Inactivo")],
    ["", o.last ? new Date(o.last * 1000).toLocaleString() : "—"],
  ]), 4, "Sin operarios todavía");
}

function renderWeather(list) {
  fillRows($("weather"), list.map((w) => [
    ["", w.ws], ["", w.city || "—"],
    ["", w.temp !== null && w.temp !== undefined ? `${Number(w.temp).toFixed(1)} ºC` : "—"],
    ["", w.error || w.desc || ""],
    [w.alert ? "st-INTERRUMPIDO" : "st-ACTIVE", w.alert ? `ALERTA: ${w.reason}` : "Adecuado"],
  ]), 5, "Sin datos de WM_W");
}

function renderAudit(list) {
  fillRows($("audit"), list.slice().reverse().map((a) => {
    const params = a.params && Object.keys(a.params).length
      ? " · " + Object.entries(a.params).map(([k, v]) => `${k}=${v}`).join(", ") : "";
    return [["", a.ts.replace("T", " ")], ["", a.who], ["", a.ip], ["aud-action", a.action], ["", (a.desc || "") + params]];
  }), 5, "Sin registros");
}

function setConn(ok, text) {
  $("conn").className = `conn ${ok ? "ok" : "bad"}`;
  $("conn-text").textContent = text;
}

// ------------------------------------------------------------------ bucle de refresco
const REFRESH_MS = 1000;
const FETCH_TIMEOUT_MS = 4000;
const MAX_FAILS = 3;          // fallos SEGUIDOS antes de mostrar "Sin conexión" (~3 s)

async function getJSON(url) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), FETCH_TIMEOUT_MS);
  try {
    const r = await fetch(url, { cache: "no-store", signal: ctrl.signal });
    if (!r.ok) throw new Error(r.status);
    return await r.json();
  } finally {
    clearTimeout(timer);
  }
}

let fails = 0;
let last = {};
async function refresh() {
  try {
    const state = await getJSON(`${API}/api/state`);
    last = state;
    fails = 0;
    const st = state.status || {};
    document.body.classList.toggle("stale", !st.central);
    setConn(st.central, st.central ? "WM_Central OK" : "WM_Central no disponible");
    renderServices(st, true);
    renderAlerts(state, true);
    renderCards(state.ws || [], st);
    renderEvents(state.events || []);
    renderWaterings(state.waterings || []);
    renderOperators(state.operators || []);
    renderWeather(state.weather || []);
    renderAudit(state.audit || []);
  } catch {
    // Un fallo suelto (p. ej. un 502 momentáneo del proxy de Railway) no significa
    // que API_Central esté caída: solo se avisa si falla varias veces seguidas.
    if (++fails >= MAX_FAILS) {
      setConn(false, "Sin conexión con API_Central");
      document.body.classList.add("stale");
      renderServices({}, false);
      renderAlerts(last, false);
    }
  } finally {
    setTimeout(refresh, REFRESH_MS);   // la siguiente petición no empieza hasta que acaba esta
  }
}

refresh();
