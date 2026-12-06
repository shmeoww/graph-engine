/* Веб-интерфейс Graph Engine: запросы, граф по узлам, транзакции 2PC, статус кластера.
   Без внешних библиотек. Все данные выводятся через textContent, поэтому
   значения свойств вершин не могут внедрить HTML. */
"use strict";

const SVG_NS = "http://www.w3.org/2000/svg";
const GRAPH_W = 900;
const GRAPH_H = 420;
const NODE_R = 22;

const EXAMPLES = [
  'MATCH (x:Person) RETURN x',
  'CREATE (anya:Person {name: "Аня", city: "Тула"})',
  'CREATE (gleb:Person {name: "Глеб", city: "Тула"})',
  'CREATE (anya)-[:FRIEND]->(gleb)',
  'MATCH (anya)-[:FRIEND]->(x) RETURN x',
  'MATCH (x:Person {city: "Тула"}) RETURN x',
  'MATCH (v {id: "anya"}) RETURN v',
];

const STATE_TEXT = {
  active: "открыта",
  preparing: "подготовка",
  committed: "зафиксирована",
  aborted: "отменена",
  in_doubt: "требует завершения",
};

const state = { graph: null, highlight: new Set(), selected: null, tx: null };

// ---------- вспомогательные функции ----------

const $ = (id) => document.getElementById(id);

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (key === "class") node.className = value;
    else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else node.setAttribute(key, value);
  }
  for (const child of children.flat()) {
    if (child === null || child === undefined) continue;
    node.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return node;
}

function svgEl(tag, attrs = {}, ...children) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else node.setAttribute(key, value);
  }
  for (const child of children.flat()) {
    if (child === null || child === undefined) continue;
    node.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return node;
}

const clear = (node) => node.replaceChildren();
const setHidden = (node, hidden) => node.classList.toggle("hidden", hidden);

let toastTimer = null;
function toast(message) {
  const box = $("toast");
  box.textContent = message;
  setHidden(box, false);
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => setHidden(box, true), 4000);
}

function formatDetail(detail) {
  if (!detail) return "";
  if (typeof detail === "string") return detail;
  if (Array.isArray(detail)) return detail.map((d) => d.msg || JSON.stringify(d)).join("; ");
  return JSON.stringify(detail);
}

async function api(method, path, body) {
  const options = { method, headers: {} };
  if (body !== undefined) {
    options.headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(path, options);
  } catch (error) {
    throw new Error("Координатор недоступен");
  }
  let data = null;
  try {
    data = await response.json();
  } catch (error) {
    /* пустой или не JSON-ответ */
  }
  if (!response.ok) {
    throw new Error(formatDetail(data && data.detail) || `Ошибка ${response.status}`);
  }
  return data;
}

function showError(box, message) {
  box.textContent = message || "";
  setHidden(box, !message);
}

// ---------- статус кластера ----------

function chip(title, ok, text, extra) {
  return el("div", { class: ok ? "chip" : "chip bad" },
    el("span", { class: "dot" }), el("strong", {}, title), el("span", {}, text), extra);
}

async function setNodeMode(index, offline) {
  try {
    await api("POST", `/cluster/${index}/mode`, { offline });
    toast(offline ? `Узел ${index}: имитация отказа включена` : `Узел ${index} восстановлен`);
  } catch (error) {
    toast(error.message);
  }
  await Promise.all([refreshCluster(), refreshGraph()]);
}

async function refreshCluster() {
  const box = $("cluster");
  try {
    const health = await api("GET", "/health");
    clear(box);
    box.append(chip("Координатор", true, "online"));
    health.nodes.forEach((node, i) => {
      const index = i + 1;
      const ok = node.status === "ok";
      const details = node.vertices === undefined ? null
        : el("small", {}, `вершин ${node.vertices} · рёбер ${node.edges} · ждут COMMIT ${node.pending_transactions}`);
      const toggle = el("button", {
        class: "secondary small",
        onclick: () => setNodeMode(index, ok),
      }, ok ? "Сломать" : "Починить");
      box.append(chip(`Узел ${index}`, ok, node.status === "ok" ? "ok" : node.status, [details, toggle]));
    });
  } catch (error) {
    clear(box);
    box.append(chip("Координатор", false, "недоступен"));
  }
}

// ---------- граф ----------

/* Раскладка вершин. Каждая вершина остаётся в области своего узла и занимает
   одну из ячеек сетки (нечётные ряды сдвинуты, чтобы вершины реже стояли на одной
   прямой). Расстановка по ячейкам подбирается методом имитации отжига: штрафуются
   рёбра, проходящие через чужие вершины, пересечения рёбер и длинные рёбра.
   Генератор случайных чисел с фиксированным зерном, поэтому один и тот же граф
   всегда рисуется одинаково. */

function makeRandom(seed) {
  // простой детерминированный генератор (mulberry32)
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function gridSlots(index, regionW, count) {
  // ячейки сетки в области узла с номером index (с нуля)
  const rows = count > 12 ? 4 : 3;
  const cols = Math.max(2, Math.ceil(count / rows) + 1);
  const x0 = index * regionW + NODE_R + 30;
  const width = regionW - 2 * (NODE_R + 30);
  const y0 = 56 + NODE_R + 14;
  const height = GRAPH_H - y0 - NODE_R - 24;
  const slots = [];
  for (let r = 0; r < rows; r++) {
    const shift = r % 2 ? 0.5 : 0;
    for (let c = 0; c < cols; c++) {
      if (shift && c === cols - 1) continue;  // сдвинутый ряд на одну ячейку короче
      slots.push({
        x: x0 + (width * (c + shift)) / (cols - 1),
        y: y0 + (height * r) / (rows - 1),
      });
    }
  }
  return slots;
}

function segmentsCross(a, b, c, d) {
  // пересекаются ли отрезки ab и cd (общие концы не считаются)
  const orient = (p, q, r) => Math.sign((q.x - p.x) * (r.y - p.y) - (q.y - p.y) * (r.x - p.x));
  return orient(a, b, c) * orient(a, b, d) < 0 && orient(c, d, a) * orient(c, d, b) < 0;
}

function distanceToSegment(v, a, b) {
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const t = Math.max(0, Math.min(1, ((v.x - a.x) * dx + (v.y - a.y) * dy) / (dx * dx + dy * dy || 1)));
  return Math.hypot(v.x - (a.x + t * dx), v.y - (a.y + t * dy));
}

function layoutCost(links, ids, pos) {
  let cost = 0;
  const mids = [];
  for (let i = 0; i < links.length; i++) {
    const a = pos.get(links[i].from_id);
    const b = pos.get(links[i].to_id);
    const length = Math.hypot(b.x - a.x, b.y - a.y);
    cost += length / 100;                                       // длинное ребро
    if (length < 150) cost += (150 - length) / 15;              // короткое: подпись не помещается
    mids[i] = { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 };
    for (const id of ids) {                                     // ребро через чужую вершину
      if (id === links[i].from_id || id === links[i].to_id) continue;
      if (distanceToSegment(pos.get(id), a, b) < NODE_R + 10) cost += 25;
    }
    for (let j = i + 1; j < links.length; j++) {                // пересечение рёбер
      if (segmentsCross(a, b, pos.get(links[j].from_id), pos.get(links[j].to_id))) cost += 3;
    }
  }
  for (let i = 0; i < mids.length; i++) {                       // подписи рёбер наезжают друг на друга
    for (let j = i + 1; j < mids.length; j++) {
      if (Math.abs(mids[i].x - mids[j].x) < 70 && Math.abs(mids[i].y - mids[j].y) < 18) cost += 6;
    }
  }
  return cost;
}

function layoutVertices(graph) {
  const regionW = GRAPH_W / graph.nodes.length;
  const slotsOf = new Map();    // номер узла -> ячейки его области
  const occupant = new Map();   // номер узла -> массив id вершин по ячейкам (null - пусто)
  const pos = new Map();

  // начальная расстановка: вершины по порядку в первые ячейки
  graph.nodes.forEach((node, i) => {
    const vertices = graph.vertices.filter((v) => v.node === node.index);
    const slots = gridSlots(i, regionW, vertices.length);
    slotsOf.set(node.index, slots);
    occupant.set(node.index, slots.map((_, j) => (vertices[j] ? vertices[j].id : null)));
    vertices.forEach((v, j) => pos.set(v.id, slots[j]));
  });

  const ids = [...pos.keys()];
  const links = graph.edges.filter((e) => e.from_id !== e.to_id && pos.has(e.from_id) && pos.has(e.to_id));
  const regions = graph.nodes.map((n) => n.index).filter((n) => occupant.get(n).some(Boolean));
  if (!links.length || !regions.length) return pos;

  // имитация отжига: обмен содержимым двух ячеек одной области
  const random = makeRandom(ids.length * 7919 + links.length);
  let cost = layoutCost(links, ids, pos);
  const steps = 3000;
  for (let step = 0; step < steps; step++) {
    const temperature = 4 * (1 - step / steps) + 0.02;
    const region = regions[Math.floor(random() * regions.length)];
    const cells = occupant.get(region);
    const slots = slotsOf.get(region);
    const a = Math.floor(random() * cells.length);
    const b = Math.floor(random() * cells.length);
    if (a === b || (!cells[a] && !cells[b])) continue;

    const swap = () => {
      [cells[a], cells[b]] = [cells[b], cells[a]];
      if (cells[a]) pos.set(cells[a], slots[a]);
      if (cells[b]) pos.set(cells[b], slots[b]);
    };
    swap();
    const next = layoutCost(links, ids, pos);
    if (next <= cost || random() < Math.exp((cost - next) / temperature)) {
      cost = next;
    } else {
      swap();  // изменение не принято, возвращаем как было
    }
  }
  return pos;
}

function edgePath(from, to, offset) {
  const dx = to.x - from.x;
  const dy = to.y - from.y;
  const length = Math.hypot(dx, dy) || 1;
  const ux = dx / length;
  const uy = dy / length;
  const start = { x: from.x + ux * NODE_R, y: from.y + uy * NODE_R };
  const end = { x: to.x - ux * (NODE_R + 5), y: to.y - uy * (NODE_R + 5) };
  const mid = { x: (start.x + end.x) / 2, y: (start.y + end.y) / 2 };
  const control = { x: mid.x - uy * offset, y: mid.y + ux * offset };
  const label = { x: (start.x + 2 * control.x + end.x) / 4, y: (start.y + 2 * control.y + end.y) / 4 };
  return {
    d: `M ${start.x} ${start.y} Q ${control.x} ${control.y} ${end.x} ${end.y}`,
    label,
  };
}

function renderGraph() {
  const svg = $("graph");
  const graph = state.graph;
  clear(svg);
  svg.setAttribute("viewBox", `0 0 ${GRAPH_W} ${GRAPH_H}`);
  if (!graph) return;

  svg.append(svgEl("defs", {},
    svgEl("marker", { id: "arrow", viewBox: "0 0 10 10", refX: "9", refY: "5", markerWidth: "7", markerHeight: "7", orient: "auto" },
      svgEl("path", { d: "M0 0L10 5L0 10z", fill: "currentColor" }))));

  const count = graph.nodes.length;
  const regionW = GRAPH_W / count;
  graph.nodes.forEach((node, i) => {
    const down = node.status !== "ok";
    svg.append(svgEl("rect", { class: down ? "region down" : "region", x: i * regionW + 6, y: 6, width: regionW - 12, height: GRAPH_H - 12, rx: 14 }));
    svg.append(svgEl("text", { class: "region-title", x: i * regionW + 20, y: 30 }, `Узел ${node.index}`));
    svg.append(svgEl("text", { class: down ? "region-sub bad" : "region-sub", x: i * regionW + 20, y: 48 },
      down ? "недоступен" : `вершин: ${graph.vertices.filter((v) => v.node === node.index).length}`));
  });

  const positions = layoutVertices(graph);
  const nodeOf = new Map(graph.vertices.map((v) => [v.id, v.node]));

  // рёбра; параллельные рёбра между одной парой вершин разводятся по кривизне
  const groups = new Map();
  for (const edge of graph.edges) {
    if (!positions.has(edge.from_id) || !positions.has(edge.to_id)) continue;
    const key = [edge.from_id, edge.to_id].sort().join("\u0000");
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(edge);
  }
  for (const [key, edges] of groups) {
    const [low] = key.split("\u0000");
    edges.forEach((edge, i) => {
      const from = positions.get(edge.from_id);
      const to = positions.get(edge.to_id);
      const cross = nodeOf.get(edge.from_id) !== nodeOf.get(edge.to_id);
      const cls = cross ? "edge cross" : "edge";
      if (edge.from_id === edge.to_id) {
        const r = NODE_R;
        svg.append(svgEl("path", { class: cls, "marker-end": "url(#arrow)",
          d: `M ${from.x - 8} ${from.y - r} C ${from.x - 40} ${from.y - r - 46}, ${from.x + 40} ${from.y - r - 46}, ${from.x + 8} ${from.y - r}` }));
        svg.append(svgEl("text", { class: "edge-label", x: from.x, y: from.y - r - 38 }, edge.type));
        return;
      }
      // кривизна считается от канонического направления, чтобы A->B и B->A не совпадали
      const canonical = edge.from_id === low;
      const shift = (i - (edges.length - 1) / 2) * 38 * (canonical ? 1 : -1);
      const path = edgePath(from, to, shift);
      svg.append(svgEl("path", { class: cls, d: path.d, "marker-end": "url(#arrow)" }));
      svg.append(svgEl("text", { class: "edge-label", x: path.label.x, y: path.label.y }, edge.type));
    });
  }

  // вершины
  for (const vertex of graph.vertices) {
    const pos = positions.get(vertex.id);
    const cls = ["vertex", `n${((vertex.node - 1) % 6) + 1}`];
    if (state.highlight.has(vertex.id)) cls.push("hl");
    if (state.selected === vertex.id) cls.push("selected");
    const label = vertex.id.length > 9 ? `${vertex.id.slice(0, 8)}…` : vertex.id;
    svg.append(svgEl("g", { class: cls.join(" "), transform: `translate(${pos.x} ${pos.y})`, onclick: () => selectVertex(vertex.id) },
      svgEl("title", {}, `${vertex.id} (${vertex.label})`),
      svgEl("circle", { r: NODE_R }),
      svgEl("text", {}, label)));
  }

  $("graph-info").textContent = `вершин: ${graph.vertices.length} · рёбер: ${graph.edges.length}`;
  const warning = $("graph-warning");
  if (graph.unreachable.length) {
    warning.textContent = `Недоступны узлы: ${graph.unreachable.join(", ")}. Показана только часть графа.`;
  }
  setHidden(warning, graph.unreachable.length === 0);
  renderDetails();
}

function renderDetails() {
  const box = $("vertex-details");
  const graph = state.graph;
  const vertex = graph && graph.vertices.find((v) => v.id === state.selected);
  clear(box);
  if (!vertex) {
    box.textContent = "Выберите вершину на графе, чтобы увидеть её свойства.";
    return;
  }
  const outgoing = graph.edges.filter((e) => e.from_id === vertex.id);
  box.append(
    el("div", {}, el("strong", {}, vertex.id), ` · тип ${vertex.label} · хранится на узле ${vertex.node}`),
    el("pre", {}, JSON.stringify(vertex.properties, null, 2)),
    el("div", { class: "muted" }, outgoing.length
      ? `Исходящие связи: ${outgoing.map((e) => `-[${e.type}]-> ${e.to_id}`).join(", ")}`
      : "Исходящих связей нет"));
}

function selectVertex(id) {
  state.selected = id;
  renderGraph();
}

async function refreshGraph() {
  try {
    state.graph = await api("GET", "/graph");
    renderGraph();
  } catch (error) {
    toast(error.message);
  }
}

// ---------- запросы ----------

function table(headers, rows) {
  return el("table", {},
    el("thead", {}, el("tr", {}, headers.map((h) => el("th", {}, h)))),
    el("tbody", {}, rows.map((row) => el("tr", {}, row.map((cell) => el("td", {}, cell))))));
}

function renderQueryResult(data) {
  const box = $("query-result");
  clear(box);
  const result = data.result;
  if (result.created === "vertex") {
    box.append(el("p", { class: "ok-text" }, `Создана вершина ${result.id} на узле ${result.node}`));
  } else if (result.created === "edge") {
    box.append(el("p", { class: "ok-text" }, `Создано ребро ${result.from_id} -[${result.type}]-> ${result.to_id} (узел ${result.node})`));
  } else if (result.vertices) {
    box.append(el("p", {}, `Найдено: ${result.count}`));
    if (result.vertices.length) {
      box.append(table(["id", "тип", "узел", "свойства"],
        result.vertices.map((v) => [v.id, v.label, v.node, JSON.stringify(v.properties)])));
    }
  }

  const trace = $("trace");
  clear(trace);
  trace.classList.remove("muted");
  trace.append(table(["где", "действие", "мс", "элементов"],
    data.trace.map((s) => [s.where, s.action, s.ms, s.count === undefined ? "" : s.count])));
}

async function runQuery() {
  const text = $("query").value.trim();
  if (!text) return;
  showError($("query-error"), "");
  try {
    const data = await api("POST", "/query", { query: text });
    state.highlight = new Set(data.result.vertices ? data.result.vertices.map((v) => v.id) : []);
    renderQueryResult(data);
  } catch (error) {
    // убираем результат и трассировку прошлого запроса, чтобы они не выглядели ответом на этот
    clear($("query-result"));
    const trace = $("trace");
    trace.textContent = "Запрос не выполнен, трассировки нет.";
    trace.classList.add("muted");
    state.highlight = new Set();
    showError($("query-error"), error.message);
  }
  await Promise.all([refreshGraph(), refreshCluster()]);
}

// ---------- транзакции ----------

function eventClass(event) {
  const detail = event.detail || "";
  switch (event.event) {
    case "PREPARE": return detail.startsWith("YES") ? "ok" : "bad";
    case "COMMIT": return detail === "done" ? "ok" : "bad";
    case "ROLLBACK": return detail === "done" || detail.startsWith("no data") ? "" : "bad";
    case "DECISION": return detail.startsWith("COMMIT") ? "ok" : "bad";
    case "RESULT": return detail === "committed" ? "ok" : detail === "in_doubt" ? "warn" : "bad";
    default: return "";
  }
}

function formatElapsed(ms) {
  return ms < 1000 ? `+${ms} мс` : `+${(ms / 1000).toFixed(1)} с`;
}

function renderTx() {
  const tx = state.tx;
  const active = tx && tx.state === "active";
  $("tx-id").textContent = tx ? tx.tx_id : "";
  const badge = $("tx-state");
  setHidden(badge, !tx);
  if (tx) {
    badge.textContent = STATE_TEXT[tx.state] || tx.state;
    badge.className = `badge ${tx.state}`;
  }
  $("tx-add").disabled = !active;
  $("tx-commit").disabled = !active || tx.operations.length === 0;
  $("tx-rollback").disabled = !active;
  setHidden($("tx-retry"), !(tx && tx.unresolved.length));
  $("tx-retry").textContent = tx && tx.unresolved.length
    ? `Повторить доставку (${tx.unresolved.join(", ")})` : "Повторить доставку";

  const reason = $("tx-reason");
  const note = tx && tx.reason ? `Причина отмены: ${tx.reason}`
    : tx && tx.state === "in_doubt" ? "Решение COMMIT принято, но не все узлы подтвердили применение." : "";
  reason.textContent = note;
  setHidden(reason, !note);

  const ops = $("tx-ops");
  clear(ops);
  if (tx) {
    tx.operations.forEach((op) => {
      const text = op.type === "create_vertex"
        ? `CREATE вершина ${op.vertex.id} (${op.vertex.label})`
        : `CREATE ребро ${op.edge.from_id} -[${op.edge.type}]-> ${op.edge.to_id}`;
      ops.append(el("li", {}, text));
    });
  }

  const journal = $("tx-journal");
  clear(journal);
  if (!tx) {
    journal.append(el("li", { class: "muted" }, "Начните транзакцию."));
    return;
  }
  tx.events.forEach((event) => {
    const parts = [event.event, event.node, event.detail].filter(Boolean).join("  ");
    journal.append(el("li", { class: eventClass(event) },
      el("span", { class: "t" }, formatElapsed(event.at_ms)), parts));
  });
}

async function refreshHistory() {
  try {
    const data = await api("GET", "/tx");
    const list = $("tx-history");
    clear(list);
    if (!data.transactions.length) {
      list.append(el("li", { class: "muted" }, "Пока пусто."));
      return;
    }
    data.transactions.forEach((item) => {
      list.append(el("li", {}, el("button", {
        onclick: async () => {
          try {
            state.tx = await api("GET", `/tx/${item.tx_id}`);
            renderTx();
          } catch (error) {
            toast(error.message);
          }
        },
      }, `${item.tx_id} · ${STATE_TEXT[item.state] || item.state} · операций: ${item.operations}`)));
    });
  } catch (error) {
    /* история необязательна */
  }
}

async function txAction(fn) {
  showError($("tx-error"), "");
  try {
    state.tx = await fn();
  } catch (error) {
    showError($("tx-error"), error.message);
  }
  renderTx();
  await Promise.all([refreshGraph(), refreshCluster(), refreshHistory()]);
}

function initTx() {
  $("tx-begin").addEventListener("click", () => txAction(() => api("POST", "/tx/begin")));
  $("tx-add").addEventListener("click", () => {
    const text = $("tx-query").value.trim();
    if (!text || !state.tx) return;
    txAction(() => api("POST", `/tx/${state.tx.tx_id}/query`, { query: text }));
  });
  $("tx-commit").addEventListener("click", () => txAction(() => api("POST", `/tx/${state.tx.tx_id}/commit`)));
  $("tx-rollback").addEventListener("click", () => txAction(() => api("POST", `/tx/${state.tx.tx_id}/rollback`)));
  $("tx-retry").addEventListener("click", () => txAction(() => api("POST", `/tx/${state.tx.tx_id}/retry`)));
}

// ---------- демо-данные ----------

let resetArmed = false;
let resetTimer = null;

async function resetDemo() {
  const button = $("demo-reset");
  if (!resetArmed) {
    // первое нажатие только «взводит» кнопку, чтобы не стереть данные случайно
    resetArmed = true;
    button.textContent = "Точно сбросить?";
    resetTimer = setTimeout(() => {
      resetArmed = false;
      button.textContent = "Сбросить демо";
    }, 4000);
    return;
  }
  clearTimeout(resetTimer);
  resetArmed = false;
  button.textContent = "Сбросить демо";
  button.disabled = true;
  try {
    const data = await api("POST", "/demo/reset");
    toast(`Демо загружено: вершин ${data.vertices}, рёбер ${data.edges}`);
    state.tx = null;
    state.selected = null;
    state.highlight = new Set();
    clear($("query-result"));
    renderTx();
  } catch (error) {
    toast(error.message);
  }
  button.disabled = false;
  await Promise.all([refreshGraph(), refreshCluster(), refreshHistory()]);
}

// ---------- запуск ----------

function init() {
  const examples = $("examples");
  EXAMPLES.forEach((text) => {
    examples.append(el("button", { title: text, onclick: () => { $("query").value = text; } }, text));
  });
  $("run").addEventListener("click", runQuery);
  $("query").addEventListener("keydown", (event) => {
    if (event.key === "Enter" && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      runQuery();
    }
  });
  $("graph-refresh").addEventListener("click", refreshGraph);
  $("demo-reset").addEventListener("click", resetDemo);
  initTx();
  renderTx();
  refreshCluster();
  refreshGraph();
  refreshHistory();
  setInterval(refreshCluster, 3000);
}

init();