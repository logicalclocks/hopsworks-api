// The dashboard page: its blocks laid out from /api/pages, the filter bar, the panels, and the Ask box.
// A panel can be selected to say a question is about it; the agent at agent/ answers from their data.

import { MAX_BARS, MAX_DIVERGING, barChart, divergingBar, empty, lineChart, sparkline, waterfall } from "./charts.js";
import { render as markdown } from "./markdown.js";
import { dataTable, pivotTable } from "./table.js";
import { api, fmt, h } from "./util.js";

const MAX_HISTORY = 4;
const THEME_VARS = { background: "--background", panel: "--card", border: "--border", text: "--foreground", muted: "--muted-foreground", accent: "--primary", positive: "--positive", negative: "--negative", total: "--total", grid: "--grid" };
// The Hopsworks UI keeps its light or dark mode in local storage under these keys; the app shares its origin behind the proxy.
const COLOR_MODE_KEY = "chakra-ui-color-mode";
const COLOR_MODE_SYSTEM_KEY = "chakra-ui-color-mode-system";
const DARK = matchMedia("(prefers-color-scheme: dark)");
const PERIOD_LABELS = {
  all: "All time",
  last_30_days: "Last 30 days",
  last_90_days: "Last 90 days",
  last_12_months: "Last 12 months",
  year_to_date: "Year to date",
  previous_year: "Previous year",
};

const state = {
  page: null,
  filters: {},
  selected: new Set(),
  history: [],
  data: {},
  cards: {},
  agent: { available: false },
  ask: null,
  // Groups this conversation's questions in the app's traces; a new one on every load and Clear.
  conversation: conversationId(),
};

function conversationId() {
  return crypto.randomUUID?.() ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

async function main() {
  const root = document.getElementById("root");
  let dashboard;
  try {
    dashboard = await api("api/dashboard");
  } catch (err) {
    root.replaceChildren(h("div", { class: "card error" }, `The dashboard could not be loaded: ${err.message}`));
    return;
  }
  theme(dashboard.theme || {});
  document.title = dashboard.title;
  if (dashboard.problems?.length) {
    root.replaceChildren(
      h("div", { class: "card error" }, h("h2", {}, "The dashboard's files have problems"), h("ul", {}, dashboard.problems.map((p) => h("li", {}, p)))),
    );
    return;
  }
  const wanted = new URLSearchParams(location.hash.slice(1)).get("page");
  const name = dashboard.pages.some((p) => p.name === wanted) ? wanted : dashboard.pages[0].name;
  const nav = dashboard.pages.length > 1
    ? h("nav", { class: "pages" }, dashboard.pages.map((p) => h("a", { href: `#page=${p.name}`, class: p.name === name ? "current" : "" }, p.title)))
    : null;
  // Looked up while the panels load: the dashboard does not wait on the model.
  const agentStatus = api("agent/status").catch((err) => ({ available: false, problem: err.message }));
  state.page = await api(`api/pages/${encodeURIComponent(name)}`);
  for (const [n, f] of Object.entries(state.page.filters)) state.filters[n] = f.tag === "DateRange" ? { preset: f.default } : [];
  const body = h("main", {}, renderBlocks(state.page.blocks));
  root.replaceChildren(...[nav, body].filter(Boolean));
  // The first load selects nothing, so no panel waits for the dropdowns' values.
  refresh();
  Object.values(state.page.filters).filter((f) => f.tag === "Dropdown").forEach(loadOptions);
  new ResizeObserver(() => redrawAll()).observe(body);
  agentStatus.then(showAgent);
  window.addEventListener("hashchange", () => location.reload());
}

function theme(t) {
  const style = document.documentElement.style;
  for (const [key, value] of Object.entries(t.colors || {})) if (THEME_VARS[key]) style.setProperty(THEME_VARS[key], value);
  (t.series || []).forEach((c, i) => style.setProperty(`--series-${i}`, c));
  if (t.font) style.setProperty("--font", t.font);
  const mode = t.mode || "auto";
  applyMode(mode);
  if (mode === "auto") {
    window.addEventListener("storage", (e) => { if (e.key === null || e.key === COLOR_MODE_KEY || e.key === COLOR_MODE_SYSTEM_KEY) applyMode(mode); });
    DARK.addEventListener("change", () => applyMode(mode));
  }
}

function hopsworksMode() {
  const stored = (key) => {
    try {
      return JSON.parse(localStorage.getItem(key));
    } catch {
      return null;
    }
  };
  if (stored(COLOR_MODE_SYSTEM_KEY) === true) return DARK.matches ? "dark" : "light";
  return stored(COLOR_MODE_KEY) === "dark" ? "dark" : "light";
}

function applyMode(mode) {
  const resolved = mode === "auto" ? hopsworksMode() : mode;
  if (document.documentElement.dataset.mode === resolved) return;
  document.documentElement.dataset.mode = resolved;
  redrawAll();
}

// region Blocks

function renderBlocks(blocks) {
  return blocks.map(renderBlock).filter(Boolean);
}

function renderBlock(block) {
  switch (block.tag) {
    case "Markdown":
      return markdown(block.text);
    case "Header":
      return h("header", { class: "page-header" }, h("h1", {}, block.title || state.page.title), block.subtitle ? h("div", { class: "sub" }, block.subtitle) : null);
    case "Ask":
      return askBox();
    case "FilterBar":
      return h("section", { class: "card filters" }, renderBlocks(block.children || []));
    case "Filter":
      return filterControl(state.page.filters[block.name]);
    case "Grid":
      return h("div", { class: "grid", style: `--cols:${Math.max(1, Math.min(6, Number(block.cols) || 2))}` }, renderBlocks(block.children || []));
    case "Panel":
      return panelCard(state.page.panels[block.id]);
    default:
      return null;
  }
}

function filterControl(f) {
  if (!f) return null;
  const id = `filter-${f.name}`;
  let control;
  if (f.tag === "DateRange") {
    control = h("select", { id, class: "field", onchange: (e) => setFilter(f.name, { preset: e.target.value }) },
      (f.presets || []).map((p) => h("option", { value: p, selected: p === f.default }, PERIOD_LABELS[p] || p)));
  } else {
    control = h("select", { id, class: "field", disabled: true, onchange: (e) => setFilter(f.name, e.target.value ? [e.target.value] : []) },
      h("option", { value: "" }, `Select ${f.label}`));
  }
  return h("label", { class: "filter", for: id }, h("span", {}, f.label), control);
}

async function loadOptions(f) {
  const select = document.getElementById(`filter-${f.name}`);
  try {
    const { options } = await api(`api/filters/${encodeURIComponent(state.page.name)}/${encodeURIComponent(f.name)}`);
    select.append(...options.map((o) => h("option", { value: o }, o)));
    select.disabled = false;
  } catch (err) {
    select.title = err.message;
  }
}

function setFilter(name, value) {
  state.filters[name] = value;
  refresh();
}

// endregion

// region Panels

function panelCard(panel) {
  if (!panel) return null;
  const body = h("div", { class: "body" }, h("div", { class: "loading" }));
  const note = h("div", { class: "note" });
  const toggle = panel.ask
    ? h("button", { class: "btn outline sm", type: "button", "aria-pressed": "false", title: "Ask about this panel", onclick: () => select(panel.id) }, "Select")
    : null;
  let card;
  if (panel.kind === "KPI") {
    const value = h("div", { class: "value" }, "–");
    const spark = h("div", { class: "spark" });
    card = h("section", { class: "card panel kpi", "data-id": panel.id }, h("div", { class: "top" }, h("div", { class: "label" }, panel.title), toggle), h("div", { class: "row" }, value, spark), note);
    state.cards[panel.id] = { card, body: card, value, spark, note, toggle, panel };
  } else {
    card = h(
      "section",
      { class: "card panel", "data-id": panel.id },
      h("div", { class: "top" }, h("div", {}, h("h2", {}, panel.title), panel.subtitle ? h("div", { class: "sub" }, panel.subtitle) : null), toggle),
      body,
      note,
    );
    state.cards[panel.id] = { card, body, note, toggle, panel };
  }
  return card;
}

let generation = 0;

function refresh() {
  generation += 1;
  const mine = generation;
  for (const id of Object.keys(state.cards)) loadPanel(id, mine);
}

async function loadPanel(id, mine) {
  const entry = state.cards[id];
  entry.card.classList.add("busy");
  try {
    const data = await api(`api/panels/${encodeURIComponent(state.page.name)}/${encodeURIComponent(id)}`, { filters: state.filters });
    if (mine !== generation) return;
    state.data[id] = data;
    draw(id);
  } catch (err) {
    if (mine !== generation) return;
    state.data[id] = null;
    (entry.panel.kind === "KPI" ? entry.value : entry.body).replaceChildren(h("div", { class: "error" }, err.message));
  } finally {
    if (mine === generation) entry.card.classList.remove("busy");
  }
}

function draw(id) {
  const entry = state.cards[id];
  const data = state.data[id];
  if (!data) return;
  const { panel } = entry;
  const kind = data.kind;
  const drawn = kind === "BarChart" ? MAX_BARS : kind === "DivergingBar" ? MAX_DIVERGING : Infinity;
  entry.note.replaceChildren(
    data.not_filtered_by?.length ? `Not filtered by ${data.not_filtered_by.join(", ")}. ` : "",
    data.truncated ? "Showing the first rows only." : (data.rows?.length ?? 0) > drawn ? `Showing the first ${drawn}.` : "",
  );
  if (kind === "KPI") {
    entry.value.textContent = fmt(data.value, data.metrics?.[0]?.format, true);
    entry.value.title = fmt(data.value, data.metrics?.[0]?.format);
    sparkline(entry.spark, (data.series || []).map((r) => r[1]));
    return;
  }
  if (!data.rows?.length && kind !== "Waterfall") return empty(entry.body);
  if (kind === "LineChart") lineChart(entry.body, data, panel);
  else if (kind === "BarChart") barChart(entry.body, data, panel);
  else if (kind === "Waterfall") waterfall(entry.body, data, panel);
  else if (kind === "DivergingBar") divergingBar(entry.body, data, panel);
  else if (kind === "PivotTable") pivotTable(entry.body, data, panel);
  else dataTable(entry.body, data, panel);
}

function redrawAll() {
  for (const id of Object.keys(state.cards)) if (state.data[id]) draw(id);
}

function select(id) {
  if (state.selected.has(id)) state.selected.delete(id);
  else state.selected.add(id);
  for (const [pid, entry] of Object.entries(state.cards)) {
    const on = state.selected.has(pid);
    entry.card.classList.toggle("selected", on);
    if (entry.toggle) {
      entry.toggle.setAttribute("aria-pressed", String(on));
      entry.toggle.textContent = on ? "Selected" : "Select";
    }
  }
  renderChips();
}

// endregion

// region Ask

function askBox() {
  const input = h("input", {
    type: "text",
    id: "ask-input",
    class: "field",
    maxlength: 2000,
    autocomplete: "off",
    disabled: true,
    placeholder: "Looking up the model…",
    "aria-label": "Question",
  });
  const button = h("button", { type: "submit", class: "btn primary", disabled: true }, "Ask");
  const clear = h("button", { type: "button", class: "btn outline", hidden: true, title: "Clear the answer and start a new conversation (Esc)", onclick: clearAnswer }, "Clear");
  const chips = h("div", { class: "chips" });
  const answer = h("div", { class: "answer", "aria-live": "polite", hidden: true });
  const disclosure = h("div", { class: "disclosure", hidden: true });
  const form = h("form", {
    class: "ask-row",
    onsubmit: (e) => { e.preventDefault(); ask(); },
    onkeydown: (e) => { if (e.key === "Escape" && !clear.hidden) clearAnswer(); },
  }, input, button, clear);
  state.ask = { input, button, clear, chips, answer, disclosure, pending: null };
  return h("section", { class: "card ask" }, form, chips, disclosure, answer);
}

function showAgent(status) {
  state.agent = status;
  if (!state.ask) return;
  const { input, button, disclosure } = state.ask;
  input.disabled = button.disabled = !status.available;
  input.placeholder = status.available
    ? "Ask a question about this dashboard, or select panels to ask about them"
    : `Ask is off: ${status.problem || "the app has no LLM"}`;
  disclosure.textContent = status.available ? `Sends your question and the selected panels' data to ${status.model}.` : "";
  disclosure.hidden = !status.available;
}

// Empties the answer and the conversation the next question would carry; a question still being answered is dropped.
function clearAnswer() {
  const { input, clear, answer, pending } = state.ask;
  pending?.abort();
  answer.hidden = true;
  answer.replaceChildren();
  clear.hidden = true;
  state.history = [];
  state.conversation = conversationId();
  input.focus();
}

function renderChips() {
  const { chips } = state.ask || {};
  if (!chips) return;
  chips.replaceChildren(
    ...[...state.selected].map((id) =>
      h("span", { class: "badge" }, state.cards[id].panel.title, h("button", { type: "button", "aria-label": `Remove ${state.cards[id].panel.title}`, onclick: () => select(id) }, "×")),
    ),
  );
}

async function ask() {
  const { input, button, clear, answer } = state.ask;
  const question = input.value.trim();
  if (!question) return;
  const pending = new AbortController();
  state.ask.pending = pending;
  button.disabled = true;
  input.disabled = true;
  clear.hidden = false;
  const started = Date.now();
  const elapsed = h("span", {}, "Thinking…");
  answer.hidden = false;
  answer.replaceChildren(h("div", { class: "question" }, question), h("div", { class: "thinking" }, h("span", { class: "spinner", "aria-hidden": "true" }), elapsed));
  const timer = setInterval(() => (elapsed.textContent = `Thinking… ${Math.round((Date.now() - started) / 1000)}s`), 1000);
  try {
    const reply = await api("agent/ask", {
      question,
      page: state.page.name,
      filters: state.filters,
      panels: [...state.selected],
      history: state.history,
      conversation: state.conversation,
    }, { signal: pending.signal });
    if (pending.signal.aborted) return;
    state.history = [...state.history, { question, answer: reply.answer }].slice(-MAX_HISTORY);
    const used = (reply.panels || []).filter((id) => state.cards[id]);
    answer.replaceChildren(
      h("div", { class: "question" }, question),
      markdown(reply.answer || "No answer."),
      used.length ? h("div", { class: "used" }, "From: ", used.map((id) => h("span", { class: "badge" }, state.cards[id].panel.title))) : null,
    );
    for (const id of used) {
      state.cards[id].card.classList.add("used");
      setTimeout(() => state.cards[id].card.classList.remove("used"), 4000);
    }
    input.value = "";
  } catch (err) {
    if (!pending.signal.aborted) answer.replaceChildren(h("div", { class: "question" }, question), h("div", { class: "error" }, err.message));
  } finally {
    clearInterval(timer);
    state.ask.pending = null;
    button.disabled = input.disabled = !state.agent.available;
    input.focus();
  }
}

// endregion

main();
