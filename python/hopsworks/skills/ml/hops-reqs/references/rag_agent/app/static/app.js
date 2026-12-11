// No build step and no CDN: the app runs air-gapped. Every URL is relative so
// the Hopsworks proxy mount works without the app knowing its prefix, except the
// document links, which the ingestion job wrote relative to the UI's origin.

async function request(path, options = {}) {
  const response = await fetch(path, {
    headers: { Accept: "application/json", "Content-Type": "application/json" },
    ...options,
  });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new Error(body.detail || `${response.status} ${response.statusText}`);
  }
  return response.json();
}

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function row(...cells) {
  const tr = el("tr");
  cells.forEach((c) => tr.append(el("td", "", c)));
  return tr;
}

const $ = (selector) => document.querySelector(selector);

// The app relays the agent's AG-UI events as server-sent events: one `data:` line
// of JSON per event, a blank line between events.
async function stream(path, body, onEvent) {
  const response = await fetch(path, {
    method: "POST",
    headers: { Accept: "text/event-stream", "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    const failure = await response.json().catch(() => ({}));
    const detail = typeof failure.detail === "string" ? failure.detail : "";
    throw new Error(detail || `${response.status} ${response.statusText}`);
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      buffer += decoder.decode(value ?? new Uint8Array(), { stream: !done });
      const events = buffer.split(/\r?\n\r?\n/);
      buffer = done ? "" : events.pop();
      for (const event of events) {
        const data = event
          .split(/\r?\n/)
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trimStart())
          .join("\n");
        if (data) onEvent(JSON.parse(data));
      }
      if (done) return;
    }
  } finally {
    // A run that ended in an error stops being downloaded.
    reader.cancel().catch(() => {});
  }
}

// What each of the agent's lookups is called while it runs.
const STEPS = {
  user_events: "Reading the customer's recent events…",
  find_events: "Searching all customers' events…",
  retrieve: "Searching the help desk documents…",
};

// What to ask: in general, and of the customer the chat is narrowed to.
const PROMPTS = {
  general: [
    "How long does standard delivery take?",
    "Which customers bought a standing desk?",
    "Can something bought last month be returned?",
  ],
  customer: [
    "Where is this customer's refund?",
    "What did this customer buy most recently?",
    "Can this customer still return their last order?",
  ],
};

// The customer the chat is narrowed to (null: all customers), the customers there
// are, the chat open (an AG-UI thread; null for a new one), and whether a run is
// in flight.
const state = { userId: null, users: [], threadId: null, busy: false, latest: null };

// region The customer's recent events, above the conversation

const SHOWN = 3; // the latest events shown as chips; all of them are in the panel

function words(name) {
  const text = String(name ?? "").replaceAll("_", " ").trim();
  return text ? text[0].toUpperCase() + text.slice(1) : "";
}

function day(iso) {
  const at = new Date(iso);
  if (Number.isNaN(at.getTime())) return "";
  return at.toLocaleDateString([], { month: "short", day: "numeric" });
}

// The panel's table: events, each named by its customer when they are of several,
// who can then be picked from the table.
function fillTable(title, events, withCustomer, note) {
  $("#panel-title").textContent = title;
  const columns = [...(withCustomer ? ["Customer"] : []), "When", "Event", "Product"];
  $("#events thead tr").replaceChildren(...columns.map((name) => el("th", "", name)));
  const body = $("#events tbody");
  if (!events || !events.length) {
    const cell = el("td", "muted", note ?? "No events");
    cell.colSpan = columns.length;
    const tr = el("tr");
    tr.append(cell);
    body.replaceChildren(tr);
    return;
  }
  body.replaceChildren(
    ...events.map((e) => {
      const at = new Date(e.event_time).toLocaleString([], { dateStyle: "short", timeStyle: "short" });
      const tr = row(at, words(e.event_type), e.product_name ?? "");
      if (withCustomer) {
        const who = el("button", "link", String(e.user_id));
        who.type = "button";
        who.title = `Narrow the chat to customer ${e.user_id}`;
        who.addEventListener("click", () => {
          if (!state.busy && state.users.includes(e.user_id)) pickUser(e.user_id);
        });
        const cell = el("td");
        cell.append(who);
        tr.prepend(cell);
      }
      return tr;
    }),
  );
}

// The latest events: of the picked customer, or of all customers.
function showEvents(events, note) {
  const everyone = state.userId === null;
  state.latest = events;
  const all = $("#all");
  all.hidden = !events || !events.length;
  all.textContent = !events ? "" : everyone ? "Latest events" : `All ${events.length} events`;
  fillTable(
    everyone ? "All customers · latest events" : `Customer ${state.userId} · events`,
    events,
    everyone,
    note,
  );
  if (!events || !events.length) {
    $("#recent").replaceChildren(el("span", "muted", note ?? "no events"));
    return;
  }
  $("#recent").replaceChildren(
    ...(everyone ? [el("span", "muted", "latest events")] : []),
    ...events.slice(0, SHOWN).map((e) =>
      el(
        "span",
        "chip",
        [everyone ? `Customer ${e.user_id}` : "", words(e.event_type), e.product_name, day(e.event_time)]
          .filter(Boolean)
          .join(" · "),
      ),
    ),
  );
}

// The events an answer found across customers, in the panel in place of the latest.
function showFound(found) {
  const of = [found.product, words(found.event_type).toLowerCase()].filter(Boolean).join(", ");
  const shown = found.events.length < found.matched ? `, latest ${found.events.length} shown` : "";
  fillTable(
    `Found${of ? ` for ${of}` : ""} · ${found.matched} events of ${found.customers} customers${shown}`,
    found.events,
    true,
  );
  showPanel(true);
}

// The events panel opens and closes, and stays as it was left.
const PANEL = "helpdesk.events";
function panelKept() {
  try {
    return localStorage.getItem(PANEL) === "open";
  } catch {
    return false; // storage is off
  }
}
function showPanel(open) {
  $("#panel").hidden = !open;
  $(".shell").classList.toggle("with-events", open);
  $("#all").setAttribute("aria-expanded", String(open));
}
function keepPanel(open) {
  try {
    localStorage.setItem(PANEL, open ? "open" : "closed");
  } catch {
    // storage is off: the panel still opens and closes
  }
  showPanel(open);
}

async function loadEvents() {
  const userId = state.userId;
  showEvents(null, "reading the events…");
  try {
    const events = await request(`api/events${userId === null ? "" : `?user_id=${userId}`}`);
    if (state.userId === userId) showEvents(events);
  } catch (error) {
    if (state.userId === userId) showEvents(null, `events could not be read: ${error.message}`);
  }
}

function showPrompts() {
  $("#prompts").replaceChildren(
    ...PROMPTS[state.userId === null ? "general" : "customer"].map((text) => {
      const pick = el("button", "", text);
      pick.type = "button";
      pick.addEventListener("click", () => ask(text));
      return pick;
    }),
  );
}

// endregion

// region What an answer used: citations in its text, numbered sources under it

// The agent cites a passage as [doc_name p.page ¶offset].
const CITED = /\[([^[\]]+?) p\.(\d+) ¶(\d+)\]/g;
const sourceKey = (name, page, offset) => `${name}|${page}|${offset}`;

// region Markdown: the answer's paragraphs, lists, tables, bold and code
// Built as elements, never as HTML: what the agent wrote is text.

// Bold, code and links in a line; `cite` turns a citation into its button, or
// returns nothing for a citation of no passage the agent read.
function inlineNodes(text, cite) {
  const marks = new RegExp(
    `(\\*\\*[^*]+\\*\\*|\`[^\`]+\`|\\[[^\\[\\]]+\\]\\(https?://[^)\\s]+\\)|${CITED.source})`,
    "g",
  );
  const nodes = [];
  let at = 0;
  for (const match of text.matchAll(marks)) {
    const mark = match[0];
    let node = null;
    if (mark.startsWith("**")) node = el("strong", "", mark.slice(2, -2));
    else if (mark.startsWith("`")) node = el("code", "", mark.slice(1, -1));
    else if (match[2] !== undefined) node = cite?.(match[2], Number(match[3]), Number(match[4]));
    else {
      const [, label, href] = /^\[(.+)\]\((.+)\)$/.exec(mark);
      node = el("a", "", label);
      node.href = href;
      node.target = "_blank";
      node.rel = "noreferrer";
    }
    if (!node) continue; // left as written
    nodes.push(text.slice(at, match.index), node);
    at = match.index + mark.length;
  }
  nodes.push(text.slice(at));
  return nodes.filter((node) => node !== "");
}

const ITEM = /^\s*(?:[-*•]|(\d+)[.)])\s+(.*)$/;
const cells = (line) =>
  line
    .trim()
    .replace(/^\||\|$/g, "")
    .split("|")
    .map((cell) => cell.trim());

function markdown(text, cite) {
  const lines = text.replace(/\r/g, "").split("\n");
  const blocks = [];
  const fill = (node, content) => {
    node.append(...inlineNodes(content, cite));
    return node;
  };
  for (let i = 0; i < lines.length; ) {
    const line = lines[i];
    const heading = /^(#{1,6})\s+(.*)$/.exec(line);
    if (!line.trim()) {
      i += 1;
    } else if (heading) {
      blocks.push(fill(el("h4"), heading[2]));
      i += 1;
    } else if (line.includes("|") && /^\s*\|?\s*:?-{2,}/.test(lines[i + 1] ?? "")) {
      const table = el("table");
      const head = el("tr");
      cells(line).forEach((cell) => head.append(fill(el("th"), cell)));
      const body = el("tbody");
      for (i += 2; i < lines.length && lines[i].includes("|"); i += 1) {
        const tr = el("tr");
        cells(lines[i]).forEach((cell) => tr.append(fill(el("td"), cell)));
        body.append(tr);
      }
      const thead = el("thead");
      thead.append(head);
      table.append(thead, body);
      const scroll = el("div", "table");
      scroll.append(table);
      blocks.push(scroll);
    } else if (ITEM.test(line)) {
      const list = el(ITEM.exec(line)[1] ? "ol" : "ul");
      for (; i < lines.length && ITEM.test(lines[i]); i += 1) {
        list.append(fill(el("li"), ITEM.exec(lines[i])[2]));
      }
      blocks.push(list);
    } else {
      const paragraph = [];
      for (; i < lines.length && lines[i].trim() && !ITEM.test(lines[i]); i += 1) {
        if (/^#{1,6}\s/.test(lines[i]) || (lines[i].includes("|") && /^\s*\|?\s*:?-{2,}/.test(lines[i + 1] ?? ""))) break;
        paragraph.push(lines[i]);
      }
      blocks.push(fill(el("p"), paragraph.join("\n")));
    }
  }
  return blocks;
}

// endregion

function sourceCard(source, number) {
  const card = el("div", "source");
  const where = el("div", "where");
  const link = el("a", "", `${number}. ${source.doc_name}`);
  link.href = new URL(source.url, location.origin).href;
  link.target = "_blank";
  link.rel = "noreferrer";
  const score = typeof source.score === "number" ? ` · distance ${source.score.toFixed(2)}` : "";
  where.append(
    link,
    el("span", "muted", `page ${source.page} · paragraph ${source.offset + 1}${score}`),
  );
  card.append(where);
  if (source.text) card.append(el("div", "text", source.text));
  return card;
}

// Writes the answer with each citation as a numbered button, and under it the
// sources it cited, the other passages the agent read, how many events, and the
// events it found across customers, which open in the events panel.
function showAnswer(body, text, sources, events, found) {
  const message = body.parentElement;
  const byKey = new Map(sources.map((s) => [sourceKey(s.doc_name, s.page, s.offset), s]));
  const cited = []; // in the order the answer cites them
  const buttons = new Map(); // source -> the buttons that open it
  const card = el("div");
  let open = null;

  const toggle = (source) => {
    open = open === source ? null : source;
    buttons.forEach((list, s) =>
      list.forEach((b) => b.setAttribute("aria-expanded", String(s === open))),
    );
    card.replaceChildren(...(open ? [sourceCard(open, numberOf(open))] : []));
  };
  const others = () => sources.filter((s) => !cited.includes(s));
  const numberOf = (source) => {
    const at = cited.indexOf(source);
    return at >= 0 ? at + 1 : cited.length + others().indexOf(source) + 1;
  };
  const opener = (source, node) => {
    node.type = "button";
    node.setAttribute("aria-expanded", "false");
    node.addEventListener("click", () => toggle(source));
    buttons.set(source, [...(buttons.get(source) ?? []), node]);
    return node;
  };

  body.classList.add("md");
  body.replaceChildren(
    ...markdown(text, (name, page, offset) => {
      const source = byKey.get(sourceKey(name, page, offset));
      if (!source) return null; // not a passage the agent read: left as written
      if (!cited.includes(source)) cited.push(source);
      const mark = opener(source, el("button", "cite", String(cited.indexOf(source) + 1)));
      mark.title = `${source.doc_name}, page ${source.page}`;
      return mark;
    }),
  );

  const used = el("div", "used");
  const chip = (source) => {
    const node = opener(source, el("button", "src"));
    node.append(el("b", "", String(numberOf(source))), `${source.doc_name} · p.${source.page}`);
    return node;
  };
  used.append(...cited.map(chip));
  const rest = others();
  if (rest.length) {
    const label = `${rest.length} ${cited.length ? "more " : ""}passage${rest.length > 1 ? "s" : ""} read`;
    const more = el("button", "link more", label);
    more.type = "button";
    more.addEventListener("click", () => more.replaceWith(...rest.map(chip)));
    used.append(more);
  }
  if (events.length) {
    used.append(el("span", "note", `${events.length} event${events.length > 1 ? "s" : ""} read`));
  }
  // What the agent looked up across customers: shown in the events panel.
  found.forEach((result) => {
    const label = `${result.matched} event${result.matched === 1 ? "" : "s"} found`;
    const show = el("button", "link more", label);
    show.type = "button";
    show.title = "Show these events";
    show.addEventListener("click", () => showFound(result));
    used.append(show);
  });
  if (found.length) showFound(found[found.length - 1]);
  if (used.childElementCount) message.append(used, card);
}

// endregion

// region The conversation

function scrollDown() {
  const box = $("#messages");
  box.scrollTop = box.scrollHeight;
}

function bubble(role, text) {
  conversing();
  const message = el("div", `msg ${role}`);
  const body = el("div", "bubble", text);
  message.append(body);
  $("#messages").append(message);
  scrollDown();
  return body;
}

// A new chat shows the heading, the input and the suggested questions in the
// middle of the page; with something said, the input sits under the conversation.
function welcome() {
  $("#messages").replaceChildren();
  $("#talk").classList.add("empty");
}

function conversing() {
  $("#talk").classList.remove("empty");
}

function newChat() {
  state.threadId = null;
  markChat();
  welcome();
  $("#query").focus();
}

async function openChat(id) {
  if (state.busy) return;
  state.threadId = id;
  markChat();
  const box = $("#messages");
  conversing();
  box.replaceChildren(el("div", "loading"), el("div", "loading"));
  try {
    const chat = await request(`api/conversations/${encodeURIComponent(id)}`);
    if (state.threadId !== id) return; // another chat was opened meanwhile
    box.replaceChildren();
    chat.messages.forEach((m) => {
      const body = bubble(m.role, m.role === "assistant" ? "" : m.content);
      if (m.role !== "assistant") return;
      body.classList.add("md");
      body.append(...markdown(m.content));
    });
    box.append(
      el("div", "older", "Sources are listed for answers given since this page was opened."),
    );
    scrollDown();
  } catch (error) {
    box.replaceChildren(el("div", "error", `Could not open the chat: ${error.message}`));
  }
}

// endregion

// region The sidebar: the customer and their chats

function when(iso) {
  const at = iso ? new Date(iso) : null;
  if (!at || Number.isNaN(at.getTime())) return "";
  const today = new Date().toDateString() === at.toDateString();
  return today
    ? at.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
    : at.toLocaleDateString([], { month: "short", day: "numeric" });
}

function chatItem(chat) {
  const item = el("li");
  const open = el("button");
  open.type = "button";
  open.dataset.id = chat.id;
  open.append(el("span", "title", chat.title || "Chat"), el("span", "when", when(chat.last_active_at)));
  open.addEventListener("click", () => openChat(chat.id));
  item.append(open);
  return item;
}

function markChat() {
  document.querySelectorAll("#chats button").forEach((b) => {
    if (b.dataset.id === state.threadId) b.setAttribute("aria-current", "true");
    else b.removeAttribute("aria-current");
  });
}

async function loadChats() {
  const list = $("#chats");
  list.setAttribute("aria-busy", "true");
  try {
    const chats = await request("api/conversations");
    if (chats.length) list.replaceChildren(...chats.map(chatItem));
    else list.replaceChildren(el("li", "muted", "No chats yet."));
    markChat();
  } catch (error) {
    list.replaceChildren(el("li", "muted", `Could not load the chats: ${error.message}`));
  } finally {
    list.removeAttribute("aria-busy");
  }
}

// A chat started here is listed at once, without waiting for the agent's memory.
function listNewChat(id, title) {
  const list = $("#chats");
  if (list.querySelector(`button[data-id="${CSS.escape(id)}"]`)) return;
  if (!list.querySelector("button")) list.replaceChildren();
  list.prepend(chatItem({ id, title, last_active_at: new Date().toISOString() }));
}

// A chat is about all customers until one is picked, in a box that searches as it
// is typed in: the ids with events are its suggestions, and only one of them is
// ever picked. Picking narrows the questions that follow; the chat stays open.
async function loadUsers() {
  const box = $("#user");
  try {
    state.users = await request("api/users");
    $("#users").replaceChildren(
      ...state.users.map((id) => {
        const option = el("option");
        option.value = String(id);
        return option;
      }),
    );
    box.placeholder = state.users.length ? "All customers" : "No customers with events";
    box.disabled = !state.users.length;
  } catch (error) {
    box.placeholder = "Could not load customers";
    box.title = error.message;
  }
}

function pickUser(id) {
  const box = $("#user");
  box.value = id === null ? "" : String(id);
  $("#everyone").hidden = id === null;
  if (id === state.userId) return;
  state.userId = id;
  loadEvents();
  showPrompts();
}

// What is typed picks a customer once it is one of them, and not during a run.
function typedUser() {
  const text = $("#user").value.trim();
  const id = /^\d+$/.test(text) ? Number(text) : null;
  return id !== null && state.users.includes(id) && !state.busy ? id : null;
}

// endregion

// region Asking

async function ask(query) {
  const text = query.trim();
  if (!text || state.busy) return;
  const send = $("#send");
  const started = state.threadId === null;
  state.busy = true;
  send.disabled = true;
  bubble("user", text);
  const answer = bubble("assistant", "");
  const step = el("span", "step", "Thinking…");
  answer.append(step);
  let finished = false;

  // The AG-UI events of the run, as the agent sends them.
  const onEvent = (e) => {
    if (e.type === "TOOL_CALL_START" && STEPS[e.toolCallName] && step.isConnected) {
      step.textContent = STEPS[e.toolCallName];
    } else if (e.type === "TEXT_MESSAGE_CONTENT") {
      if (step.isConnected) answer.textContent = "";
      answer.textContent += e.delta ?? "";
      scrollDown();
    } else if (e.type === "RUN_FINISHED") {
      finished = true;
      const result = e.result?.hopsworks ?? {};
      // Set when the agent's final text replaces what it streamed.
      const said =
        typeof result.text === "string" ? result.text : step.isConnected ? "" : answer.textContent;
      if (e.threadId) {
        state.threadId = e.threadId;
        if (started) listNewChat(e.threadId, text);
        markChat();
      }
      const used = result.metadata ?? {};
      showAnswer(answer, said, result.citations ?? [], used.events ?? [], used.found ?? []);
      scrollDown();
    } else if (e.type === "RUN_ERROR") {
      throw new Error(e.message || "the agent failed");
    }
  };

  try {
    await stream(
      "api/run",
      { user_id: state.userId, query: text, thread_id: state.threadId },
      onEvent,
    );
    if (!finished) throw new Error("the agent's answer ended early");
  } catch (error) {
    answer.classList.add("error");
    answer.textContent = error.message;
  } finally {
    state.busy = false;
    send.disabled = !$("#query").value.trim();
    $("#query").focus();
  }
}

const query = $("#query");
$("#ask").addEventListener("submit", (event) => {
  event.preventDefault();
  const text = query.value;
  query.value = "";
  query.style.height = "";
  $("#send").disabled = true;
  ask(text);
});
// Enter sends, Shift+Enter starts a new line; the box grows with what is typed.
query.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    $("#ask").requestSubmit();
  }
});
query.addEventListener("input", () => {
  query.style.height = "";
  query.style.height = `${query.scrollHeight}px`;
  $("#send").disabled = state.busy || !query.value.trim();
});
[$("#new"), $("#plus")].forEach((button) =>
  button.addEventListener("click", () => {
    if (!state.busy) newChat();
  }),
);


// The events panel is resized by its left edge, and keeps the width it was given:
// no narrower than the table reads at, no wider than leaves room for the chat.
const WIDTH = "helpdesk.events.width";
function panelWidth(px) {
  const width = Math.round(Math.max(280, Math.min(px, window.innerWidth - 256 - 360)));
  $(".shell").style.setProperty("--events-width", `${width}px`);
  $("#grip").setAttribute("aria-valuenow", String(width));
  return width;
}
function keepWidth(px) {
  const width = panelWidth(px);
  try {
    localStorage.setItem(WIDTH, String(width));
  } catch {
    // storage is off: the panel still resizes
  }
}
const grip = $("#grip");
grip.addEventListener("pointerdown", (down) => {
  down.preventDefault();
  grip.setPointerCapture(down.pointerId);
  document.body.classList.add("resizing");
  const move = (at) => panelWidth(window.innerWidth - at.clientX);
  const done = (at) => {
    grip.removeEventListener("pointermove", move);
    document.body.classList.remove("resizing");
    keepWidth(window.innerWidth - at.clientX);
  };
  grip.addEventListener("pointermove", move);
  grip.addEventListener("pointerup", done, { once: true });
});
grip.addEventListener("keydown", (event) => {
  const step = { ArrowLeft: 32, ArrowRight: -32 }[event.key];
  if (!step) return;
  event.preventDefault();
  keepWidth($("#panel").getBoundingClientRect().width + step);
});
try {
  const width = Number(localStorage.getItem(WIDTH));
  if (width) panelWidth(width);
} catch {
  // storage is off
}

// The top bar's button shows the latest events again when an answer's are shown.
$("#all").addEventListener("click", () => {
  const latest = $("#panel-title").textContent.startsWith("Found");
  if (latest) showEvents(state.latest);
  keepPanel(latest || $("#panel").hidden);
});
$("#hide").addEventListener("click", () => {
  keepPanel(false);
  $("#all").focus();
});
const user = $("#user");
// Emptied on focus so every customer is suggested, not only the one shown.
user.addEventListener("focus", () => {
  user.value = "";
});
// Picking a suggestion is an `input` that is not typing, and picks at once. A typed
// id picks once no longer id starts with it (1 does not pick while 12 could follow);
// Enter or leaving the box picks what is typed.
user.addEventListener("input", (event) => {
  const id = typedUser();
  if (id === null) return;
  const typing = typeof event.inputType === "string" && event.inputType.startsWith("insertText");
  const longer = state.users.some((other) => other !== id && String(other).startsWith(String(id)));
  if (typing && longer) return;
  pickUser(id);
  user.blur();
});
user.addEventListener("change", () => {
  const id = typedUser();
  if (id !== null) pickUser(id);
});
user.addEventListener("keydown", (event) => {
  if (event.key !== "Enter") return;
  // Not passed on: picking moves the focus to the message box, where it would add a line.
  event.preventDefault();
  user.blur();
});
// Left without a customer picked: the one that was picked, if any, is shown again.
user.addEventListener("blur", () => {
  const id = typedUser();
  if (id !== null) pickUser(id);
  else user.value = state.userId === null ? "" : String(state.userId);
});
$("#everyone").addEventListener("click", () => {
  if (!state.busy) pickUser(null);
});

// endregion

// Who is signed in to Hopsworks, as the proxy told the app; nothing when it did not.
async function loadMe() {
  try {
    const { user } = await request("api/me");
    if (!user) return;
    const me = $("#me");
    me.textContent = `Signed in as ${user}`;
    me.hidden = false;
  } catch {
    // the sidebar stays without a name
  }
}

welcome();
showPanel(panelKept());
showPrompts();
loadEvents();
loadMe();
loadUsers();
loadChats();
