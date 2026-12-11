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
  retrieve: "Searching the help desk documents…",
};

const PROMPTS = [
  "Where is my refund?",
  "How long does standard delivery take?",
  "Can I return something I bought last month?",
];

// The customer picked, the chat open (an AG-UI thread; null for a new one), and
// whether a run is in flight.
const state = { userId: null, threadId: null, busy: false };

// region The right-hand panels: what an answer used

function showSources(sources) {
  const list = $("#sources");
  if (sources === null) {
    list.replaceChildren(el("li", "muted", "The passages an answer drew on appear here."));
    return;
  }
  if (!sources.length) {
    list.replaceChildren(el("li", "muted", "No passages matched the question."));
    return;
  }
  list.replaceChildren(
    ...sources.map((s) => {
      const item = el("li");
      const where = el("div", "where");
      const link = el("a", "", s.doc_name);
      link.href = new URL(s.url, location.origin).href;
      link.target = "_blank";
      link.rel = "noreferrer";
      where.append(
        link,
        el("span", "muted", `page ${s.page} · paragraph ${s.offset + 1}`),
        el("span", "badge", s.score.toFixed(3)),
      );
      item.append(where);
      if (s.text) item.append(el("div", "text", s.text));
      return item;
    }),
  );
}

function showEvents(events) {
  const body = $("#events tbody");
  if (events === null) {
    const cell = el("td", "muted", "The customer's events the agent read appear here.");
    cell.colSpan = 3;
    const tr = el("tr");
    tr.append(cell);
    body.replaceChildren(tr);
    return;
  }
  if (!events.length) {
    body.replaceChildren(row("No recent events", "", ""));
    return;
  }
  body.replaceChildren(
    ...events.map((e) =>
      row(new Date(e.event_time).toLocaleString(), e.event_type, e.product_name ?? ""),
    ),
  );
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

// An answer given in this session keeps what it used: click it to see them again.
function keep(body, sources, events) {
  body.classList.add("pick");
  body.tabIndex = 0;
  body.title = "Show this answer's sources";
  const show = () => {
    document
      .querySelectorAll(".bubble[aria-current]")
      .forEach((b) => b.removeAttribute("aria-current"));
    body.setAttribute("aria-current", "true");
    showSources(sources);
    showEvents(events);
  };
  body.addEventListener("click", show);
  body.addEventListener("keydown", (e) => {
    if (e.key === "Enter") show();
  });
  show();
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
  showSources(null);
  showEvents(null);
  $("#query").focus();
}

async function openChat(id) {
  if (state.busy) return;
  state.threadId = id;
  markChat();
  const box = $("#messages");
  conversing();
  box.replaceChildren(el("div", "loading"), el("div", "loading"));
  showSources(null);
  showEvents(null);
  try {
    const chat = await request(`api/conversations/${encodeURIComponent(id)}?user_id=${state.userId}`);
    if (state.threadId !== id) return; // another chat was opened meanwhile
    box.replaceChildren();
    chat.messages.forEach((m) => bubble(m.role, m.content));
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
  const userId = state.userId;
  list.setAttribute("aria-busy", "true");
  try {
    const chats = await request(`api/conversations?user_id=${userId}`);
    if (state.userId !== userId) return; // another customer was picked meanwhile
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

async function loadUsers() {
  const select = $("#user");
  try {
    const users = await request("api/users");
    select.replaceChildren(
      ...users.map((id) => {
        const option = el("option", "", String(id));
        option.value = String(id);
        return option;
      }),
    );
    if (!users.length) {
      select.replaceChildren(el("option", "", "No customers with events"));
      return;
    }
    pickUser();
  } catch (error) {
    select.replaceChildren(el("option", "", `Could not load customers: ${error.message}`));
  }
}

function pickUser() {
  state.userId = Number($("#user").value);
  newChat();
  loadChats();
}

// endregion

// region Asking

async function ask(query) {
  const text = query.trim();
  if (!text || state.busy || state.userId === null) return;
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
      if (typeof result.text === "string") answer.textContent = result.text;
      else if (step.isConnected) answer.textContent = "";
      if (e.threadId) {
        state.threadId = e.threadId;
        if (started) listNewChat(e.threadId, text);
        markChat();
      }
      keep(answer, result.citations ?? [], result.metadata?.events ?? []);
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

PROMPTS.forEach((text) => {
  const pick = el("button", "", text);
  pick.type = "button";
  pick.addEventListener("click", () => ask(text));
  $("#prompts").append(pick);
});

// The details panel (sources and events) opens and closes, and stays as it was left.
const DETAILS = "helpdesk.details";
function showDetails(open) {
  $(".shell").classList.toggle("no-context", !open);
  const toggle = $("#details");
  toggle.setAttribute("aria-expanded", String(open));
  toggle.textContent = open ? "Hide details" : "Show details";
  try {
    localStorage.setItem(DETAILS, open ? "open" : "closed");
  } catch {
    // storage is off: the panel still opens and closes
  }
}
$("#details").addEventListener("click", () =>
  showDetails($(".shell").classList.contains("no-context")),
);
let kept = null;
try {
  kept = localStorage.getItem(DETAILS);
} catch {
  // storage is off
}
showDetails(kept !== "closed");
$("#user").addEventListener("change", () => {
  if (!state.busy) pickUser();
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
    // the header stays without a name
  }
}

welcome();
loadMe();
loadUsers();
