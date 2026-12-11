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

async function loadUsers() {
  const select = document.querySelector("#user");
  try {
    const users = await request("api/users");
    select.replaceChildren(
      ...users.map((id) => {
        const option = el("option", "", String(id));
        option.value = String(id);
        return option;
      }),
    );
    if (!users.length) select.replaceChildren(el("option", "", "No users with events"));
  } catch (error) {
    select.replaceChildren(el("option", "", `Could not load users: ${error.message}`));
  }
}

function showSources(sources) {
  const list = document.querySelector("#sources");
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
      return item;
    }),
  );
}

function showEvents(events) {
  const body = document.querySelector("#events tbody");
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

// One AG-UI thread per user id, so a follow-up question reaches the agent with what
// was said before; reloading the page starts new ones.
const threads = new Map();

document.querySelector("#ask").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = new FormData(event.target);
  const button = document.querySelector("#send");
  const answer = document.querySelector("#answer");
  const userId = Number(form.get("user_id"));
  const text = el("p", "answer", "");
  let finished = false;
  button.disabled = true;
  answer.setAttribute("aria-busy", "true");
  answer.replaceChildren(el("div", "loading"), el("div", "loading"));

  // The AG-UI events of the run, as the agent sends them.
  const onEvent = (e) => {
    if (e.type === "TOOL_CALL_START" && STEPS[e.toolCallName] && !text.textContent) {
      answer.replaceChildren(el("p", "muted", STEPS[e.toolCallName]));
    } else if (e.type === "TEXT_MESSAGE_CONTENT") {
      if (!text.isConnected) answer.replaceChildren(text);
      text.textContent += e.delta ?? "";
    } else if (e.type === "RUN_FINISHED") {
      finished = true;
      const result = e.result?.hopsworks ?? {};
      // Set when the agent's final text replaces what it streamed.
      if (typeof result.text === "string") text.textContent = result.text;
      if (!text.isConnected) answer.replaceChildren(text);
      if (e.threadId) threads.set(userId, e.threadId);
      showSources(result.citations ?? []);
      showEvents(result.metadata?.events ?? []);
    } else if (e.type === "RUN_ERROR") {
      throw new Error(e.message || "the agent failed");
    }
  };

  try {
    await stream(
      "api/run",
      { user_id: userId, query: form.get("query"), thread_id: threads.get(userId) ?? null },
      onEvent,
    );
    if (!finished) throw new Error("the agent's answer ended early");
  } catch (error) {
    answer.replaceChildren(el("p", "error", error.message));
  } finally {
    button.disabled = false;
    answer.removeAttribute("aria-busy");
  }
});

loadUsers();
