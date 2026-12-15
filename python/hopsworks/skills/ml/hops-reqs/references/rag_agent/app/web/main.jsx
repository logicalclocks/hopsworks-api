// The help desk page: Hopsworks' chat page (an AG-UI client, on CopilotKit) with
// what the help desk adds around it. The chat itself is the package's: the
// conversation, the earlier chats, who is signed in, the agent's lookups as they
// happen, feedback. This file adds the customer a question is narrowed to, the
// customers' events in a panel beside the chat, which also lists the events an
// answer found and shows the passages it cites.

import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { CopilotChatInput, useAgentContext, useRenderTool } from "@copilotkit/react-core/v2";
import { HopsworksChat, mount } from "@hopsworks/agent-chat/react";
import "./desk.css";

const KEPT_OPEN = "helpdesk.events";
const KEPT_WIDTH = "helpdesk.events.width";
const MIN_WIDTH = 280;
const STEP = 32; // one arrow key press on the panel's edge
// A citation as the agent writes it: the label of a passage.
const CITED = /^\[?(.+?) p\.(\d+) ¶(\d+)\]?$/;

// This app's own routes, relative to the page: the Hopsworks proxy serves the app
// under a path of its choosing.
async function read(path) {
  const response = await fetch(path, { credentials: "same-origin" });
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return response.json();
}

const kept = (key) => {
  try {
    return localStorage.getItem(key);
  } catch {
    return null; // storage is off: nothing is kept
  }
};
const keep = (key, value) => {
  try {
    localStorage.setItem(key, value);
  } catch {
    // storage is off
  }
};

const when = (time) => {
  const date = new Date(time);
  if (Number.isNaN(date.getTime())) return String(time ?? "");
  return date.toLocaleString(undefined, { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
};
const titled = (text) => String(text ?? "").replace(/_/g, " ").replace(/^./, (c) => c.toUpperCase());

// region The desk: what the parts around the chat share

const DeskContext = createContext(null);
const useDesk = () => useContext(DeskContext);

function Desk({ children }) {
  const [users, setUsers] = useState([]);
  const [customer, setCustomer] = useState(null); // null: all customers
  const [latest, setLatest] = useState({ events: [], failed: false });
  // What the panel shows: the latest events, what an answer found, or a passage.
  const [view, setView] = useState({ kind: "latest" });
  const [open, setOpen] = useState(() => kept(KEPT_OPEN) !== "closed");
  const [width, setWidth] = useState(() => Number(kept(KEPT_WIDTH)) || 416);

  useEffect(() => {
    read("api/users").then(setUsers, () => setUsers([]));
  }, []);

  useEffect(() => {
    let current = true;
    read(`api/events${customer === null ? "" : `?user_id=${customer}`}`).then(
      (events) => current && setLatest({ events, failed: false }),
      () => current && setLatest({ events: [], failed: true }),
    );
    return () => {
      current = false;
    };
  }, [customer]);

  const show = useCallback((next) => {
    setView(next);
    setOpen(true);
  }, []);
  const pick = useCallback((id) => {
    setCustomer(id);
    setView({ kind: "latest" });
  }, []);
  const toggle = useCallback((next) => {
    setOpen(next);
    keep(KEPT_OPEN, next ? "open" : "closed");
  }, []);
  // A list of what the agent's find_events call matched, from its arguments.
  const showFound = useCallback(
    (args) => {
      const query = new URLSearchParams();
      for (const key of ["product", "event_type", "user_id"]) {
        if (args?.[key] !== undefined && args[key] !== null && args[key] !== "") query.set(key, args[key]);
      }
      show({ kind: "found", args, loading: true });
      read(`api/events/found?${query}`).then(
        (found) => setView((now) => (now.args === args ? { kind: "found", args, found } : now)),
        () => setView((now) => (now.args === args ? { kind: "found", args, failed: true } : now)),
      );
    },
    [show],
  );
  const showPassage = useCallback(
    (cited, href) => {
      const query = new URLSearchParams(cited);
      show({ kind: "passage", cited, href, loading: true });
      read(`api/passage?${query}`).then(
        (passage) => setView((now) => (now.cited === cited ? { kind: "passage", cited, href, passage } : now)),
        () => setView((now) => (now.cited === cited ? { kind: "passage", cited, href, failed: true } : now)),
      );
    },
    [show],
  );

  const desk = useMemo(
    () => ({ users, customer, pick, latest, view, setView, open, toggle, width, setWidth, showFound, showPassage }),
    [users, customer, pick, latest, view, open, toggle, width, showFound, showPassage],
  );
  return <DeskContext.Provider value={desk}>{children}</DeskContext.Provider>;
}

// endregion

// region In the chat

// The customer the questions are narrowed to, searchable by id; empty for all.
function CustomerBox() {
  const { users, customer, pick } = useDesk();
  const [typed, setTyped] = useState(null); // null: not being edited
  const known = useMemo(() => new Set(users), [users]);

  const settle = (text) => {
    const id = /^\d+$/.test(text.trim()) ? Number(text.trim()) : null;
    if (text.trim() === "") pick(null);
    else if (id !== null && (known.has(id) || !users.length)) pick(id);
    setTyped(null);
  };
  return (
    // The composer moves a click anywhere in its bar to the question: a click in
    // this box stays here.
    <label className="desk-customer" onClick={(event) => event.stopPropagation()}>
      <span>Customer</span>
      <input
        list="desk-users"
        inputMode="numeric"
        placeholder="All customers: search a customer id"
        aria-label="Customer id; empty for all customers"
        value={typed ?? (customer === null ? "" : String(customer))}
        onFocus={() => setTyped("")}
        onChange={(event) => {
          const text = event.target.value;
          setTyped(text);
          // A suggestion that was picked arrives whole, not as typing: taken at
          // once. So is a typed id that no other id starts with.
          const id = Number(text);
          const picked = !String(event.nativeEvent.inputType ?? "").startsWith("insert") || event.nativeEvent.inputType === "insertReplacementText";
          if (known.has(id) && (picked || !users.some((u) => u !== id && String(u).startsWith(text)))) {
            settle(text);
            event.target.blur();
          }
        }}
        onKeyDown={(event) => {
          if (event.key !== "Enter") return;
          event.preventDefault();
          settle(event.currentTarget.value);
          event.currentTarget.blur();
        }}
        // Leaving the box takes what was typed, if it is a customer; left empty,
        // the customer stays as it was.
        onBlur={(event) => (event.target.value.trim() ? settle(event.target.value) : setTyped(null))}
      />
      <datalist id="desk-users">
        {users.map((id) => (
          <option key={id} value={id} />
        ))}
      </datalist>
      {customer !== null && (
        <button type="button" className="hw-ghost" onClick={() => pick(null)}>
          All customers
        </button>
      )}
    </label>
  );
}

// The start of the composer bar, before the question and Send: the customer box,
// then CopilotKit's own add button, which this slot otherwise holds alone.
function ComposerStart(props) {
  return (
    <>
      <CustomerBox />
      <CopilotChatInput.AddMenuButton {...props} />
    </>
  );
}

// CopilotKit's <CopilotChat /> props, which <HopsworksChat /> passes on as chatProps.
const COMPOSER = { input: { addMenuButton: ComposerStart } };

// Tells the agent which customer the question is about, as AG-UI context: the
// agent reads it as `context["user_id"]`. Rendered only while one is picked.
function Narrowed({ customer }) {
  useAgentContext({ description: "user_id", value: String(customer) });
  return null;
}

// The agent's find_events tool call, in the conversation: what it looked for and
// a button that lists what it found beside the chat.
function FoundEvents({ args, status, result }) {
  const { showFound } = useDesk();
  const running = useRef(status !== "complete");
  useEffect(() => {
    // listed once, when the call this page watched finishes: not for an old chat
    if (status === "complete" && running.current) {
      running.current = false;
      showFound(args);
    }
  }, [status, args, showFound]);
  const about = [args?.product, args?.event_type, args?.user_id && `customer ${args.user_id}`].filter(Boolean);
  // The result is cut short in the stream; its start says how many matched.
  const matched = /"matched":\s*(\d+)/.exec(typeof result === "string" ? result : JSON.stringify(result ?? ""));
  return (
    <div className="desk-found">
      <span>
        {status === "complete" ? "Looked up" : "Looking up"} events{about.length ? `: ${about.join(", ")}` : ""}
      </span>
      {status === "complete" && (
        <button type="button" onClick={() => showFound(args)}>
          {matched ? `${matched[1]} events found` : "Events found"}
        </button>
      )}
    </div>
  );
}

function AgentTools() {
  useRenderTool({ name: "find_events", render: (call) => <FoundEvents {...call} /> }, []);
  return null;
}

// Opens and closes the panel beside the chat, on the latest events.
function EventsButton() {
  const { open, toggle, setView } = useDesk();
  return (
    <button
      type="button"
      className="desk-all hw-ghost"
      aria-expanded={open}
      onClick={() => {
        setView({ kind: "latest" });
        toggle(!open);
      }}
    >
      {open ? "Hide events" : "Show events"}
    </button>
  );
}

// endregion

// region The panel beside the chat

function EventsTable({ events, withCustomer }) {
  const { pick } = useDesk();
  if (!events.length) return <p className="desk-none">No events.</p>;
  return (
    <table>
      <thead>
        <tr>
          {withCustomer && <th>Customer</th>}
          <th>When</th>
          <th>Event</th>
          <th>Product</th>
          <th>Amount</th>
        </tr>
      </thead>
      <tbody>
        {events.map((event, i) => (
          <tr key={i}>
            {withCustomer && (
              <td>
                <button type="button" title={`Narrow the chat to customer ${event.user_id}`} onClick={() => pick(event.user_id)}>
                  {event.user_id}
                </button>
              </td>
            )}
            <td>{when(event.event_time)}</td>
            <td>{titled(event.event_type)}</td>
            <td>{event.product_name}</td>
            <td>{event.amount ?? ""}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function panelOf(desk) {
  const { view, customer, latest } = desk;
  if (view.kind === "passage") {
    const { cited, passage } = view;
    return {
      title: `${cited.doc} · page ${cited.page}`,
      body: view.failed ? (
        <p className="desk-none">The passage could not be read.</p>
      ) : passage ? (
        <article className="desk-passage">
          <p>{passage.text}</p>
          <button type="button" onClick={() => desk.setView({ kind: "document", cited })}>
            Open the document
          </button>
        </article>
      ) : (
        <p className="desk-none">Reading…</p>
      ),
    };
  }
  if (view.kind === "document") {
    // The document itself, from this app, at the cited page: read beside the chat.
    const { cited } = view;
    const src = `api/document?${new URLSearchParams({ doc: cited.doc })}#page=${cited.page}`;
    return {
      title: `${cited.doc} · page ${cited.page}`,
      wide: true,
      body: (
        <div className="desk-document">
          <iframe title={cited.doc} src={src} />
          <a href={src} target="_blank" rel="noreferrer">
            Open in a new tab
          </a>
        </div>
      ),
    };
  }
  if (view.kind === "found") {
    const { args, found } = view;
    const about = [args?.product, args?.event_type].filter(Boolean).join(", ");
    const shown = found && found.events.length < found.matched ? `, the latest ${found.events.length} shown` : "";
    return {
      title: `Found${about ? ` for ${about}` : ""}`,
      note: found ? `${found.matched} events of ${found.customers} customers${shown}` : null,
      body: view.failed ? (
        <p className="desk-none">The events could not be read.</p>
      ) : found ? (
        <EventsTable events={found.events} withCustomer />
      ) : (
        <p className="desk-none">Reading…</p>
      ),
    };
  }
  return {
    title: customer === null ? "All customers · latest events" : `Customer ${customer} · latest events`,
    body: latest.failed ? (
      <p className="desk-none">The events could not be read.</p>
    ) : (
      <EventsTable events={latest.events} withCustomer={customer === null} />
    ),
  };
}

function Panel() {
  const desk = useDesk();
  const { open, toggle, view, setView, width, setWidth } = desk;
  const drag = useRef(null);
  // A document needs more room than a list of events: half the window, once.
  const reading = open && view.kind === "document";
  useEffect(() => {
    if (reading) setWidth((now) => Math.max(now, Math.round(Math.min(window.innerWidth / 2, window.innerWidth - 640))));
  }, [reading, setWidth]);
  if (!open) return null;

  // No narrower than it reads, no wider than leaves the chat its room.
  const fit = (px) => Math.round(Math.max(MIN_WIDTH, Math.min(px, window.innerWidth - 640)));
  const resize = (px) => {
    setWidth(fit(px));
    keep(KEPT_WIDTH, String(fit(px)));
  };
  const { title, note, body, wide } = panelOf(desk);
  return (
    <aside className="desk-panel" style={{ width }} aria-label="Events and passages">
      <div
        className="desk-grip"
        role="separator"
        aria-orientation="vertical"
        aria-label="Resize the panel"
        tabIndex={0}
        onPointerDown={(event) => {
          drag.current = { x: event.clientX, width };
          event.currentTarget.setPointerCapture(event.pointerId);
        }}
        onPointerMove={(event) => drag.current && resize(drag.current.width + drag.current.x - event.clientX)}
        onPointerUp={() => (drag.current = null)}
        onPointerCancel={() => (drag.current = null)}
        onKeyDown={(event) => {
          if (event.key === "ArrowLeft") resize(width + STEP);
          else if (event.key === "ArrowRight") resize(width - STEP);
        }}
      />
      <header>
        <div>
          <h2>{title}</h2>
          {note && <p>{note}</p>}
        </div>
        {view.kind !== "latest" && (
          <button type="button" className="hw-ghost" onClick={() => setView({ kind: "latest" })}>
            Latest events
          </button>
        )}
        <button type="button" className="hw-ghost" aria-label="Hide the panel" onClick={() => toggle(false)}>
          ✕
        </button>
      </header>
      <div className={wide ? "desk-whole" : "desk-scroll"}>{body}</div>
    </aside>
  );
}

// endregion

function HelpDesk() {
  const { customer, showPassage } = useDesk();
  return (
    <div className="desk">
      <HopsworksChat
        apiBase="chat/"
        headerEnd={<EventsButton />}
        chatProps={COMPOSER}
        onLinkClick={(event, link) => {
          // A citation is a link to its document, labelled with the passage: a
          // plain click reads the passage beside the chat instead.
          const cited = CITED.exec(event.target.closest?.("a")?.textContent?.trim() ?? "");
          if (!cited) return;
          if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
          event.preventDefault();
          showPassage({ doc: cited[1], page: cited[2], offset: cited[3] }, link.href);
        }}
      >
        <AgentTools />
        {customer !== null && <Narrowed customer={customer} />}
      </HopsworksChat>
      <Panel />
    </div>
  );
}

mount(
  <Desk>
    <HelpDesk />
  </Desk>,
);
