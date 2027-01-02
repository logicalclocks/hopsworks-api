// The page of an ontology system's chat app: Hopsworks' chat page
// (@hopsworks/agent-chat, an AG-UI client on CopilotKit) with what the
// ontology adds. The chat is the package's: the conversation, the earlier
// ones, who is signed in, the agent's steps, the thumbs. The factory's app
// phase copies this file into the chat app's folder with the name of the
// system's app in place of <app>; the chat app builds it when it starts, and
// the system's app frames it as its Chat page.
//
// Added here: the session the system's app keeps the member's token under
// for the agent's questions, the questions a conversation starts from, a
// question handed over from the app's search, the steps of the app's chat by
// name, under a reply whose answer the app kept, that answer's query, chart or
// table as the app shows them, and, for a change the agent proposed to what
// every member's answers follow, the dialog the member confirms it in.

import { useCallback, useEffect, useRef, useState } from "react";
import {
  randomUUID,
  useAgent,
  useConfigureSuggestions,
  useCopilotKit,
  useRenderTool,
} from "@copilotkit/react-core/v2";
import { AssistantMessage, HopsworksChat, mount, useChat } from "@hopsworks/agent-chat/react";
import "./ontology.css";

// The system's app, beside this one under the Hopsworks app proxy.
const APP = "../<app>/";
// How many starting questions a new conversation offers.
const STARTING = 6;
// The link the agent ends a reply with when the app kept its answer
// (auto_ontology/agent/turn.py of the ontology app): the conversation and
// the answer's message.
const KEPT = /\n*\[[^\]\n]*\]\([^()\s]*#\/chat\?focus=([0-9a-f-]{36})&message=([0-9a-f-]{36})\)\s*$/;
// What the answer's frame says of its height (the app's AnswerView).
const ANSWER_HEIGHT = "ontology-answer-height";
// The link the agent writes to a change it proposed, which the app holds until
// the member confirms it (auto_ontology/agent/sources.py of the ontology app).
// Only links to kept answers follow it: one the model wrote in its own text is
// a link like any other.
const PROPOSED = /\n*\[[^\]\n]*\]\([^()\s]*#\/change\/([\w-]+)\)(?=(?:\s*\[[^\]\n]*\]\([^()\s]*#\/chat\?focus=[^()\s]*\))*\s*$)/;
// What the change's frame says of itself: its height, what became of the
// change, and when to close the dialog (the app's ChangeView).
const AGENT_CHANGE = "ontology-agent-change";
// How the row under the reply names each state of a change.
const CHANGE_STATES = {
  waiting: "A change waits for your confirmation.",
  applying: "The change is being made.",
  applied: "The change is made.",
  unchanged: "The change was confirmed, and the ontology did not allow it.",
  discarded: "The change is discarded.",
  gone: "The change does not wait any more.",
  unread: "The agent proposed a change, whose state could not be read.",
};
// How often the row reads again a change that is being made.
const APPLYING_MS = 3000;
// Where each run carries the session to the agent: its state, which the
// agent's trace does not record, unlike its context (SESSION_STATE in
// auto_ontology/agent/app.py of the ontology app).
const SESSION_STATE = "ontology_session";
// The app keeps a token for four minutes after the session's last renewal.
const RENEW_MS = 60_000;
// Until the app has given a session, a failed request is sent again after
// this long, doubled each time, until RENEW_MS takes over.
const RETRY_MS = 2_000;
// A request for the session that has not answered in this long has failed.
const REQUEST_MS = 10_000;
// How the app's reply starts when it keeps no token for the member, such as
// after it restarted (NO_AGENT_TOKEN in auto_ontology/server/authz.py of the
// ontology app): the page asks for a session again at once.
const NO_TOKEN = "The ontology app keeps no member token of yours";

// Light or dark as Hopsworks shows the app around this page: its user menu
// keeps the choice under these keys, and this page is on its origin.
function followTheme() {
  const read = (key) => {
    try {
      const raw = localStorage.getItem(key);
      return raw === null ? null : JSON.parse(raw);
    } catch {
      return null;
    }
  };
  const system = read("chakra-ui-color-mode-system") === true;
  const dark = system
    ? window.matchMedia?.("(prefers-color-scheme: dark)").matches
    : read("chakra-ui-color-mode") === "dark";
  document.documentElement.classList.toggle("dark", Boolean(dark));
  document.documentElement.classList.toggle("light", !dark);
}

// The session the system's app keeps the member's token under, made by the
// app's turn route, which the app proxy sends the token to: asked for when
// the page opens, every RENEW_MS and when the page is shown again, whose
// timers the browser may have slowed. The app renews the session it is
// given while it lives and makes a new one otherwise. A request that fails
// is not said here: the agent's reply says why the app refused its question.
// `settled` is set once the first request has ended, with a session or not,
// within REQUEST_MS; `renew` asks again now.
function useKeptSession() {
  const [session, setSession] = useState(null);
  const [settled, setSettled] = useState(false);
  const keeping = useRef(() => {});
  const renew = useCallback(() => keeping.current(), []);
  useEffect(() => {
    let current = true;
    let held = null;
    let retry = null;
    let wait = RETRY_MS;
    const keep = () =>
      fetch(`${APP}api/agent-chat/turn`, {
        method: "POST",
        credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(held ? { session: held } : {}),
        signal: AbortSignal.timeout(REQUEST_MS),
      })
        .then((response) => (response.ok ? response.json() : null))
        .catch(() => null)
        .then((kept) => {
          if (!current) return;
          if (typeof kept?.session === "string") {
            held = kept.session;
            setSession(kept.session);
          } else if (!held && retry === null && wait < RENEW_MS) {
            retry = setTimeout(() => {
              retry = null;
              keep();
            }, wait);
            wait *= 2;
          }
          setSettled(true);
        });
    const shown = () => {
      if (document.visibilityState === "visible") keep();
    };
    keeping.current = keep;
    keep();
    const timer = setInterval(keep, RENEW_MS);
    document.addEventListener("visibilitychange", shown);
    return () => {
      current = false;
      keeping.current = () => {};
      clearInterval(timer);
      clearTimeout(retry);
      document.removeEventListener("visibilitychange", shown);
    };
  }, []);
  return { session, settled, renew };
}

// The session in the agent's state, which every run sends: put back
// whenever the state changes, since CopilotKit empties it when the chat
// opens another conversation, and again as a run starts, since it does not
// always say so. A reply saying the app keeps no token for the
// member asks for a session again at once, rather than at the next renewal.
function Session({ session, renew }) {
  const { config, threadId } = useChat();
  const { agent } = useAgent({ agentId: config.agentId, updates: [] });
  useEffect(() => {
    const put = () => {
      if (session && agent.state?.[SESSION_STATE] !== session) {
        agent.setState({ ...agent.state, [SESSION_STATE]: session });
      }
    };
    const refused = ({ messages }) => {
      const reply = [...messages].reverse().find((message) => message.role === "assistant");
      if (typeof reply?.content === "string" && reply.content.startsWith(NO_TOKEN)) renew();
    };
    put();
    const { unsubscribe } = agent.subscribe({
      onStateChanged: put,
      onRunInitialized: ({ state }) => (session ? { state: { ...state, [SESSION_STATE]: session } } : undefined),
      onRunFinalized: refused,
    });
    return unsubscribe;
  }, [agent, session, threadId, renew]);
  return null;
}

// The questions the ontology suggested, the certified ones first, offered
// until the conversation's first message.
function StartingQuestions() {
  const { config } = useChat();
  const [questions, setQuestions] = useState([]);
  useEffect(() => {
    let current = true;
    fetch(`${APP}api/custom-analyses/suggestions?state=certified,suggested`, { credentials: "same-origin" })
      .then((response) => (response.ok ? response.json() : { data: [] }))
      .then((body) => {
        if (!current) return;
        const asked = (body.data || [])
          .slice()
          .sort((a, b) => Number(b.state === "certified") - Number(a.state === "certified"))
          .map((suggestion) => suggestion.structured_query?.question || suggestion.name)
          .filter(Boolean);
        setQuestions([...new Set(asked)].slice(0, STARTING));
      })
      .catch(() => {});
    return () => {
      current = false;
    };
  }, []);
  useConfigureSuggestions(
    questions.length > 0
      ? {
          suggestions: questions.map((question) => ({ title: question, message: question })),
          available: "before-first-message",
          consumerAgentId: config.agentId,
        }
      : null,
    [config.agentId, questions],
  );
  return null;
}

// A question the app's search handed over (?ask=), asked once in the
// conversation the page opens on: with the session, or without one once the
// first request for it has failed, so that the agent's reply says why the
// app refused it rather than the question waiting for good.
function HandedOver({ session, settled }) {
  const { config, threadId } = useChat();
  const { agent } = useAgent({ agentId: config.agentId });
  const { copilotkit } = useCopilotKit();
  const asked = useRef(false);
  useEffect(() => {
    const question = new URLSearchParams(location.search).get("ask")?.trim();
    if (!question || asked.current) return undefined;
    // Once the chat has put the agent on this conversation.
    const waiting = setInterval(() => {
      const ready = session ? agent.state?.[SESSION_STATE] === session : settled;
      if (asked.current || agent.threadId !== threadId || !ready) return;
      asked.current = true;
      clearInterval(waiting);
      history.replaceState(null, "", location.pathname);
      agent.addMessage({ id: randomUUID(), role: "user", content: question });
      copilotkit.runAgent({ agent }).catch(() => {});
    }, 100);
    return () => clearInterval(waiting);
  }, [agent, copilotkit, threadId, session, settled]);
  return null;
}

// The session, kept once for both the agent's state and a handed-over question.
function KeptSession() {
  const { session, settled, renew } = useKeptSession();
  return (
    <>
      <Session session={session} renew={renew} />
      <HandedOver session={session} settled={settled} />
    </>
  );
}

const parsed = (value) => {
  if (value && typeof value === "object") return value;
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
};
// What a step found, from the start of its result: the rest may be cut short.
const foundBy = (result) => {
  const whole = parsed(result)?.found;
  if (whole) return whole;
  const start = /^\{"found": "((?:[^"\\]|\\.)*)/.exec(typeof result === "string" ? result : "");
  return start ? start[1].replace(/\\(.)/g, "$1") : null;
};

// A step of the app's chat (the agent reports each as a tool call): its
// name as the app labels it, and what it found once it is done.
function Step({ name, args, status, result }) {
  const done = status === "complete";
  const found = done ? foundBy(result) : null;
  return (
    <div className="onto-step" data-done={done}>
      <span className="onto-step-mark" aria-hidden="true">
        {done ? "✓" : "…"}
      </span>
      <span className="onto-step-name">{parsed(args)?.step || name}</span>
      {found && <span className="onto-step-found">{found}</span>}
    </div>
  );
}

function Steps() {
  useRenderTool({ name: "*", render: (call) => <Step {...call} /> }, []);
  return null;
}

// The answer the app kept, as the app shows it: its own page of that
// answer, in a frame as tall as the answer.
function KeptAnswer({ conversation, message }) {
  const frame = useRef(null);
  const [height, setHeight] = useState(0);
  useEffect(() => {
    const sized = (event) => {
      if (event.origin !== location.origin || event.source !== frame.current?.contentWindow) return;
      if (event.data?.type === ANSWER_HEIGHT && Number.isFinite(event.data.height)) {
        setHeight(Math.max(0, Math.ceil(event.data.height)));
      }
    };
    window.addEventListener("message", sized);
    return () => window.removeEventListener("message", sized);
  }, []);
  return (
    <iframe
      ref={frame}
      className="onto-answer"
      title="The answer's query and result"
      src={`${APP}#/answer/${conversation}/${message}`}
      style={{ height }}
    />
  );
}

// Whether this tab has yet to open the dialog of the change `id` by itself,
// which it does once: a member who closed it opens it from the row.
function firstShown(id) {
  const key = `${AGENT_CHANGE}:${id}`;
  try {
    if (sessionStorage.getItem(key)) return false;
    sessionStorage.setItem(key, "1");
  } catch {
    return false;
  }
  return true;
}

// A change the agent proposed: a row that says what became of it, and the
// dialog that shows it, the app's own page of the change in a frame. That page
// has the buttons: the app takes the member's word there and not from here.
function ProposedChange({ id }) {
  const dialog = useRef(null);
  const frame = useRef(null);
  const [state, setState] = useState(null);
  const [open, setOpen] = useState(false);
  const [height, setHeight] = useState(0);
  const mounted = useRef(true);
  // The state the app has the change in: another tab may have decided it.
  const read = useCallback(async () => {
    let found = null;
    try {
      const response = await fetch(`${APP}api/agent/changes/${id}`, { credentials: "same-origin" });
      if (response.ok) found = (await response.json()).data.state;
      else if (response.status === 404) found = "gone";
    } catch {
      // Said below as not read.
    }
    if (mounted.current) setState((before) => found ?? before ?? "unread");
    return found;
  }, [id]);
  useEffect(() => {
    mounted.current = true;
    read().then((found) => {
      if (mounted.current && found === "waiting" && firstShown(id)) setOpen(true);
    });
    const seen = () => {
      if (!document.hidden) read();
    };
    document.addEventListener("visibilitychange", seen);
    return () => {
      mounted.current = false;
      document.removeEventListener("visibilitychange", seen);
    };
  }, [id, read]);
  useEffect(() => {
    if (state !== "applying") return undefined;
    const reading = setInterval(read, APPLYING_MS);
    return () => clearInterval(reading);
  }, [state, read]);
  useEffect(() => {
    if (open) dialog.current?.showModal();
    else dialog.current?.close();
  }, [open]);
  useEffect(() => {
    const told = (event) => {
      if (event.origin !== location.origin || event.source !== frame.current?.contentWindow) return;
      if (event.data?.type !== AGENT_CHANGE) return;
      if (Number.isFinite(event.data.height)) setHeight(Math.max(0, Math.ceil(event.data.height)));
      if (CHANGE_STATES[event.data.state]) setState(event.data.state);
      if (event.data.close) setOpen(false);
    };
    window.addEventListener("message", told);
    return () => window.removeEventListener("message", told);
  }, []);
  if (!state) return null;
  // Closed while the change is being made, the frame does not say what came of it.
  const closed = () => {
    setOpen(false);
    read();
  };
  return (
    <div className="onto-change">
      <span>{CHANGE_STATES[state]}</span>
      {state !== "gone" && (
        <button type="button" className={state === "waiting" ? "onto-change-waits" : undefined} onClick={() => setOpen(true)}>
          {state === "waiting" ? "Review" : "Show"}
        </button>
      )}
      <dialog ref={dialog} aria-label="The change the agent proposes" onClose={closed}>
        {open && <iframe ref={frame} title="The change the agent proposes" src={`${APP}#/change/${id}`} style={{ height }} />}
      </dialog>
    </div>
  );
}

// A reply: its text, and under it the change it proposed and the answer the
// app kept of it. The links the agent wrote to them are what any other client
// shows.
function Reply(props) {
  const content = typeof props.message?.content === "string" ? props.message.content : "";
  const kept = KEPT.exec(content);
  const said = kept ? content.slice(0, kept.index) : content;
  const proposed = PROPOSED.exec(said);
  if (!kept && !proposed) return <AssistantMessage {...props} />;
  const text = proposed ? said.replace(PROPOSED, "") : said;
  return (
    <>
      <AssistantMessage {...props} message={{ ...props.message, content: text }} />
      {proposed && <ProposedChange key={proposed[1]} id={proposed[1]} />}
      {kept && <KeptAnswer conversation={kept[1]} message={kept[2]} />}
    </>
  );
}

followTheme();
window.addEventListener("storage", followTheme);
document.documentElement.classList.toggle("framed", window.parent !== window);

mount(
  <HopsworksChat components={{ AssistantMessage: Reply }}>
    <KeptSession />
    <StartingQuestions />
    <Steps />
  </HopsworksChat>,
);
