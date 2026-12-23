// The page of an ontology system's chat app: Hopsworks' chat page
// (@hopsworks/agent-chat, an AG-UI client on CopilotKit) with what the
// ontology adds. The chat is the package's: the conversation, the earlier
// ones, who is signed in, the agent's steps, the thumbs. The factory's app
// phase copies this file into the chat app's folder with the name of the
// system's app in place of <app>; the chat app builds it when it starts, and
// the system's app frames it as its Chat page.
//
// Added here: the questions a conversation starts from, a question handed
// over from the app's search, the steps of the app's chat by name, and,
// under a reply whose answer the app kept, that answer's query, chart or
// table as the app shows them.

import { useEffect, useRef, useState } from "react";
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
// conversation the page opens on.
function HandedOver() {
  const { config, threadId } = useChat();
  const { agent } = useAgent({ agentId: config.agentId });
  const { copilotkit } = useCopilotKit();
  const asked = useRef(false);
  useEffect(() => {
    const question = new URLSearchParams(location.search).get("ask")?.trim();
    if (!question || asked.current) return undefined;
    // Once the chat has put the agent on this conversation.
    const waiting = setInterval(() => {
      if (asked.current || agent.threadId !== threadId) return;
      asked.current = true;
      clearInterval(waiting);
      history.replaceState(null, "", location.pathname);
      agent.addMessage({ id: randomUUID(), role: "user", content: question });
      copilotkit.runAgent({ agent }).catch(() => {});
    }, 100);
    return () => clearInterval(waiting);
  }, [agent, copilotkit, threadId]);
  return null;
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

// A reply: its text, and under it the answer the app kept of it. The link
// the agent wrote to that answer is what any other client shows.
function Reply(props) {
  const content = props.message?.content;
  const kept = typeof content === "string" ? KEPT.exec(content) : null;
  if (!kept) return <AssistantMessage {...props} />;
  return (
    <>
      <AssistantMessage {...props} message={{ ...props.message, content: content.slice(0, kept.index) }} />
      <KeptAnswer conversation={kept[1]} message={kept[2]} />
    </>
  );
}

followTheme();
window.addEventListener("storage", followTheme);
document.documentElement.classList.toggle("framed", window.parent !== window);

mount(
  <HopsworksChat components={{ AssistantMessage: Reply }}>
    <StartingQuestions />
    <HandedOver />
    <Steps />
  </HopsworksChat>,
);
