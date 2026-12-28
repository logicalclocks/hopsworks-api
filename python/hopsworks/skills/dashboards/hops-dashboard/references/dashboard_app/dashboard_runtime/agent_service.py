"""The Ask agent as a service of the dashboard app: its own ASGI app, mounted at /agent.

    GET  /agent/status   the model the agent answers with, or why it has none
    POST /agent/ask      {question, page, filters, panels, history} -> {answer, panels, tool_calls}

Nothing of it runs between questions: a question runs the loop of `ask.ask` once, on a server thread.
The model is the app's on the project's LLM gateway (the one picked for the app, or the project
default), called with the app's own serving key. At most MAX_CONCURRENT questions run at once.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from typing import Any, Callable

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import ask as agent
from . import traces
from .content import Dashboard
from .data import FilterError, Runner


LLM_TIMEOUT_S = 90
# A Data owner can set the project default model while the app runs: the LLM is looked up again after this long.
LLM_SECONDS = 300
MAX_CONCURRENT = 4
QUEUE_WAIT_S = 30

_logger = logging.getLogger(__name__)


class Question(BaseModel):
    question: str = Field(min_length=1, max_length=agent.MAX_QUESTION_CHARS)
    page: str = Field(min_length=1, max_length=100)
    filters: dict[str, Any] = Field(default_factory=dict)
    panels: list[str] = Field(default_factory=list, max_length=50)
    history: list[dict[str, Any]] = Field(default_factory=list, max_length=20)
    # The browser's id for the conversation, new on every page load and Clear: the traces group its turns by it.
    conversation: str | None = Field(default=None, max_length=64, pattern=r"^[A-Za-z0-9-]+$")


class Gateway:
    """The app's model on the project's LLM gateway, looked up again every LLM_SECONDS."""

    def __init__(self, project: Callable[[], Any]):
        self._project = project
        self._found: dict[str, Any] = {}
        self._lock = threading.Lock()

    def lookup(self) -> tuple[Any, str | None, str | None, str | None]:
        """`(client, model, resolved, None)`, or `(None, None, None, why)` when the app has no usable model."""
        with self._lock:
            if self._found.get("until", 0) < time.monotonic():
                self._found["value"] = self._look_up()
                self._found["until"] = time.monotonic() + LLM_SECONDS
            return self._found["value"]

    def _look_up(self) -> tuple[Any, str | None, str | None, str | None]:
        from hsml.client.exceptions import ModelServingException

        try:
            serving = self._project().get_model_serving()
            client, model = serving.get_workload_llm_client(timeout=LLM_TIMEOUT_S)
            # One attempt, so a question waits at most LLM_TIMEOUT_S a model call, as the plan bounds it.
            client = client.with_options(max_retries=0)
        except ModelServingException as exc:  # the gateway off, or no default model
            return None, None, None, str(exc)
        except Exception:
            # Its text can hold a raw backend response, which the page would show.
            _logger.exception("Could not look up the app's LLM")
            return None, None, None, "The app's LLM could not be looked up; the app's log says why."
        return client, model, _resolved(serving, model), None

    def chat(
        self, messages: list[dict[str, Any]], tools: list[dict[str, Any]] | None, require: bool = False
    ) -> dict[str, Any]:
        """One reply of the model as `{content, tool_calls}`, calling a tool if `require` and the model allows that.

        Raises `ask.ToolsRefused` when the model will not take the tools.
        """
        import openai

        client, model, resolved, problem = self.lookup()
        if problem:
            raise HTTPException(503, problem)
        name = resolved or model
        options: dict[str, Any] = dict(_temperature(name))
        if tools:
            options.update(_reasoning(name), tools=tools)
            if require:
                options["tool_choice"] = "required"
        elif _reasoning(name):
            # The same model without tools may reason, which its arithmetic over a panel's rows needs.
            options["reasoning_effort"] = "low"
        try:
            with traces.span(f"chat {name}", traces.llm_attributes(name, messages)) as llm_span:
                reply = client.chat.completions.create(model=model, messages=messages, **options)
                message = reply.choices[0].message
                calls = [
                    {"id": c.id, "type": "function", "function": {"name": c.function.name, "arguments": c.function.arguments}}
                    for c in message.tool_calls or []
                ]
                traces.llm_reply(llm_span, message.content or "", calls, getattr(reply, "usage", None))
        except openai.BadRequestError as exc:
            refused_tools = "tool" in str(exc).lower()
            if require and tools and refused_tools:
                # Not every model behind the gateway takes a required tool call; the reply then decides.
                return self.chat(messages, tools)
            if tools and refused_tools:
                raise agent.ToolsRefused() from exc
            # The provider's text can quote the prompt, which never goes to the log.
            _logger.warning("The LLM %s refused the request: %s %s", model, type(exc).__name__, exc.status_code)
            raise HTTPException(502, "The LLM refused the question; the app's log has the detail.") from exc
        except Exception as exc:
            status = getattr(exc, "status_code", None)
            _logger.warning("The LLM %s did not answer: %s %s", model, type(exc).__name__, status or "")
            raise HTTPException(
                502,
                (f"The LLM answered {status}" if status else "The LLM did not answer") + "; the app's log has the detail.",
            ) from exc
        return {"content": message.content or "", "tool_calls": calls}


def _resolved(serving: Any, model: str) -> str:
    """The id that `default` stands for on the project's LLM gateway, or `model` as given."""
    if model.strip().lower() != "default":
        return model
    try:
        pick = serving.get_llm_models().get("default_model") or {}
    except Exception:
        _logger.warning("Could not look up the default LLM; no reasoning effort is sent")
        return model
    return str(pick.get("id") or model)


def _temperature(model: str) -> dict[str, float]:
    """Temperature 0 for repeatable answers, left out for OpenAI's reasoning models, which set their own sampling."""
    name = model.strip().lower().rsplit("/", 1)[-1]
    if name == "default" or re.match(r"(o[134]|gpt-[56])([.-]|$)", name):
        return {}
    return {"temperature": 0}


def _reasoning(model: str) -> dict[str, str]:
    """`reasoning_effort: none` for the OpenAI models that take function tools on chat completions only without reasoning.

    GPT-5.1 and later and GPT-6 Luna and Terra reason by default and refuse tools otherwise (400); GPT-6 Sol and Astra refuse `none`.
    """
    name = model.strip().lower().rsplit("/", 1)[-1]
    if name.startswith("gpt-6"):
        return {} if "-sol" in name or "-astra" in name else {"reasoning_effort": "none"}
    if re.match(r"gpt-5\.[1-9]", name):
        return {"reasoning_effort": "none"}
    return {}


def build(dashboard: Dashboard, runner: Runner, gateway: Any) -> FastAPI:
    """The agent's ASGI app; `gateway` has `lookup()` and `chat(messages, tools)` as `Gateway` does."""
    service = FastAPI(title="Ask", docs_url=None, redoc_url=None, openapi_url=None)
    slots = threading.BoundedSemaphore(MAX_CONCURRENT)
    traces.setup()

    @service.get("/status")
    def status() -> dict:
        """The model the agent answers with, or why there is none."""
        _, model, resolved, problem = gateway.lookup()
        shown = resolved if resolved and resolved != "default" else "the project default model"
        return {"available": problem is None, "model": None if problem else shown, "problem": problem}

    @service.post("/ask")
    def ask(body: Question) -> dict:
        """The answer to a question about a page, from the selected panels' data and what the agent reads."""
        with traces.turn(dashboard.title, body.question, body.page, body.panels, body.filters, body.conversation) as turn:
            reply = answer(body)
            traces.answered(turn, reply["answer"], reply["tool_calls"])
            return reply

    def answer(body: Question) -> dict:
        page = dashboard.pages.get(body.page)
        if page is None:
            raise HTTPException(404, f"No page {body.page}")
        _, model, resolved, problem = gateway.lookup()
        if problem:
            raise HTTPException(503, f"The app has no LLM on the project's LLM gateway: {problem}")
        if not slots.acquire(timeout=QUEUE_WAIT_S):
            raise HTTPException(429, "Too many questions at once; ask again in a moment.")
        try:
            return agent.ask(
                dashboard,
                runner,
                page,
                body.question,
                body.filters,
                body.panels,
                body.history,
                gateway.chat,
                answer_without_tools=bool(_reasoning(resolved or model or "")),
            )
        except (agent.AskError, FilterError) as exc:
            raise HTTPException(400, str(exc)) from exc
        except HTTPException:
            raise
        except Exception as exc:
            _logger.exception("A question about %s failed", body.page)
            raise HTTPException(500, "The question could not be answered; the app's log has the detail.") from exc
        finally:
            slots.release()

    return service
