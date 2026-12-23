"""Ready-made summarizers for :class:`ManagedMemoryService`.

The SDK owns *when* to summarize (the trigger, the fold cutoff, the
transaction); the model call itself is yours, so the SDK stays LLM-agnostic.
A summarizer is any callable::

    (previous_summary: str | None, turns: list[Turn]) -> str

sync or async. This module ships five so the common cases are a single line:
:func:`anthropic_summarizer` for Claude, :func:`claude_agents_summarizer` for
Claude through Claude Code on the login a deployment holds (which
:func:`anthropic_summarizer` falls back to by itself), :func:`openai_summarizer`
for OpenAI and for anything that speaks its chat-completions API (vLLM, Ollama,
a LiteLLM proxy, Azure, most hosted models) through ``base_url``, and
:func:`hopsworks_summarizer` for an LLM deployed in Hopsworks itself, found by
name with no key to configure, and :func:`gateway_summarizer` for the model the
project's LLM gateway gives the workload, the one the agent itself answers with.
Anything else — a rules-based compactor, a provider with its own SDK — is just a
function with that shape.
"""

from __future__ import annotations

import logging
import os

from hopsworks_apigen import public

from .. import _claude_code


log = logging.getLogger(__name__)

DEFAULT_MODEL = "claude-haiku-5-5"
#: The model :func:`claude_agents_summarizer` runs on: an alias the bundled Claude Code
#: resolves to its current Haiku, rather than an id a build may predate.
CLAUDE_CODE_DEFAULT_MODEL = "haiku"

SYSTEM_PROMPT = """\
You maintain a running summary of a conversation between a user and an AI \
agent. You will be given the summary so far (which may be empty) and the turns \
that have happened since. Return an updated summary that folds the new turns \
into the old one.

Write for the agent that will read this as its only memory of the earlier \
conversation:

- Keep facts the user stated about themselves, their data, their goals, and \
their preferences. These are the whole point — losing one means the agent \
asks again.
- Keep decisions, conclusions, and anything the user corrected you on.
- Keep unresolved threads: open questions, things the user said they would \
come back to.
- Drop pleasantries, restatements, and detail that no longer changes what the \
agent would do next.
- Write plain prose or short bullets. No preamble, no "here is the summary", \
no meta-commentary about summarizing.

Stay under roughly 400 words. When the summary is at risk of growing past \
that, compress the oldest material further rather than dropping recent \
material.\
"""


def _format_turns(turns) -> str:
    return "\n\n".join(f"{t['role']}: {t['content']}" for t in turns)


def _user_message(previous: str | None, turns) -> str:
    prior = previous or "(none — this is the first summary)"
    return (
        f"<summary_so_far>\n{prior}\n</summary_so_far>\n\n"
        f"<new_turns>\n{_format_turns(turns)}\n</new_turns>\n\n"
        "Return the updated summary."
    )


def _key_resolver(api_key: str | None, env_var: str, api_key_secret: str | None):
    """Explicit key → the environment → the Hopsworks secret.

    Resolved on first use rather than at construction so importing never
    reaches for a credential. The secret hop is how a deployment reuses the key
    its agent already has for its own model instead of provisioning a second
    one for summarization.
    """

    def resolve() -> str | None:
        if api_key:
            return api_key
        env = os.environ.get(env_var)
        if env:
            return env
        secret = api_key_secret or os.environ.get(f"{env_var}_SECRET_NAME")
        if not secret:
            return None
        try:
            import hopsworks

            return hopsworks.get_secrets_api().get(secret)
        except Exception:  # noqa: BLE001 — fall through to the SDK's own resolution
            log.exception("Could not read the key from Hopsworks secret %s", secret)
            return None

    return resolve


@public
def anthropic_summarizer(
    model: str = DEFAULT_MODEL,
    *,
    api_key: str | None = None,
    api_key_secret: str | None = None,
    max_tokens: int = 1024,
    system_prompt: str = SYSTEM_PROMPT,
):
    """An async summarizer backed by the Claude API.

        memory = ManagedMemoryService(summarize=anthropic_summarizer())

    Requires ``pip install anthropic``.

    The key is resolved once, on first use rather than at construction, so
    importing this never reaches for a credential: explicit ``api_key`` →
    ``ANTHROPIC_API_KEY`` → the Hopsworks secret named by ``api_key_secret`` (or
    ``ANTHROPIC_API_KEY_SECRET_NAME``). That last hop is how a deployment reuses
    the same secret the agent already uses for its own model, instead of
    provisioning a second one for summarization.

    Defaults to Haiku 5.5: this is a bounded rewrite of text the agent already
    produced, and the cost lands on every Nth turn of every conversation. Pass
    ``model=`` for anything else. Not on Claude? See :func:`openai_summarizer`.

    A deployment that holds no key but the Claude Code login the user connected
    (``CLAUDE_CODE_OAUTH_TOKEN``) summarizes through Claude Code instead, as
    :func:`claude_agents_summarizer` does: the same prompt, on the login's current
    Haiku when ``model`` is the default and on ``model`` otherwise, with
    ``max_tokens`` left to Claude Code. The login is honoured by Claude Code alone, so
    it never goes on the API client.
    """
    try:
        import anthropic  # noqa: F401
    except ImportError as err:
        raise ImportError(
            "anthropic_summarizer requires the Anthropic SDK: pip install anthropic"
        ) from err

    client = None
    through_claude_code = None
    _resolve_key = _key_resolver(api_key, "ANTHROPIC_API_KEY", api_key_secret)

    async def summarize(previous: str | None, turns) -> str:
        nonlocal client, through_claude_code
        if client is None and through_claude_code is None:
            key = _resolve_key()
            if not key and _claude_code._login():
                log.info(
                    "No Anthropic API key; summarizing through Claude Code on the "
                    "login the deployment holds"
                )
                through_claude_code = claude_agents_summarizer(
                    CLAUDE_CODE_DEFAULT_MODEL if model == DEFAULT_MODEL else model,
                    system_prompt=system_prompt,
                )
            else:
                import anthropic

                client = (
                    anthropic.AsyncAnthropic(api_key=key)
                    if key
                    else anthropic.AsyncAnthropic()
                )
        if through_claude_code is not None:
            return await through_claude_code(previous, turns)

        messages = [{"role": "user", "content": _user_message(previous, turns)}]

        async def ask(limit: int) -> tuple[str, bool]:
            response = await client.messages.create(
                model=model,
                max_tokens=limit,
                system=system_prompt,
                messages=messages,
                extra_body=_anthropic_effort(model),
            )
            text = "".join(
                block.text for block in response.content if block.type == "text"
            ).strip()
            return text, getattr(response, "stop_reason", None) == "max_tokens"

        return await _within_budget(ask, max_tokens)

    return summarize


def _anthropic_effort(model: str) -> dict | None:
    """The effort to ask of a Claude model, as extra request fields; None for none.

    Claude 5 models think by default, and their thinking counts against ``max_tokens``, so a
    summary could be cut off. A rewrite needs little thought, so they get ``low``.
    Earlier models think only when asked. The field goes in ``extra_body`` because the
    Anthropic SDK takes ``output_config`` as an argument only from 0.77 onwards.
    """
    if _claude_major_version(model) >= 5:
        return {"output_config": {"effort": "low"}}
    return None


def _claude_major_version(model: str) -> int:
    """The major version in a Claude model id, 5 for claude-haiku-5-5; 0 when it names none."""
    name = model.strip().lower().rsplit("/", 1)[-1]
    if "claude-" not in name:
        return 0
    for part in name.split("claude-", 1)[1].split("-"):
        if part.isdigit():
            return int(part)
    return 0


async def _within_budget(ask, max_tokens: int) -> str:
    """The summary ``ask(limit)`` writes, with the budget doubled when it runs out.

    ``ask`` returns the text and whether the model stopped at the limit. A thinking model
    spends part of the budget before it writes, and a summary cut off there must not
    replace the history. Failing at once would not help either: the next turn retries the
    same batch, longer. So the budget doubles, as the judges' does, up to four times
    ``max_tokens``, and only then the summary fails.
    """
    limit = max_tokens
    while True:
        text, cut_off = await ask(limit)
        if not cut_off:
            return text
        if limit >= max_tokens * 4:
            raise RuntimeError(
                f"the summary ran out of output tokens at {limit} and is not saved"
            )
        log.info(
            "the summary ran out of output tokens at %d; asking again with %d",
            limit,
            limit * 2,
        )
        limit *= 2


@public
def claude_agents_summarizer(
    model: str = CLAUDE_CODE_DEFAULT_MODEL,
    *,
    system_prompt: str = SYSTEM_PROMPT,
    effort: str | None = None,
):
    """An async summarizer that runs through Claude Code, on the login the deployment holds.

        memory = ManagedMemoryService(summarize=claude_agents_summarizer())

    Requires ``pip install claude-agent-sdk``.

    For an agent that runs on the Claude Code login the user connected rather
    than on an API key: the login (``CLAUDE_CODE_OAUTH_TOKEN``, from ``claude
    setup-token``) is honoured by Claude Code alone, so each summary is one
    Claude Code session with every built-in tool off and nothing read from the
    pod's settings, the same prompt the other summarizers send.
    :func:`anthropic_summarizer` reaches for this by itself when it finds no key
    but the login, so an agent written for the API keeps working when deployed on
    the login; name this one to be explicit, or to pick ``effort``.

    ``model`` is an alias the bundled Claude Code resolves (``haiku``, ``sonnet``,
    ``opus``) or a full id that build knows; the alias is the default because a
    build answers an id it predates with a 400.
    """
    try:
        import claude_agent_sdk  # noqa: F401
    except ImportError as err:
        raise ImportError(
            "claude_agents_summarizer requires the Claude Agent SDK: "
            "pip install claude-agent-sdk"
        ) from err

    async def summarize(previous: str | None, turns) -> str:
        return await _claude_code._reply(
            _user_message(previous, turns),
            model=model,
            system_prompt=system_prompt,
            effort=effort,
        )

    return summarize


OPENAI_DEFAULT_MODEL = "gpt-6-luna"


@public
def openai_summarizer(
    model: str = OPENAI_DEFAULT_MODEL,
    *,
    base_url: str | None = None,
    api_key: str | None = None,
    api_key_secret: str | None = None,
    max_tokens: int = 1024,
    system_prompt: str = SYSTEM_PROMPT,
    **client_kwargs,
):
    """An async summarizer over the OpenAI chat-completions API.

        memory = ManagedMemoryService(summarize=openai_summarizer())

    Requires ``pip install openai``.

    ``base_url`` points it at any server that speaks the same API — a vLLM or
    Ollama instance in the cluster, a LiteLLM proxy, Azure, a hosted model —
    with ``model`` naming what that server serves::

        openai_summarizer("llama-3.1-8b", base_url="http://vllm.default:8000/v1", api_key="none")

    Extra keyword arguments (``default_headers``, ``timeout``, ...) go to the
    ``AsyncOpenAI`` client. The key resolves once, on first use: explicit
    ``api_key`` → ``OPENAI_API_KEY`` → the Hopsworks secret named by
    ``api_key_secret`` (or ``OPENAI_API_KEY_SECRET_NAME``), so a deployment can
    reuse the secret its agent already holds. ``OPENAI_BASE_URL`` is honoured
    by the SDK itself when ``base_url`` is not given.

    Defaults to gpt-6-luna for the same reason the Claude one defaults to
    Haiku: a bounded rewrite that lands on every Nth turn of every conversation.
    """
    try:
        import openai  # noqa: F401
    except ImportError as err:
        raise ImportError(
            "openai_summarizer requires the OpenAI SDK: pip install openai"
        ) from err

    client = None
    _resolve_key = _key_resolver(api_key, "OPENAI_API_KEY", api_key_secret)

    async def summarize(previous: str | None, turns) -> str:
        nonlocal client
        if client is None:
            import openai

            kwargs = dict(client_kwargs)
            if base_url:
                kwargs["base_url"] = base_url
            key = _resolve_key()
            if key:
                kwargs["api_key"] = key
            client = openai.AsyncOpenAI(**kwargs)

        return await _chat_completion(
            client,
            model,
            max_tokens,
            system_prompt,
            previous,
            turns,
            token_limit=_openai_token_limit(model),
            reasoning_effort=_openai_reasoning_effort(model),
        )

    return summarize


def _openai_token_limit(model: str) -> str:
    """The token-limit parameter an OpenAI model accepts.

    The reasoning models (the o-series and GPT-5 onwards) reject ``max_tokens`` with a 400 and take ``max_completion_tokens`` instead.
    """
    name = model.strip().lower().rsplit("/", 1)[-1]
    if name.startswith(("o1", "o3", "o4", "gpt-5", "gpt-6")):
        return "max_completion_tokens"
    return "max_tokens"


def _openai_reasoning_effort(model: str) -> str | None:
    """The reasoning effort to ask of an OpenAI model, or None to leave its default.

    GPT-6 models reason at ``medium`` by default, and their reasoning counts against the
    completion budget, so a summary could run out of tokens before it is written. A
    rewrite needs no reasoning: Luna and Terra take ``none``, while Sol and Astra reject it
    and get ``low``, their lowest. Earlier models keep their default.
    """
    name = model.strip().lower().rsplit("/", 1)[-1]
    if not name.startswith("gpt-6"):
        return None
    if "-sol" in name or "-astra" in name:
        return "low"
    return "none"


async def _chat_completion(
    client,
    model,
    max_tokens,
    system_prompt,
    previous,
    turns,
    token_limit="max_tokens",
    reasoning_effort=None,
):
    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": _user_message(previous, turns)},
    ]

    async def ask(limit: int) -> tuple[str, bool]:
        # In extra_body: the OpenAI SDK takes max_completion_tokens as an argument only
        # from 1.45, and reasoning_effort only from 1.58.
        body = {token_limit: limit}
        if reasoning_effort is not None:
            body["reasoning_effort"] = reasoning_effort
        response = await client.chat.completions.create(
            model=model, messages=messages, extra_body=body
        )
        choice = response.choices[0]
        text = (choice.message.content or "").strip()
        return text, getattr(choice, "finish_reason", None) == "length"

    return await _within_budget(ask, max_tokens)


def _resolve_hopsworks_deployment(deployment) -> tuple[str, str, str | bool]:
    """The OpenAI base URL, gateway key and TLS verify setting of an LLM deployment.

    ``deployment`` is a name or a ``Deployment`` object. Blocking: it logs in (a no-op when already connected, and inside a
    deployment pod the environment carries everything) and reads the model
    serving API, so callers run it in a thread.
    """
    import hopsworks
    from hopsworks_common.client import istio

    serving = hopsworks.login().get_model_serving()
    if isinstance(deployment, str):
        found = serving.get_deployment(deployment)
        if found is None:
            raise ValueError(f"No deployment named {deployment!r} in this project")
        deployment = found
    base_url = deployment.get_openai_url()
    if base_url is None:
        raise ValueError(
            f"Deployment {deployment.name!r} has no OpenAI-compatible endpoint: "
            "hopsworks_summarizer needs an LLM (vLLM) deployment reachable "
            "through the inference gateway"
        )
    gateway = istio._get_instance()
    return base_url, gateway._auth._token, gateway._verify


@public
def hopsworks_summarizer(
    deployment,
    model: str | None = None,
    *,
    max_tokens: int = 1024,
    system_prompt: str = SYSTEM_PROMPT,
    **client_kwargs,
):
    """An async summarizer on an LLM deployed in Hopsworks, by name.

        memory = ManagedMemoryService(summarize=hopsworks_summarizer("my-llm"))

    Requires ``pip install openai``. The deployment is an LLM (vLLM)
    deployment in the same project; pass its name or the ``Deployment``
    object. Everything else is resolved on first use, so an agent pod needs
    no key at all: the endpoint comes from the model serving API, the
    request goes through the inference gateway with the serving API key the
    pod already holds (or the logged-in user's key outside the cluster), and
    ``model`` defaults to the one model the deployment lists. Pass ``model``
    when the deployment serves more than one, or when its ``/models`` route
    is not reachable.

    Extra keyword arguments go to the ``AsyncOpenAI`` client. Resolution
    failures surface as a logged, retried summarizer failure like any other:
    the conversation keeps working, the history just does not fold.
    """
    try:
        import openai  # noqa: F401
    except ImportError as err:
        raise ImportError(
            "hopsworks_summarizer requires the OpenAI SDK: pip install openai"
        ) from err

    client = None
    served = model

    async def summarize(previous: str | None, turns) -> str:
        nonlocal client, served
        if client is None:
            import asyncio

            import httpx
            import openai

            base_url, token, verify = await asyncio.to_thread(
                _resolve_hopsworks_deployment, deployment
            )
            kwargs = dict(client_kwargs)
            kwargs.setdefault("http_client", httpx.AsyncClient(verify=verify))
            # the gateway reads "ApiKey", which replaces the SDK's own Bearer header
            headers = {"Authorization": "ApiKey " + token}
            headers.update(kwargs.pop("default_headers", None) or {})
            client = openai.AsyncOpenAI(
                base_url=base_url,
                api_key="hopsworks",  # required by the SDK, never sent
                default_headers=headers,
                **kwargs,
            )
        if served is None:
            models = (await client.models.list()).data
            if not models:
                raise ValueError("The deployment lists no models; pass model=")
            served = models[0].id
        return await _chat_completion(
            client, served, max_tokens, system_prompt, previous, turns
        )

    return summarize


def _resolve_gateway(model: str | None) -> tuple[str, str, str, str, object]:
    """The OpenAI base URL, key, model, model family and TLS verify setting of the workload's LLM.

    The model is ``model``, else the one Hopsworks gave the workload on the project's LLM gateway.
    The family is the model's own name, which says what parameters it takes: for ``default`` it is the project's default model.
    Blocking: it logs in (a no-op when already connected) and reads the model serving API, so callers run it in a thread.
    """
    import os
    import ssl

    import hopsworks
    from hopsworks_common import client as hopsworks_client

    serving = hopsworks.login().get_model_serving()
    workload, picked = serving.get_workload_llm_client()
    served = model or picked
    family = served
    if served == "default":
        default = serving.get_llm_models().get("default_model") or {}
        family = default.get("id") or served
    verify = hopsworks_client._get_instance()._verify
    if isinstance(verify, str):
        # A trust store may be a directory of certificates, which cafile rejects.
        if os.path.isdir(verify):
            verify = ssl.create_default_context(capath=verify)
        else:
            verify = ssl.create_default_context(cafile=verify)
    return str(workload.base_url), workload.api_key, served, family, verify


@public
def gateway_summarizer(
    model: str | None = None,
    *,
    max_tokens: int = 1024,
    system_prompt: str = SYSTEM_PROMPT,
    **client_kwargs,
):
    """An async summarizer on the project's LLM gateway, with the workload's own model and key.

        memory = ManagedMemoryService(summarize=gateway_summarizer())

    Requires ``pip install openai``. Hopsworks gives a job, app or deployment the
    address of its project's LLM gateway and the model picked for it, or the
    project's default model, and the workload calls the gateway with its own
    serving key. So nothing is configured here and no provider key is held: an
    agent's summaries go to the model the agent answers with. ``model`` names
    another model the same address routes.

    Everything is resolved on first use, and again after the gateway refuses
    a call as a bad request or an unknown model, since the model it serves
    the workload can change while the workload runs. Extra keyword arguments
    go to the ``AsyncOpenAI`` client, which waits 60 seconds for a call and
    retries it once unless they say otherwise. A gateway that is off, or a
    project without a default model, surfaces as a logged, retried summarizer
    failure like any other: the conversation keeps working, the history just
    does not fold.
    """
    try:
        import openai  # noqa: F401
    except ImportError as err:
        raise ImportError(
            "gateway_summarizer requires the OpenAI SDK: pip install openai"
        ) from err

    client = None
    served = family = None

    async def summarize(previous: str | None, turns) -> str:
        nonlocal client, served, family
        if client is None:
            import asyncio

            import httpx
            import openai

            base_url, key, served, family, verify = await asyncio.to_thread(
                _resolve_gateway, model
            )
            kwargs = dict(client_kwargs)
            kwargs.setdefault("http_client", httpx.AsyncClient(verify=verify))
            # A summary folds behind a turn: the SDK's ten minutes and two
            # retries would hold the fold far longer than the turn it follows.
            kwargs.setdefault("timeout", 60.0)
            kwargs.setdefault("max_retries", 1)
            # the gateway reads "ApiKey", which replaces the SDK's own Bearer header
            headers = {"Authorization": "ApiKey " + key}
            headers.update(kwargs.pop("default_headers", None) or {})
            client = openai.AsyncOpenAI(
                base_url=base_url,
                api_key="hopsworks",  # required by the SDK, never sent
                default_headers=headers,
                **kwargs,
            )
        try:
            return await _chat_completion(
                client,
                served,
                max_tokens,
                system_prompt,
                previous,
                turns,
                token_limit=_openai_token_limit(family),
                reasoning_effort=_openai_reasoning_effort(family),
            )
        except Exception as error:
            if getattr(error, "status_code", None) in (400, 404):
                # The model resolved, or the parameters of its family, may be
                # those of a model the gateway no longer serves the workload.
                client = None
            raise

    return summarize


@public
def sentence_transformer_embedder(
    model_name: str = "all-MiniLM-L6-v2", *, normalize: bool = True, **load_kwargs
):
    """The shipped default embedder: a local sentence-transformers model.

        memory = ManagedMemoryService(embedder=sentence_transformer_embedder(), ...)

    Requires ``pip install sentence-transformers``.

    Local rather than hosted on purpose. Anthropic has no embeddings endpoint,
    so unlike ``summarize`` there is no API counterpart to reach for — and
    embedding every ingested message against a remote service would put a
    network call on the write path of every turn.

    The model comes from the project's model registry when it was registered
    there with :func:`hopsworks_agents.protocol.embeddings.register_sentence_transformer`,
    and from the hub otherwise; ``load_kwargs`` go to
    :func:`~hopsworks_agents.protocol.embeddings.load_sentence_transformer`
    (``fallback=False`` for a pod that must not reach the internet).

    The returned callable carries ``dimension`` and ``model_id``, which
    :func:`hopsworks_agents.protocol.vectorstore.vector_store_for` uses to size
    the feature group and to detect a swapped model later.
    """
    try:
        import sentence_transformers  # noqa: F401
    except ImportError as err:
        raise ImportError(
            "sentence_transformer_embedder requires sentence-transformers: "
            "pip install sentence-transformers"
        ) from err

    from .embeddings import load_sentence_transformer

    model = load_sentence_transformer(model_name, **load_kwargs)

    def embed(text: str) -> list[float]:
        return model.encode(text, normalize_embeddings=normalize).tolist()

    # renamed in sentence-transformers 5; the old name still answers on older ones
    dimension_of = getattr(
        model, "get_embedding_dimension", model.get_sentence_embedding_dimension
    )
    embed.dimension = dimension_of()
    embed.model_id = model_name
    return embed
