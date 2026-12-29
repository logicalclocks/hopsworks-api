"""``hops agent`` — Python agent deployment lifecycle.

Agents are server-only deployments (no model attached) created from a local
``.py`` script or a directory with ``pyproject.toml``.
``create`` calls ``ms.deploy_agent`` which builds/uploads the code, provisions
a Python environment from the ``python-agent-pipeline`` base image, and
creates or updates a regular Hopsworks deployment.
The remaining verbs (``info``, ``start``, ``stop``, ``query``, ``logs``,
``delete``) mirror ``hops deployment`` but resolve names through an
agent-only lookup that excludes model-backed deployments.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from typing import Any

import click
from hopsworks.cli import agent_chat, output, session


@click.group("agent")
def agent_group() -> None:
    """Python agent deployment commands."""


@agent_group.command("list")
@click.pass_context
def agent_list(ctx: click.Context) -> None:
    """List every agent deployment in the active project.

    Args:
        ctx: Click context.
    """
    try:
        deployments = _get_model_serving(ctx).get_deployments()
    except click.ClickException:
        raise
    except Exception as exc:  # noqa: BLE001
        if not session.no_models_dataset(exc):
            raise click.ClickException(f"Could not list agents: {exc}") from exc
        deployments = []

    rows = []
    for d in deployments or []:
        if not _is_agent(d):
            continue
        rows.append(
            [
                getattr(d, "id", "?"),
                getattr(d, "name", "?"),
                _predictor_attr(d, "environment", "-"),
                _predictor_attr(d, "script_file", "-"),
                _deployment_status(d),
            ]
        )
    output.print_table(["ID", "NAME", "ENVIRONMENT", "SCRIPT", "STATUS"], rows)


@agent_group.command("info")
@click.argument("name")
@click.pass_context
def agent_info(ctx: click.Context, name: str) -> None:
    """Show details for a single agent.

    Args:
        ctx: Click context.
        name: Agent name.
    """
    agent = _get_agent(ctx, name)

    if output.JSON_MODE:
        output.print_json(_agent_to_dict(agent))
        return

    rows = [
        ["ID", getattr(agent, "id", "?")],
        ["Name", getattr(agent, "name", "?")],
        ["Environment", _predictor_attr(agent, "environment", "-")],
        ["Script", _predictor_attr(agent, "script_file", "-")],
        ["Serving tool", getattr(agent, "serving_tool", "-")],
        ["Model server", getattr(agent, "model_server", "-")],
        ["API protocol", getattr(agent, "api_protocol", "-")],
        ["Framework", _predictor_attr(agent, "agent_framework", None) or "-"],
        ["Chat contract", _chat_protocol(agent) or "auto-detect"],
        ["LLM", _llm_label(_predictor_attr(agent, "llm", None))],
        ["Description", getattr(agent, "description", "-") or "-"],
        ["Status", _deployment_status(agent)],
    ]
    rows.extend(_git_rows(agent))
    output.print_table(["FIELD", "VALUE"], rows)


@agent_group.command("create")
@click.argument("entry", type=click.Path(exists=True))
@click.option("--name", help="Agent name; defaults to the basename of ENTRY.")
@click.option(
    "--requirements",
    type=click.Path(exists=True),
    help="Local requirements.txt to install into the agent environment.",
)
@click.option(
    "--environment",
    help="Python environment name; defaults to the agent name.",
)
@click.option(
    "--upload-dir",
    default="Resources/agents",
    show_default=True,
    help="HopsFS directory under which agent files are placed.",
)
@click.option("--description", default=None, help="Agent description.")
@click.option(
    "--memory",
    type=click.IntRange(min=256),
    default=None,
    help="Memory limit in MB; the platform default otherwise. An agent that loads "
    "a model (e.g. torch and an embedder) needs more than the default 1 GB.",
)
@click.option(
    "--framework",
    type=click.Choice(
        ["langgraph", "llamaindex", "openai_agents", "claude_agents", "custom"]
    ),
    default=None,
    help="Agent framework, which picks the tracing instrumentation; read from "
    "AgentApp(framework=...) in ENTRY when omitted.",
)
@click.option(
    "--chat-contract",
    type=click.Choice(["hopsworks", "openai"]),
    default=None,
    help="How the chat panel talks to the agent; a new AgentApp agent gets "
    "'hopsworks' when omitted, an existing agent keeps its contract.",
)
@click.option(
    "--public-card/--no-public-card",
    default=None,
    help="Whether anyone may read the agent's A2A Agent Card without a credential "
    "(the cluster must allow it); a new agent's card needs one when omitted, an "
    "existing agent keeps its setting.",
)
@click.option(
    "--llm",
    metavar="default|SOURCE:ID",
    callback=lambda _ctx, _param, value: _llm_pick(value),
    help="The model of the project's LLM gateway the agent's code gets in "
    "HOPSWORKS_LLM_MODEL: 'default' for the project default model, or SOURCE:ID "
    "of a model ModelServing.get_llm_models() lists (PROJECT:<deployment>, "
    "SHARED:<project>/<deployment>, EXTERNAL:<provider>/<model>). When omitted, a "
    "new agent follows the project default and an existing agent keeps its model.",
)
@click.pass_context
def agent_create(
    ctx: click.Context,
    entry: str,
    name: str | None,
    requirements: str | None,
    environment: str | None,
    upload_dir: str,
    description: str | None,
    memory: int | None,
    framework: str | None,
    chat_contract: str | None,
    public_card: bool | None,
    llm: dict[str, str] | None,
) -> None:
    """Create (or update) an agent from a local script or package.

    ``ENTRY`` is a ``.py`` file or a directory containing ``pyproject.toml``.
    On re-runs, the latest code is uploaded and the deployment's predictor is
    rewritten; the running state is left untouched (use ``start`` or invoke
    ``restart`` via the SDK to roll a running agent onto new code).

    Args:
        ctx: Click context.
        entry: Local path to script or package.
        name: Agent name; defaults to the basename of ``entry``.
        requirements: Optional ``requirements.txt`` path.
        environment: Python environment name.
        upload_dir: HopsFS upload directory.
        description: Description string.
        memory: Memory limit in MB.
        framework: Agent framework.
        chat_contract: Chat contract protocol.
        public_card: Whether the Agent Card is readable without a credential.
        llm: The LLM gateway model, as `--llm` parsed it.
    """
    ms = _get_model_serving(ctx)
    try:
        agent = ms.deploy_agent(
            entry=entry,
            name=name,
            requirements=requirements,
            environment=environment,
            upload_dir=upload_dir,
            description=description,
            resources=_memory_limit(memory),
            framework=framework,
            chat_config=chat_contract,
            public_card=public_card,
            llm=llm,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Agent create failed: {exc}") from exc

    output.success("✓ Created agent %s", getattr(agent, "name", name or entry))


@agent_group.command("start")
@click.argument("name")
@click.option(
    "--wait",
    type=int,
    default=600,
    show_default=True,
    help="Seconds to wait for RUNNING.",
)
@click.pass_context
def agent_start(ctx: click.Context, name: str, wait: int) -> None:
    """Start an agent and optionally wait for the RUNNING state.

    Args:
        ctx: Click context.
        name: Agent name.
        wait: Seconds to wait for the agent to become RUNNING.
    """
    agent = _get_agent(ctx, name)
    try:
        agent.start(await_running=wait)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Start failed: {exc}") from exc
    output.success("✓ Started agent %s", name)


@agent_group.command("stop")
@click.argument("name")
@click.option(
    "--wait",
    type=int,
    default=600,
    show_default=True,
    help="Seconds to wait for STOPPED.",
)
@click.pass_context
def agent_stop(ctx: click.Context, name: str, wait: int) -> None:
    """Stop a running agent.

    Args:
        ctx: Click context.
        name: Agent name.
        wait: Seconds to wait for the agent to stop.
    """
    agent = _get_agent(ctx, name)
    try:
        agent.stop(await_stopped=wait)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Stop failed: {exc}") from exc
    output.success("✓ Stopped agent %s", name)


@agent_group.command("query")
@click.argument("name")
@click.option(
    "--data",
    help='JSON body to POST, e.g. \'{"prompt": "hello"}\'.',
)
@click.option(
    "--file",
    "file_path",
    type=click.Path(exists=True),
    help="JSON file with the request body.",
)
@click.pass_context
def agent_query(
    ctx: click.Context, name: str, data: str | None, file_path: str | None
) -> None:
    """Send a request to a running agent.

    Args:
        ctx: Click context.
        name: Agent name.
        data: Inline JSON body.
        file_path: Alternative JSON file source.
    """
    if not data and not file_path:
        raise click.UsageError("Provide --data or --file.")
    payload_str = (
        Path(file_path).read_text(encoding="utf-8") if file_path else (data or "")
    )
    try:
        payload = json.loads(payload_str)
    except json.JSONDecodeError as exc:
        raise click.BadParameter(f"Invalid JSON: {exc}") from exc

    agent = _get_agent(ctx, name)
    try:
        config = _predictor_attr(agent, "chat_config", None) or {}
        if not isinstance(payload, dict):
            raise ValueError("An agent chat request must be a JSON object.")
        if _is_predict_request(payload, config):
            response = agent.predict(data=payload)
        else:
            response = _query_chat(session.get_project(ctx), agent, payload, config)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Query failed: {exc}") from exc

    if output.JSON_MODE:
        output.print_json(response)
        return
    if isinstance(response, str):
        # A text or event-stream answer reads as it came.
        click.echo(response)
        return
    click.echo(json.dumps(response, indent=2, default=str))


def _is_predict_request(payload: dict, config: dict) -> bool:
    """Whether `payload` asks for a prediction, rather than holding a chat message in a field named "inputs" or "instances".

    A prediction's inputs are never a string, so without a stored mapping a string goes to chat discovery.
    """
    if "instances" not in payload and "inputs" not in payload:
        return False
    if not config.get("protocol"):
        return not any(
            isinstance(payload.get(key), str) for key in ("instances", "inputs")
        )
    mapped = config.get("protocol") in {"simple", "generic"}
    message = payload.get(config.get("message_field_name"))
    return not (mapped and isinstance(message, str))


def _discover_chat(agent: Any) -> dict[str, Any]:
    """The chat contract the agent announces in its manifest or OpenAPI document, else the Hopsworks chat."""
    from hopsworks_agents.eval.sdk._transport import AgentServingError
    from requests.exceptions import JSONDecodeError

    def read(path: str) -> dict:
        try:
            value = agent._agent_get(path)
        except AgentServingError as exc:
            if exc.status not in (404, 405):
                raise
            return {}
        except JSONDecodeError:
            return {}
        return value if isinstance(value, dict) else {}

    manifest = read(".well-known/hopsworks-agent.json")
    routes = manifest.get("endpoints") or {}
    if routes.get("chat") or manifest.get("protocol_version"):
        return {"protocol": "hopsworks", "path": routes.get("chat") or "/v1/chat"}
    contract = agent_chat.from_openapi(read("openapi.json"))
    return contract or {"protocol": "hopsworks", "path": "/v1/chat"}


def _session_value(value: Any, session_id: str) -> Any:
    """A configured default, where `$SESSION` stands for the id of this request's new session."""
    return session_id if value == "$SESSION" else value


def _mapped_chat_request(config: dict, body: dict) -> tuple[str, dict | None, dict]:
    """Place the message and configured defaults in the endpoint's body or query string."""
    path = config.get("path")
    field = config.get("message_field_name")
    location = config.get("message_field_in")
    if not path or not field or location not in {"body", "query"}:
        raise ValueError(
            "The agent chat mapping requires a path, message field name and location."
        )
    if field not in body and "prompt" in body:
        body[field] = body.pop("prompt")
    extra_body = config.get("extra_body") or {}
    extra_query = config.get("extra_query") or {}
    session_id = str(uuid.uuid4())
    params = {}
    for key, value in extra_query.items():
        default = _session_value(value, session_id)
        is_body_message = key == field and location == "body"
        params[key] = default if is_body_message else body.pop(key, default)
    if location == "query" and field in body:
        params[field] = body.pop(field)
    for key, value in extra_body.items():
        body.setdefault(key, _session_value(value, session_id))
    if location == "query" and not body:
        return path, None, params
    return path, body, params


def _hopsworks_chat_request(agent: Any, config: dict, body: dict) -> str:
    """Put a bare prompt in the Hopsworks chat message, and return the chat path."""
    from hopsworks_agents.eval.sdk.agent import DEFAULT_CHAT_PATH

    if "message" not in body and "prompt" in body:
        body["message"] = {
            "role": "user",
            "content": [{"type": "text", "text": body.pop("prompt")}],
        }
    return config.get("path") or agent._endpoint("chat", DEFAULT_CHAT_PATH)


def _openai_chat_request(agent: Any, config: dict, body: dict) -> str:
    """Put a bare prompt in the OpenAI messages, name the agent as the model, and return the chat path."""
    if "messages" not in body and "prompt" in body:
        body["messages"] = [{"role": "user", "content": body.pop("prompt")}]
    body.setdefault("model", agent.name)
    return config.get("path") or "/v1/chat/completions"


def _chat_request(
    agent: Any, config: dict, body: dict
) -> tuple[str, dict | None, dict | None]:
    """The path, body and query string of a chat request in the agent's protocol."""
    protocol = config["protocol"]
    if protocol == "hopsworks":
        return _hopsworks_chat_request(agent, config, body), body, None
    if protocol == "openai":
        return _openai_chat_request(agent, config, body), body, None
    if protocol in {"simple", "generic"}:
        return _mapped_chat_request(config, body)
    raise ValueError(f"Unsupported agent chat protocol '{protocol}'.")


def _may_answer_text(protocol: str, body: dict | None) -> bool:
    """Whether the endpoint may answer with text or an event stream rather than JSON."""
    if protocol in {"simple", "generic"}:
        return True
    return protocol == "openai" and body.get("stream") is True


def _query_chat(project: Any, deployment: Any, payload: dict, config: dict) -> Any:
    from hopsworks_agents.eval.sdk.agent import Agent
    from requests.exceptions import JSONDecodeError as ResponseJSONDecodeError

    client = project.get_agent_serving()
    agent = Agent(
        client,
        deployment.id,
        serving={
            "name": deployment.name,
            "projectNamespace": deployment.project_namespace,
        },
    )
    if not config.get("protocol"):
        config = _discover_chat(agent)
    path, body, params = _chat_request(agent, config, dict(payload))
    try:
        segments = agent._segments(path)
        if path.endswith("/"):
            segments.append("")
        return client.http.agent_request(
            "POST", segments, json=body, params=params, timeout=120
        )
    except ResponseJSONDecodeError as exc:
        # The SDK tries to decode text and event streams as JSON.
        # Requests keeps the original response in the decoding error.
        if _may_answer_text(config["protocol"], body):
            return exc.doc
        raise


@agent_group.command("logs")
@click.argument("name")
@click.option(
    "--component",
    default="predictor",
    show_default=True,
    help="Component to fetch logs for (predictor, transformer, ...).",
)
@click.option(
    "--tail", type=int, default=100, show_default=True, help="Number of lines."
)
@click.option(
    "--source",
    type=click.Choice(["opensearch", "kubernetes"]),
    default="kubernetes",
    show_default=True,
    help=(
        "kubernetes: live pod logs. opensearch: deprecated; new backends "
        "serve it from the Kubernetes path as well. Logs of stopped agents "
        "are retrieved with --download."
    ),
)
@click.option("--since", help="ISO-8601 lower bound on log timestamp.")
@click.option("--until", help="ISO-8601 upper bound on log timestamp.")
@click.option(
    "-f",
    "--follow",
    is_flag=True,
    help="Stream new log lines as they are written (Ctrl-C to stop).",
)
@click.option(
    "--interval",
    type=float,
    default=2.0,
    show_default=True,
    help="Seconds between polls when --follow is set.",
)
@click.option(
    "--download",
    is_flag=True,
    help=(
        "Download the HopsFS log archives written when the agent was "
        "stopped or deleted. Cannot be combined with --follow or --source."
    ),
)
@click.option(
    "--dir",
    "log_dir",
    type=click.Path(file_okay=False),
    help="With --download, the directory to download into, created if missing; "
    "the working directory by default. Keep logs out of a git work tree, such "
    "as an ML system's directory: in the factory, "
    "${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>.",
)
@click.pass_context
def agent_logs(
    ctx: click.Context,
    name: str,
    component: str,
    tail: int,
    source: str,
    since: str | None,
    until: str | None,
    follow: bool,
    interval: float,
    download: bool,
    log_dir: str | None,
) -> None:
    """Read or follow logs from an agent component.

    Args:
        ctx: Click context.
        name: Agent name.
        component: Component to query (e.g. ``predictor``, ``transformer``).
        tail: Number of lines.
        source: ``kubernetes`` or ``opensearch`` (deprecated).
        since: ISO-8601 lower bound on log timestamp.
        until: ISO-8601 upper bound on log timestamp.
        follow: Stream new lines instead of returning a one-shot tail.
        interval: Seconds between polls when following.
        download: Download the HopsFS log archives instead of reading pods.
        log_dir: With ``--download``, the directory to download into.
    """
    agent = _get_agent(ctx, name)

    if download:
        source_given = (
            ctx.get_parameter_source("source") is not click.core.ParameterSource.DEFAULT
        )
        if follow or source_given:
            raise click.UsageError(
                "--download cannot be combined with --follow or --source."
            )
        try:
            path = None
            if log_dir is not None:
                path = os.path.expanduser(log_dir)
                os.makedirs(path, exist_ok=True)
            local_paths = agent.download_logs(path=path)
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Log download failed: {exc}") from exc
        if output.JSON_MODE:
            output.print_json({"paths": local_paths})
            return
        for local_path in local_paths:
            click.echo(local_path)
        return

    if follow:
        try:
            for chunk in agent.tail_logs(
                component=component,
                interval=interval,
                source=source,
                since=since or "now",
            ):
                click.echo(chunk, nl=False)
        except KeyboardInterrupt:
            return
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Log follow failed: {exc}") from exc
        return

    try:
        text = agent.read_logs(
            component=component,
            tail=tail,
            source=source,
            since=since,
            until=until,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Log fetch failed: {exc}") from exc
    if output.JSON_MODE:
        output.print_json({"component": component, "logs": text})
        return
    click.echo(text or "<no logs>")


@agent_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation prompt.")
@click.option("--force", is_flag=True, help="Force-delete even when running.")
@click.pass_context
def agent_delete(ctx: click.Context, name: str, yes: bool, force: bool) -> None:
    """Delete an agent deployment.

    Args:
        ctx: Click context.
        name: Agent name.
        yes: Skip confirmation when True.
        force: Pass ``force=True`` to the SDK (stops the agent first if running).
    """
    agent = _get_agent(ctx, name)
    if not yes and not output.JSON_MODE:
        click.confirm(f"Delete agent '{name}'?", abort=True)
    try:
        agent.delete(force=force)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Delete failed: {exc}") from exc
    output.success("✓ Deleted agent %s", name)


def _get_model_serving(ctx: click.Context) -> Any:
    project = session.get_project(ctx)
    return project.get_model_serving()


def _chat_protocol(agent: Any) -> str | None:
    """The protocol of the agent's stored chat contract, if it has one."""
    config = _predictor_attr(agent, "chat_config", None)
    return config.get("protocol") if isinstance(config, dict) else None


def _memory_limit(memory: int | None) -> Any:
    """The predictor resources with this memory limit, the rest at their defaults."""
    if memory is None:
        return None
    from hsml.resources import PredictorResources, Resources

    return PredictorResources(limits=Resources(cores=None, memory=memory, gpus=None))


def _get_agent(ctx: click.Context, name: str) -> Any:
    ms = _get_model_serving(ctx)
    try:
        d = ms.get_deployment(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Agent '{name}' not found: {exc}") from exc
    if d is None or not _is_agent(d):
        raise click.ClickException(f"Agent '{name}' not found.")
    return d


def _is_agent(d: Any) -> bool:
    """Identify server-only (agent) deployments with no attached model.

    Prefer the SDK-provided ``has_model`` attribute when available because it
    accounts for the full deployment model attachment state.
    Fall back to the legacy ``model_name`` heuristic for non-SDK objects.
    """
    if getattr(d, "has_feature_view", False) is True:
        return False
    has_model = getattr(d, "has_model", None)
    if has_model is not None:
        return not bool(has_model)
    return getattr(d, "model_name", None) in (None, "")


LLM_SOURCES = ("PROJECT", "SHARED", "EXTERNAL")


def _llm_pick(value: str | None) -> dict[str, str] | None:
    """`--llm` as the SDK's pick: `default`, or `SOURCE:ID` split at the first colon."""
    if value is None:
        return None
    if value.strip().lower() == "default":
        return {"source": "DEFAULT"}
    source, colon, model_id = value.partition(":")
    if not colon or source.strip().upper() not in LLM_SOURCES or not model_id.strip():
        raise click.BadParameter(
            f"default, or SOURCE:ID with SOURCE one of {', '.join(LLM_SOURCES)}",
            param_hint="--llm",
        )
    return {"source": source.strip().upper(), "id": model_id.strip()}


def _llm_label(pick: Any) -> str:
    if not isinstance(pick, dict) or not pick.get("source"):
        return "project default"
    return f"{pick['source']}:{pick.get('id', '')}"


def _predictor_attr(d: Any, attr: str, default: Any) -> Any:
    predictor = getattr(d, "predictor", None)
    return getattr(predictor, attr, default) if predictor is not None else default


def _deployment_status(d: Any) -> str:
    """Whether the agent is running, which has to be asked for rather than read.

    A deployment's state is not an attribute on the object: `get_state()` fetches
    it. Reading `status`/`deployment_state`/`_state` off a deployment that had not
    been asked found nothing every time, so `hops agent info` printed `Status -`
    for a pod that was running and answering -- the one line anybody runs the
    command for. The attributes stay as a fallback for an object that carries one.
    """
    try:
        state = d.get_state()
    except Exception:  # noqa: BLE001 -- a status we cannot fetch is not a failed command
        state = None
    status = getattr(state, "status", None)
    if status:
        return str(status)
    for attr in ("status", "deployment_state", "_state"):
        value = getattr(d, attr, None)
        if value:
            return str(value)
    return "-"


def _git_rows(d: Any) -> list[list[Any]]:
    """Git source rows, omitted entirely for an agent deployed from a project file."""
    git_url = _predictor_attr(d, "git_url", None)
    if not git_url:
        return []
    # Branch is optional: with none configured the clone takes the repository's default, and the
    # running deployment reports the name it resolved to.
    branch = _predictor_attr(d, "git_branch", None) or _predictor_attr(
        d, "git_resolved_branch", None
    )
    return [
        ["Git URL", git_url],
        ["Git provider", _predictor_attr(d, "git_provider", None) or "-"],
        ["Git branch", branch or "default branch"],
        [
            "Auto-redeploy",
            "Enabled" if _predictor_attr(d, "git_auto_redeploy", False) else "Disabled",
        ],
        ["Deployed commit", _predictor_attr(d, "git_current_commit", None) or "-"],
    ]


def _agent_to_dict(d: Any) -> dict[str, Any]:
    return {
        "git_url": _predictor_attr(d, "git_url", None),
        "git_provider": _predictor_attr(d, "git_provider", None),
        "git_branch": _predictor_attr(d, "git_branch", None),
        "git_resolved_branch": _predictor_attr(d, "git_resolved_branch", None),
        "git_auto_redeploy": bool(_predictor_attr(d, "git_auto_redeploy", False)),
        "git_current_commit": _predictor_attr(d, "git_current_commit", None),
        "id": getattr(d, "id", None),
        "name": getattr(d, "name", None),
        "environment": _predictor_attr(d, "environment", None),
        "script_file": _predictor_attr(d, "script_file", None),
        "serving_tool": getattr(d, "serving_tool", None),
        "model_server": getattr(d, "model_server", None),
        "api_protocol": getattr(d, "api_protocol", None),
        "agent_framework": _predictor_attr(d, "agent_framework", None),
        "chat_config": _predictor_attr(d, "chat_config", None),
        "a2a_public_card": _predictor_attr(d, "a2a_public_card", None),
        "llm": _predictor_attr(d, "llm", None),
        "description": getattr(d, "description", None),
        "status": _deployment_status(d),
    }
