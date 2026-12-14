"""The ML systems built by the ``ml-batch``, ``ml-realtime``, ``ml-streaming`` and ``ml-agent`` factories.

``hops factory run`` hands this the answers the factory's form collected: they
are written to ``<slug>/system.yaml``, what they leave out is asked, and Claude
Code starts with ``/hops-build <slug>`` to complete the specification and build
it. The login and the listings the later questions need run in the background
while the first question is answered.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Any

import click
from hopsworks.cli import output, session
from hopsworks.cli.factory_spec import (
    LLM_SOURCES,
    llm_choices,
    llm_pick_problems,
    llm_problem,
    llm_start,
    repo_record,
)


if TYPE_CHECKING:
    from collections.abc import Sequence


REFERENCES = (
    Path(__file__).resolve().parents[2] / "skills" / "ml" / "hops-reqs" / "references"
)
SLUG = re.compile(r"^[a-z][a-z0-9-]*$")
SYSTEM_TYPES = ("batch", "realtime", "agent")


def _load(path: Path, name: str) -> Any:
    import importlib.util

    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# region Prompts


def _heading(text: str) -> None:
    click.echo()
    click.echo(click.style(text, bold=True))


def _choose(question: str, options: list[tuple[str, str]], default: int = 0) -> int:
    """Ask a numbered question; return the index of the chosen option."""
    _heading(question)
    for i, (label, hint) in enumerate(options, 1):
        line = f"  {i}. {label}"
        if hint:
            line += click.style(f"  {hint}", dim=True)
        click.echo(line)
    picked = click.prompt(
        "Choose", type=click.IntRange(1, len(options)), default=default + 1
    )
    return picked - 1


def _choose_many(question: str, options: list[str], default: list[int]) -> list[int]:
    """Ask for any number of numbered options, as `1,3`; empty keeps the default."""
    _heading(question)
    for i, label in enumerate(options, 1):
        click.echo(f"  {i}. {label}")
    shown = ",".join(str(i + 1) for i in default) or "none"
    while True:
        raw = click.prompt("Choose, comma-separated", default=shown)
        if raw.strip() == "none":
            return []
        try:
            picked = sorted({int(part) - 1 for part in raw.split(",") if part.strip()})
        except ValueError:
            picked = [-1]
        if all(0 <= i < len(options) for i in picked):
            return picked
        output.warn("Pick numbers from the list.")


# endregion

# region Background work


class _Prefetch(threading.Thread):
    """Log in and list what the later questions offer, while the user types."""

    def __init__(self, ctx: click.Context) -> None:
        super().__init__(daemon=True)
        self.ctx = ctx
        # The target comes from the local config, so writing it never waits on a login.
        cfg = session.get_config(ctx)
        self.host = cfg.host or ""
        self.project = cfg.project or ""
        # Each feature group's name, version, and the shared store it is in, None in the project's own.
        self.feature_groups: list[tuple[str, int, str | None]] = []
        self.list_feature_groups = True
        self.error: str | None = None

    def run(self) -> None:
        try:
            session.require_auth(self.ctx)
            project = session.get_project(self.ctx)
            self.project = self.project or getattr(project, "name", "")
            if not self.list_feature_groups:
                return
            stores = session.get_accessible_feature_stores(self.ctx)
            for index, fs in enumerate(stores):
                # The project's own store comes first.
                store = fs.name if index else None
                for fg in fs.get_feature_groups():
                    self.feature_groups.append((fg.name, fg.version, store))
        except (Exception, SystemExit) as exc:  # noqa: BLE001 - reported, not fatal
            self.error = str(exc)

    def ready(self) -> _Prefetch:
        if self.is_alive():
            output.info("Waiting for the project listing...")
            self.join(timeout=30)
        if self.is_alive():
            self.error = "the project did not answer within 30 seconds"
        return self


# endregion

# region The system file


class _System:
    """One system directory: its system.yaml, validated on every write."""

    def __init__(self, target: Path) -> None:
        from hopsworks.cli import system_doc

        self.target = target
        self.suggested: list[str] = []
        # The shipped set.py, not the system's copy: a system created by an older
        # template may predate the UI registration.
        self.setter = _load(REFERENCES / "system_template" / "set.py", "system_set")
        self.doc, _ = system_doc.read(target)
        # The puts since the last save, replayed on the file as it is then.
        self._pending: list[tuple[str, Any, bool]] = []

    @property
    def requirements(self) -> dict:
        return self.doc.setdefault("requirements", {})

    def put(self, dotted: str, value: Any, append: bool = False) -> None:
        _put(self.doc, dotted, value, append)
        self._pending.append((dotted, value, append))

    def save(self) -> None:
        from hopsworks.cli import system_doc

        def replay(doc: dict) -> None:
            for dotted, value, append in self._pending:
                _put(doc, dotted, value, append)

        self.doc = system_doc.update(
            self.target, replay, self.setter._validator().validate
        )
        self._pending = []


def _put(doc: dict, dotted: str, value: Any, append: bool) -> None:
    node = doc
    *parents, last = dotted.split(".")
    for part in parents:
        node = node.setdefault(part, {})
    if append:
        node.setdefault(last, []).append(value)
    else:
        node[last] = value


def _create(cwd: Path, slug: str, example: str | None = None) -> _System:
    new_system = _load(REFERENCES / "new_system.py", "new_system")
    target = cwd / slug
    if (target / "system.yaml").exists():
        raise click.ClickException(
            f"{target} already holds a system; run `hops factory run <factory> {slug}` to resume it."
        )
    try:
        new_system.create(target, example)
    except SystemExit as exc:
        raise click.ClickException(str(exc)) from exc
    return _System(target)


# endregion

# region The interview


ANSWER_KEYS = {
    "slug",
    "example",
    "name",
    "description",
    "system_type",
    "sla",
    "consumers",
    "data_sources",
    "app",
    "repo",
    "llm",
    "reference_code",
    "monitoring",
    "sources",
}


def _from_answers(prefetch: _Prefetch, cwd: Path, answers: dict) -> _System:
    """A system from the answers a factory's form collected.

    Keys are those of ANSWER_KEYS; `slug` is required, and names the
    directory and the repository. With `example`, the example is the draft and
    the answers override it.
    `llm` is the model of the project's LLM gateway the agent calls: `{"source": "DEFAULT"}` for the project default, or `{"source", "id"}` as `ModelServing.get_llm_models` lists it.
    It is recorded as `inference.agent.llm`; an answer of another shape is refused before the directory is created.
    `reference_code` is a path or URL of sample code the system is based on.
    `monitoring` is `{"feature_logging": bool, "watch": str, "tracing": {...}}`, for batch and realtime systems: whether predictions log their features, and what to monitor and alert on.
    Its `tracing`, realtime only, is `{"enabled": bool, "sampling_percentage": float, "duration_days": int}`: whether the deployment is created with prediction latency tracing.
    What the answers leave out is asked as usual.
    An existing system of that slug is resumed and the answers are not applied again.
    """
    unknown = set(answers) - ANSWER_KEYS
    if unknown:
        raise click.BadParameter(
            f"unknown keys {', '.join(sorted(unknown))}", param_hint="--answers"
        )
    if answers.get("llm") == "account":
        raise click.BadParameter(
            "this factory keeps the agent's LLM key in your account variables, which "
            "agents no longer read: clone the current ml-agent factory, whose form "
            "picks a model of the project's LLM gateway",
            param_hint="--answers",
        )
    if answers.get("llm") is not None:
        found = llm_pick_problems(answers["llm"], "llm")
        if found:
            raise click.BadParameter(found[0], param_hint="--answers")
    slug = _slug(str(answers.get("slug") or ""))
    if (cwd / slug / "system.yaml").exists():
        output.info(f"{slug} already exists here; resuming it.")
        return _System(cwd / slug)
    example = answers.get("example")
    if example:
        examples = _load(REFERENCES / "new_system.py", "new_system").examples()
        if example not in examples:
            raise click.BadParameter(
                f"{example!r} is not one of {', '.join(examples)}",
                param_hint="--answers",
            )
        system = _create(cwd, slug, example=example)
    else:
        system = _create(cwd, slug)
        system.put("schema_version", 1)
        system.put(
            "system", {"name": slug.replace("-", " ").capitalize(), "slug": slug}
        )
        system.put("system.version", "0.1.0")
        system.put("system.status", "draft")
        system.put("requirements.status", "pending")
    _target(system, prefetch)
    _apply_answers(system, answers)
    system.save()
    return system


# When a scheduled run fires for each fixed cadence, unless the answers say: the UI's defaults.
DEFAULT_RUN_AT = {"hourly": ":00", "daily": "02:00", "weekly": "Mon 02:00"}
_STOP_WORDS = {
    "a",
    "an",
    "and",
    "are",
    "as",
    "at",
    "by",
    "e",
    "eg",
    "for",
    "from",
    "g",
    "in",
    "into",
    "is",
    "it",
    "its",
    "of",
    "on",
    "or",
    "per",
    "so",
    "that",
    "the",
    "their",
    "them",
    "this",
    "to",
    "with",
    "each",
    "about",
    "over",
    "every",
    "one",
}


def _source_name(story: str, index: int, taken: set[str]) -> str:
    """A synthetic source's name from the first words of its description, made unique."""
    words = [
        w
        for w in re.split(r"[^a-z0-9]+", story.lower())
        if w and w not in _STOP_WORDS and not w[0].isdigit()
    ][:3]
    base = "_".join(words) or f"source_{index + 1}"
    name, n = base, 2
    while name in taken:
        name, n = f"{base}_{n}", n + 1
    taken.add(name)
    return name


def _as_ident(name: str) -> str:
    """A name typed in a form as an identifier: "Clickstream data" is clickstream_data."""
    ident = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return f"s_{ident}" if ident[:1].isdigit() else ident


def _normalized(answers: dict, kind: str | None) -> dict:
    """The answers as _apply_answers reads them, from the shapes a factory form sends.

    A form sends its data as `sources` (feature groups, synthetic data and files), an app it
    does not want as `app.kind: none`, a batch run time that may not fit the cadence, and
    monitoring even when nothing is asked; the interview and older clients send the rest as is.
    """
    answers = dict(answers)
    sources = answers.pop("sources", None)
    if isinstance(sources, dict):
        listed = []
        for fg in sources.get("feature_groups") or []:
            listed.append(
                {
                    "name": fg.get("name"),
                    "kind": "feature_group",
                    "version": fg.get("version") or 1,
                }
            )
        taken = {
            _as_ident(str(s["name"]))
            for s in sources.get("synthetic") or []
            if s.get("name")
        }
        for i, synthetic in enumerate(sources.get("synthetic") or []):
            name = _as_ident(str(synthetic.get("name") or "")) or _source_name(
                str(synthetic.get("story") or ""), i, taken
            )
            listed.append(
                {
                    "name": name,
                    "kind": "synthetic",
                    "shape": synthetic.get("shape") or "batch",
                    "story": synthetic.get("story"),
                }
            )
        for i, file in enumerate(sources.get("files") or []):
            name = _as_ident(str(file.get("name") or "")) or f"files_{i + 1}"
            listed.append({"name": name, "kind": "file"})
        if listed:
            answers["data_sources"] = listed
    app = answers.get("app")
    if isinstance(app, dict) and app.get("kind") == "none":
        answers["app"] = {"wanted": False}
    if "consumers" not in answers and isinstance(answers.get("app"), dict):
        wanted = answers["app"].get("wanted", True)
        answers["consumers"] = "ui" if kind == "batch" and wanted else "api"
    batch = (answers.get("sla") or {}).get("batch")
    if isinstance(batch, dict) and batch.get("cadence") in DEFAULT_RUN_AT:
        fallback = DEFAULT_RUN_AT[batch["cadence"]]
        at = str(batch.get("at") or "")
        fits = (
            at
            and at.startswith(":") == fallback.startswith(":")
            and at[:1].isupper() == fallback[:1].isupper()
        )
        batch["at"] = at if fits else fallback
    monitoring = answers.get("monitoring")
    if isinstance(monitoring, dict):
        tracing = monitoring.get("tracing")
        if isinstance(tracing, dict) and not tracing.get("enabled"):
            monitoring = {k: v for k, v in monitoring.items() if k != "tracing"}
            answers["monitoring"] = monitoring
        if (
            not monitoring.get("feature_logging")
            and not str(monitoring.get("watch") or "").strip()
            and not monitoring.get("tracing")
        ):
            answers.pop("monitoring")
    return answers


def _tracing_record(tracing: Any, kind: str | None) -> dict:
    """The prediction latency tracing a realtime system's deployment is created with, from the form's answers."""
    if kind != "realtime" or not isinstance(tracing, dict):
        raise click.BadParameter(
            "monitoring.tracing is an object, for a realtime system",
            param_hint="--answers",
        )
    try:
        sampling = float(tracing.get("sampling_percentage", 10))
        days = int(tracing.get("duration_days", 7))
    except (TypeError, ValueError) as error:
        raise click.BadParameter(
            f"monitoring.tracing: {error}", param_hint="--answers"
        ) from error
    if not 0 <= sampling <= 100 or days < 1:
        raise click.BadParameter(
            "monitoring.tracing.sampling_percentage is 0 to 100 and duration_days at least 1",
            param_hint="--answers",
        )
    return {"sampling_percentage": sampling, "duration_days": days}


def _apply_answers(system: _System, answers: dict) -> None:
    answers = _normalized(
        answers, answers.get("system_type") or system.requirements.get("system_type")
    )
    for key, dotted in (
        ("name", "system.name"),
        ("description", "requirements.description"),
        ("sla", "requirements.sla"),
        ("consumers", "requirements.consumers"),
        ("reference_code", "requirements.reference_code"),
    ):
        if answers.get(key):
            system.put(dotted, answers[key])
    kind = answers.get("system_type")
    if kind:
        if kind not in SYSTEM_TYPES:
            raise click.BadParameter(
                f"system_type {kind!r} is not one of {', '.join(SYSTEM_TYPES)}",
                param_hint="--answers",
            )
        system.put("requirements.system_type", kind)
    kind = system.requirements.get("system_type")
    if kind == "agent" and not system.requirements.get("sla"):
        system.put("requirements.sla", {"agent": {"p99_ms": 5000, "throughput_qps": 2}})
    if answers.get("data_sources"):
        # A source the draft already has keeps what the answers do not say, such
        # as where an example's documents are uploaded or what it writes.
        drafted = {
            s.get("name"): s for s in system.requirements.get("data_sources") or []
        }
        sources = []
        for source in answers["data_sources"]:
            name = _ident(str(source.get("name") or ""))
            source_kind = source.get("kind") or "synthetic"
            entry = {**drafted.get(name, {}), "name": name, "kind": source_kind}
            if source_kind == "feature_group":
                entry.update(version=int(source.get("version") or 1), status="present")
            elif source_kind == "file":
                entry.setdefault("status", "needs_download")
            else:
                entry["kind"] = "synthetic"
                entry["shape"] = (
                    "events" if source.get("shape") == "events" else "batch"
                )
                entry["status"] = "needs_generation"
                if source.get("story"):
                    system.put(f"data.{name}.generator.story", source["story"])
                system.put("data.status", "pending")
            sources.append(entry)
        system.put("requirements.data_sources", sources)
    app = answers.get("app")
    if app:
        wanted = bool(app.get("wanted", True))
        system.put(
            "app",
            {
                **(system.doc.get("app") or {}),
                **{k: v for k, v in app.items() if k in ("kind", "description") and v},
                "wanted": wanted,
                "status": "pending" if wanted else "skipped",
            },
        )
    monitoring = answers.get("monitoring")
    if monitoring:
        if not isinstance(monitoring, dict) or kind not in ("batch", "realtime"):
            raise click.BadParameter(
                "monitoring is an object, for a batch or realtime system",
                param_hint="--answers",
            )
        record = {"feature_logging": bool(monitoring.get("feature_logging"))}
        watch = str(monitoring.get("watch") or "").strip()
        if watch:
            record["watch"] = watch
        if monitoring.get("tracing"):
            record["tracing"] = _tracing_record(monitoring["tracing"], kind)
        system.put("requirements.monitoring", record)
    if answers.get("repo"):
        system.put("system.repo", repo_record(answers["repo"]))
    if kind == "agent" and answers.get("llm") is not None:
        _record_llm(system, answers["llm"])


def _slug(value: str) -> str:
    if not SLUG.match(value):
        raise click.BadParameter("lowercase letters, digits and hyphens, e.g. churn")
    return value


def _target(system: _System, prefetch: _Prefetch) -> None:
    system.put(
        "system.target",
        {"cluster": prefetch.host, "project": prefetch.project, "stage": "development"},
    )


def _cadence(system: _System) -> None:
    options = ["hourly", "daily", "weekly"]
    picked = _choose(
        "How often are predictions made, or the dashboard updated?",
        [
            ("Hourly", ""),
            ("Daily", "recommended for most"),
            ("Weekly", ""),
            ("Other", ""),
        ],
        default=1,
    )
    cadence = (
        options[picked]
        if picked < 3
        else click.prompt("Cadence, e.g. every 6 hours or a cron expression")
    )
    system.put("requirements.sla", {"batch": {"cadence": cadence}})
    system.save()


def _data(ctx: click.Context, system: _System, prefetch: _Prefetch) -> None:
    groups = prefetch.ready().feature_groups
    suggested = getattr(system, "suggested", [])
    extra = [
        "Upload or point at files",
        "Generate synthetic data",
        "Add a new data source",
    ]
    options = [_group_label(*group) for group in groups] + extra
    default = [i for i, (name, _, _) in enumerate(groups) if name in suggested]
    if not groups:
        default = [len(options) - 2]
    for i in _choose_many("Which data should it learn from?", options, default):
        if i < len(groups):
            source = _feature_group_source(*groups[i])
        elif options[i] == extra[0]:
            source = _files(system)
        elif options[i] == extra[1]:
            source = _synthetic(system)
        else:
            source = _datasource(ctx, system)
            if source is None:
                continue
        system.put("requirements.data_sources", source, append=True)
    system.save()


def _group_label(name: str, version: int, store: str | None) -> str:
    """A feature group as the data question offers it, with the shared store it is in."""
    label = f"{name} v{version}"
    return f"{label} in {store}" if store else label


def _feature_group_source(name: str, version: int, store: str | None) -> dict:
    """A feature group as `requirements.data_sources` records it, with the shared store it is in."""
    source = {"name": name, "kind": "feature_group", "version": version}
    if store:
        source["feature_store"] = store
    source["status"] = "present"
    return source


def _files(system: _System) -> dict:
    path = Path(click.prompt("Path to the file or directory")).expanduser()
    name = click.prompt("Name for this source", default=path.stem.replace("-", "_"))
    from hopsworks.cli.commands import mlsystem

    mount = mlsystem.hopsfs_mount()
    if mount is not None and mount.resolve() in path.resolve().parents:
        location = path.resolve().relative_to(mount.resolve()).as_posix()
    else:
        location = f"Resources/{system.target.name}/data/"
        subprocess.run(["hops", "files", "mkdir", location], check=False)
        done = subprocess.run(
            ["hops", "files", "upload", str(path), location], check=False
        )
        if done.returncode != 0:
            raise click.ClickException(f"uploading {path} failed")
    return {"name": name, "kind": "file", "location": location, "status": "present"}


def _synthetic(system: _System) -> dict:
    shape = ["batch", "events"][
        _choose(
            "What shape is the synthetic data?",
            [
                ("Tables", "one row per entity"),
                ("Events", "a stream of timestamped events"),
            ],
        )
    ]
    name = click.prompt("Name for this source", value_proc=_ident)
    story = click.prompt(
        "Its story in one sentence (who, how many, what drives the label)"
    )
    system.put(f"data.{name}.generator.story", story)
    system.put("data.status", "pending")
    return {
        "name": name,
        "kind": "synthetic",
        "shape": shape,
        "status": "needs_generation",
    }


def _ident(value: str) -> str:
    if not re.match(r"^[a-z][a-z0-9_]*$", value):
        raise click.BadParameter("lowercase letters, digits and underscores")
    return value


def _datasource(ctx: click.Context, system: _System) -> dict | None:
    """Create a connector through `hops datasource create`; secrets go in by environment."""
    from hopsworks.cli.commands.datasource import datasource_group

    create = datasource_group.commands["create"]
    kinds = sorted(create.commands)
    kind = kinds[
        _choose(
            "Which system holds the data?",
            [(k, create.commands[k].get_short_help_str(60)) for k in kinds],
            default=kinds.index("sql") if "sql" in kinds else 0,
        )
    ]
    command = create.commands[kind]
    argv = ["hops", "datasource", "create", kind]
    env = dict(os.environ)
    for param in command.params:
        envvar = getattr(param, "envvar", None)
        secret = isinstance(envvar, str) and envvar.startswith("HOPSWORKS_DS_")
        label = param.name.replace("_", " ")
        if isinstance(param, click.Argument):
            connector = click.prompt("Connector name", value_proc=_ident)
            argv.append(connector)
        elif secret:
            value = click.prompt(
                f"{label} (hidden; empty for none)",
                hide_input=True,
                default="",
                show_default=False,
            )
            if value:
                env[envvar] = value
        elif param.required:
            choices = getattr(param.type, "choices", None)
            text = f"{label}" + (f" ({'/'.join(choices)})" if choices else "")
            argv += [param.opts[0], click.prompt(text)]
    output.info("Running: " + shlex.join(argv))
    done = subprocess.run(argv, env=env, check=False)
    if done.returncode != 0:
        output.warn("The data source was not created; continuing without it.")
        return None
    table = click.prompt(
        "Table to read, if you know it (empty to choose later)",
        default="",
        show_default=False,
    )
    source = {"name": connector, "kind": "datasource", "type": kind}
    source.update({"connector": connector, "status": "connected"})
    if table:
        source["table"] = table
    return source


def _batch(ctx: click.Context, system: _System, prefetch: _Prefetch) -> None:
    if not system.requirements.get("sla"):
        _cadence(system)
    if not system.requirements.get("data_sources"):
        _data(ctx, system, prefetch)
    if "app" in system.doc:
        return
    picked = _choose(
        "How are the predictions used?",
        [
            ("A dashboard", "a list people read, refreshed on the cadence"),
            ("An app", "a Python app with a JavaScript UI"),
            ("Neither", "another system reads the prediction table"),
        ],
    )
    if picked == 2:
        system.put("requirements.consumers", "api")
        system.put("app", {"wanted": False, "status": "skipped"})
    else:
        how = click.prompt("Describe who uses them and how")
        system.put("requirements.consumers", "ui")
        system.put(
            "app",
            {
                "wanted": True,
                "kind": "dashboard" if picked == 0 else "query_ui",
                "description": how,
                "status": "pending",
            },
        )
    system.save()


def _realtime(ctx: click.Context, system: _System, prefetch: _Prefetch) -> None:
    if not system.requirements.get("data_sources"):
        _data(ctx, system, prefetch)
    if "app" not in system.doc:
        wanted = click.confirm(
            click.style("Build an app to try the deployment?", bold=True), default=True
        )
        system.put("requirements.consumers", "api")
        system.put(
            "app",
            {
                "wanted": wanted,
                "kind": "query_ui",
                "status": "pending" if wanted else "skipped",
            },
        )
        system.save()
    if system.requirements.get("sla"):
        return
    latency = [50, 100, 500]
    picked = _choose(
        "Latency: p99 under",
        [("50 ms", ""), ("100 ms", "recommended"), ("500 ms", ""), ("Other", "")],
        default=1,
    )
    p99 = latency[picked] if picked < 3 else click.prompt("p99 in ms", type=int)
    rates = [10, 100, 1000]
    picked = _choose(
        "Throughput: requests per second",
        [("10", ""), ("100", "recommended"), ("1000", ""), ("Other", "")],
        default=1,
    )
    qps = (
        rates[picked] if picked < 3 else click.prompt("Requests per second", type=float)
    )
    system.put("requirements.sla", {"realtime": {"p99_ms": p99, "throughput_qps": qps}})
    system.save()


def _agent(ctx: click.Context, system: _System, prefetch: _Prefetch) -> None:
    if not system.requirements.get("data_sources"):
        _data(ctx, system, prefetch)
        wanted = click.confirm(
            click.style("Build an app to try the agent?", bold=True), default=True
        )
        system.put(
            "app",
            {
                "wanted": wanted,
                "kind": "chat",
                "status": "pending" if wanted else "skipped",
            },
        )
        system.put("requirements.sla", {"agent": {"p99_ms": 5000, "throughput_qps": 2}})
    agent = (system.doc.get("inference") or {}).get("agent") or {}
    # A system recorded before the LLM gateway pick keeps its account variables.
    if agent.get("llm"):
        return
    prefetch.ready()
    _record_llm(system, ask_llm(llm_models(ctx)))
    system.save()


def _record_llm(system: _System, pick: dict) -> None:
    if system.doc.get("inference"):
        system.put("inference.agent.llm", pick)
    else:
        system.put(
            "inference", {"mode": "agent", "agent": {"llm": pick}, "status": "pending"}
        )


def llm_models(ctx: click.Context) -> dict:
    """List the models of the project's LLM gateway; a failed listing stops the command.

    Args:
        ctx: The command's context, which holds the session.

    Returns:
        The models, as `ModelServing.get_llm_models` lists them.
    """
    try:
        return session.get_project(ctx).get_model_serving().get_llm_models()
    except Exception as exc:  # noqa: BLE001 - reported as the reason the build stops
        raise click.ClickException(
            f"Could not list the models of the project's LLM gateway: {exc}"
        ) from exc


def ask_llm(
    models: dict,
    default: dict | None = None,
    required: bool = True,
    question: str = "Which LLM should the agent call?",
    sources: Sequence[str] = LLM_SOURCES,
) -> dict:
    """Ask which model of the project's LLM gateway the agent calls, and return the pick.

    The options are the project default model, only when the project can call it, and the models of `sources` that serve the chat API.
    A model listed as unavailable is shown with the server's reason and refused when picked.
    The option preselected, which Enter takes, is `default` when it can be picked, else `llm_start`'s, as the Factory page and an answers file start.
    The agent authenticates to the gateway with its own serving key, so nothing is asked of the user's credentials.

    Args:
        models: What `ModelServing.get_llm_models` returned.
        default: The pick to preselect, such as a preset's.
        required: False for an optional field, which stays at the project default, unchecked, when nothing can be picked.
        question: What to ask, such as a factory field's label.
        sources: The sources a model picked may have, a factory field's `sources`.

    Returns:
        `{"source": "DEFAULT"}`, or the chosen model's `{"source", "id"}`.

    Raises:
        click.ClickException: When the field is required and the project has no model the agent can call.
    """
    project_default = {"source": "DEFAULT"}
    followable = llm_problem(project_default, models) is None
    choices = llm_choices(models, sources) if models.get("available") else []
    picks = ([project_default] if followable else []) + [
        {"source": m["source"], "id": m["id"]} for m in choices
    ]
    usable = [p for p in picks if llm_problem(p, models) is None]
    if not usable:
        if not required:
            click.echo(
                click.style(
                    f"{question}: no model of the project can be picked; left at the project default.",
                    dim=True,
                )
            )
            return project_default
        raise click.ClickException(
            llm_problem(project_default, models)
            or "The project has no LLM that serves the chat API."
        )
    options = (
        [("The project default model", models["default_model"].get("id", ""))]
        if followable
        else []
    ) + [
        (
            str(m.get("name") or m["id"]),
            f"{m['source'].lower()} {m['id']}"
            + (
                ""
                if m.get("status") in (None, "RUNNING")
                else f", {m['status'].lower()}"
            )
            + (
                f": {m['reason']}"
                if m.get("status") == "UNAVAILABLE" and m.get("reason")
                else ""
            ),
        )
        for m in choices
    ]
    start = default if default in usable else llm_start(models, sources)
    while True:
        picked = picks[_choose(question, options, picks.index(start))]
        problem = llm_problem(picked, models)
        if problem is None:
            return picked
        output.warn(problem)


def _in_hopsworks_home(path: Path) -> bool:
    home = os.environ.get("HOPSFS_USER_HOME_DIR")
    if not home:
        return False
    resolved, root = path.resolve(), Path(home).resolve()
    return resolved == root or root in resolved.parents


def _repository_choice(cwd: Path) -> str:
    """The repository URL the code goes to, or "new" for one created at build start.

    A Hopsworks home is never offered, even when an earlier build made it a work
    tree: each system there is a repository of its own, rooted at its directory.
    """
    if _in_hopsworks_home(cwd):
        return "new"
    try:
        origin = subprocess.run(
            ["git", "-C", str(cwd), "remote", "get-url", "origin"],
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        ).stdout.strip()
    except OSError:  # No git installed, as is common on Windows.
        origin = ""
    options = [("A new private GitHub repository", "created when the build starts")]
    if origin:
        options.insert(0, (f"This repository ({origin})", "recommended"))
    picked = _choose("Where should the code go?", options)
    return origin if origin and picked == 0 else "new"


def _repository(system: _System) -> None:
    system.put("system.repo", {"url": _repository_choice(system.target.parent)})
    system.save()


# endregion

# region Launch


def _register(ctx: click.Context, system: _System) -> None:
    """Add the system to the project's registry, so every member sees it in the Hopsworks UI."""
    from hopsworks.cli import factory_spec
    from hopsworks.cli.commands import mlsystem

    name = (system.doc.get("system") or {}).get("name")
    try:
        factory_spec.record_factory(ctx.meta.get(factory_spec.META), system.target)
        kind = system.requirements.get("system_type") or "batch"
        mlsystem.register(
            ctx,
            system.target,
            name,
            factory_spec.factory_name(ctx, f"ml-{kind}", system.target),
        )
    except Exception as exc:  # noqa: BLE001 - the interview is recorded either way
        output.warn(
            f"Not registered in the project's ML systems ({exc}); run `hops factory system register {shlex.quote(str(system.target))}`."
        )


def _launch(ctx: click.Context, system: _System, launch: bool) -> None:
    from hopsworks.cli import factory_spec
    from hopsworks.cli.commands import analytics

    output.success(f"Interview recorded in {system.target / 'system.yaml'}")
    # The interview made the directory from the template; an existing repository is the user's.
    repo = (system.doc.get("system") or {}).get("repo")
    if isinstance(repo, dict) and repo.get("url") in ("new", "local"):
        factory_spec.trust(system.target)
    _register(ctx, system)
    subprocess.run([sys.executable, str(system.target / "status.py")], check=False)
    analytics._launch(system.target, launch, f"/hops-build {system.target.name}")


def create(ctx: click.Context, answers: dict, launch: bool) -> Path:
    """Record the ML system the answers describe in ./<slug>/system.yaml, ask what they leave out, then build it.

    With HOPS_NO_INPUT=1, as the Factory runs it in a Terminal tab no one sees, nothing is asked:
    the build's Claude Code asks what the answers leave out in its first questions, which the
    Factory shows in the system's chat.
    An existing system of that slug is resumed and the answers are not applied again.

    Args:
        ctx: Click context.
        answers: The answers of the factory's form.
        launch: Start Claude Code on the system.

    Returns:
        The system's directory.
    """
    return _run(
        ctx,
        launch,
        lambda prefetch: _from_answers(prefetch, Path.cwd(), answers),
    )


def resume(ctx: click.Context, target: Path, launch: bool) -> None:
    """Ask what the system in `target` still lacks, then start or resume its build.

    Args:
        ctx: Click context.
        target: The system's directory.
        launch: Start Claude Code on the system.
    """
    _run(ctx, launch, lambda prefetch: _System(target))


def _run(ctx: click.Context, launch: bool, open_system, ask: bool = True) -> Path:
    # Create and resume alike: where nobody can answer, the build asks in the chat.
    ask = ask and os.environ.get("HOPS_NO_INPUT") != "1"
    prefetch = _Prefetch(ctx)
    system = open_system(prefetch)
    try:
        _finish(ctx, prefetch, system, launch, ask)
    finally:
        # A login still importing the SDK at interpreter exit fails noisily.
        if prefetch.ident is not None:
            prefetch.join(timeout=15)
    return system.target


def _finish(
    ctx: click.Context,
    prefetch: _Prefetch,
    system: _System,
    launch: bool,
    ask: bool = True,
) -> None:
    if system.requirements.get("status") == "met":
        _launch(ctx, system, launch)
        return
    if not ask:
        # A system in a Hopsworks home is a new repository of its own; anywhere
        # else, the build asks where the code goes.
        if not system.doc.get("system", {}).get("repo") and _in_hopsworks_home(
            system.target.parent
        ):
            _repository(system)
        _launch(ctx, system, launch)
        return
    asks_requirements = (
        not system.doc.get("system", {}).get("example")
        or system.requirements.get("system_type") == "agent"
    )
    prefetch.list_feature_groups = asks_requirements and not system.requirements.get(
        "data_sources"
    )
    prefetch.start()
    prefetch.ready()
    # Login can select a default project when the local config leaves it blank.
    target = system.doc.get("system", {}).get("target")
    if isinstance(target, dict) and target.get("project") == "" and prefetch.project:
        system.put("system.target.project", prefetch.project)
        system.save()
    if prefetch.error:
        output.warn(
            f"Could not list the project ({prefetch.error}); lists will be empty."
        )
    if asks_requirements:
        {"batch": _batch, "realtime": _realtime, "agent": _agent}[
            system.requirements["system_type"]
        ](ctx, system, prefetch)
    if not system.doc.get("system", {}).get("repo"):
        _repository(system)
    _launch(ctx, system, launch)


# endregion
