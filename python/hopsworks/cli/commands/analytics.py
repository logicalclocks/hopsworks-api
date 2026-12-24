"""Analytics layers, built by the ``analytics-bronze``, ``analytics-silver``, ``analytics-gold`` and ``analytics-semantic`` factories.

``hops factory run analytics-bronze|analytics-silver|analytics-gold|analytics-semantic`` records a
layer's request, as the factory's form collects it, in ``<slug>/system.yaml``,
registers the layer so the Factory lists it, and starts Claude Code with
``/hops-bronze <slug>``, ``/hops-silver <slug>``, ``/hops-gold <slug>`` or
``/hops-semantic-layer <slug>`` to build it.
A bronze layer is generated data: one of the generators in the hops-analytics
references, such as the clickstream example's, copied into the layer.
A semantic layer is a blueprint from the same references, such as the ecommerce example's:
generated tables, the metric definitions registered as their semantic project, and a chat app.
A gold layer is built as data marts, each added, changed and deleted on its own;
those commands, the backfill and the layer's status are ``hops factory system``
commands.
"""

from __future__ import annotations

import json
import re
import shlex
import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING, Any

import click
from hopsworks.cli import output, session, versions
from hopsworks.cli.factory_spec import repo_record, repository_problems


if TYPE_CHECKING:
    from typing import Protocol

    class _OwnershipCheck(Protocol):
        def __call__(
            self,
            kind: str,
            name: str,
            *,
            version: int | None = None,
            description: str | None = None,
        ) -> None: ...


REFERENCES = (
    Path(__file__).resolve().parents[2]
    / "skills"
    / "data"
    / "hops-analytics"
    / "references"
)
TEMPLATE = REFERENCES / "silver_template"
# The job runner, dbt project and test harness of a silver layer built with dbt, and of a gold layer's marts.
DBT_LAYER = REFERENCES / "dbt_layer"
GOLD_TEMPLATE = REFERENCES / "gold_template"
BRONZE_TEMPLATE = REFERENCES / "bronze_template"
SEMANTIC_TEMPLATE = REFERENCES / "semantic_template"
SLUG = re.compile(r"^[a-z][a-z0-9-]*$")
# A layer's analytics repository is hops-<its slug without -bronze, -silver, -gold or -semantic>.
LAYER_SUFFIX = re.compile(r"-(bronze|silver|gold|semantic)$")
REPO = re.compile(r"^hops-[a-z0-9][a-z0-9-]*$")
TASKS = (
    "deduplicate",
    "cast_types",
    "standardize",
    "handle_nulls",
    "validate",
    "mask_pii",
    "conform_entities",
    "surrogate_keys",
    "referential_checks",
)
ENGINES = ("dbt_trino", "pyspark")
LIFECYCLES = ("dev", "staging", "prod")
# Quartz cron, as `hops job schedule` takes it; /hops-silver may refine the time.
CADENCES = {
    "hourly": "0 0 * * * ?",
    "daily": "0 0 1 * * ?",
    "weekly": "0 0 1 ? * MON",
}
HISTORY = ("latest", "full")
DELETES = ("ignore", "propagate")
SCHEMA_CHANGES = ("fail", "evolve")
# `interval`: one refresh of the job's own cadence. Bronze jobs fire on the same clock
# as silver ones, so with "0" a run can read a window bronze is still writing.
LOOKBACKS = ("interval", "0", "1d", "7d")
# Stale after a missed run plus slack; replayed windows after an outage are
# capped at about two weeks of runs.
FRESHNESS_HOURS = {"hourly": 2, "daily": 26, "weekly": 170}
MAX_CATCHUP_RUNS = {"hourly": 48, "daily": 14, "weekly": 4}
ANSWER_KEYS = {
    "slug",
    "name",
    "description",
    "sources",
    "tasks",
    "extra_tasks",
    "engine",
    "cadence",
    "lifecycle",
    "history",
    "deletes",
    "schema_changes",
    "lookback",
    "max_reject_pct",
    "alert_on_failure",
    "freshness_hours",
    "repo",
}
BRONZE_KEYS = {"slug", "name", "description", "lifecycle", "reference_code", "repo"}
# A generator in the references: a directory holding its bronze.yaml.
GENERATOR = re.compile(r"^[a-z][a-z0-9_]*_bronze$")
SEMANTIC_KEYS = {
    "slug",
    "name",
    "description",
    "lifecycle",
    "reference_code",
    "repo",
    "llm",
}
# A semantic layer blueprint in the references: a directory holding its semantic.yaml.
BLUEPRINT = re.compile(r"^[a-z][a-z0-9_]*_semantic$")
MODELINGS = ("star", "snowflake")
GRAIN_TYPES = (
    "transaction",
    "periodic_snapshot",
    "accumulating_snapshot",
    "aggregate",
)
ON_CHECK_FAILURE = ("fail", "quarantine", "warn")
GOLD_KEYS = {
    "slug",
    "name",
    "description",
    "queries",
    "modeling",
    "lifecycle",
    "sources",
    "standards",
    "mart",
    "repo",
}
MART_KEYS = {
    "slug",
    "name",
    "description",
    "cadence",
    "freshness_hours",
    "requirements",
}
# The requirement questions of references/gold-marts.md.
REQUIREMENT_KEYS = {
    "analysts",
    "decisions",
    "example_queries",
    "approver",
    "existing_tables",
    "grain",
    "metrics",
    "late_data",
    "restate",
    "reconcile",
    "refresh_checks",
    "invariants",
    "on_check_failure",
    "access",
    "share",
    "dashboards",
}
MART_PHASES = (
    "requirements",
    "design",
    "code",
    "backfill",
    "schedule",
    "verify",
    "dashboards",
)
# Proposed by the Factory; references/gold-marts.md, Standards.
DEFAULT_STANDARDS = {
    "naming": "fct_<process> for facts, dim_<entity> for dimensions, agg_<process>_<grain> for aggregates; snake case in the business's terms; never the name of an existing feature group",
    "modeling": "one declared grain per fact; a surrogate key on every dimension; no measure without a unit; no null foreign keys, an unknown member instead",
    "documentation": "a description on every table and column, every metric's formula in its feature group description, and a README.md per mart listing its tables, grain, metrics, owner and approver",
    "quality": "dbt tests for keys, not-null foreign keys, accepted values and the mart's invariants; reconciliation checks on every refresh; failures handled as the mart's on_check_failure says",
}


def _source_problems(sources: Any, lower: str) -> list[str]:
    if not sources:
        return [f"needs at least one {lower} feature group in sources"]
    problems = []
    for source in sources:
        if not isinstance(source, dict) or not source.get("name"):
            problems.append(f"source {source!r} needs a name")
        elif source.get("cadence", "daily") not in CADENCES:
            problems.append(
                f"source {source['name']}: cadence must be one of {', '.join(CADENCES)}"
            )
    return problems


def _repo_problems(answers: dict) -> list[str]:
    repo = answers.get("repo")
    if isinstance(repo, dict):
        return repository_problems(repo, "repo")
    if repo and not REPO.match(str(repo)):
        return ["repo must be hops- followed by lowercase letters, digits and hyphens"]
    return []


def _problems(answers: dict) -> list[str]:
    problems = [f"unknown answer {k!r}" for k in sorted(set(answers) - ANSWER_KEYS)]
    problems += _repo_problems(answers)
    if not SLUG.match(str(answers.get("slug", ""))):
        problems.append(
            "slug must be lowercase letters, digits and hyphens, starting with a letter"
        )
    problems += _source_problems(answers.get("sources"), "bronze")
    problems += [
        f"unknown task {t!r}" for t in answers.get("tasks") or [] if t not in TASKS
    ]
    if answers.get("engine", "dbt_trino") not in ENGINES:
        problems.append(f"engine must be one of {', '.join(ENGINES)}")
    if answers.get("cadence", "daily") not in CADENCES:
        problems.append(f"cadence must be one of {', '.join(CADENCES)}")
    if answers.get("lifecycle", "dev") not in LIFECYCLES:
        problems.append(f"lifecycle must be one of {', '.join(LIFECYCLES)}")
    for key, allowed in (
        ("history", HISTORY),
        ("deletes", DELETES),
        ("schema_changes", SCHEMA_CHANGES),
        ("lookback", LOOKBACKS),
    ):
        if key in answers and answers[key] not in allowed:
            problems.append(f"{key} must be one of {', '.join(allowed)}")
    pct = answers.get("max_reject_pct", 5)
    if not isinstance(pct, (int, float)) or not 0 <= pct <= 100:
        problems.append("max_reject_pct must be a number from 0 to 100")
    hours = answers.get("freshness_hours", 1)
    targets = hours.values() if isinstance(hours, dict) else [hours]
    if any(not isinstance(h, (int, float)) or h <= 0 for h in targets):
        problems.append("freshness_hours must be a positive number of hours")
    return problems


def _repo_prefix(slug: str) -> str:
    """The analytics a layer belongs to: its slug without a -silver or -gold suffix."""
    return LAYER_SUFFIX.sub("", slug) or slug


def _layer_dirs(cwd: Path):
    """Every layer directory under cwd: in an analytics repository, or on its own as before."""
    for spec in [*cwd.glob("hops-*/*/system.yaml"), *cwd.glob("*/system.yaml")]:
        yield spec.parent


def _builder_repo(cwd: Path, sources: list[dict], kind: str) -> Path | None:
    """The analytics repository of the `kind` layer that builds any of these tables, if it has one."""
    import yaml

    wanted = {s.get("name") for s in sources}
    for directory in _layer_dirs(cwd):
        if not REPO.match(directory.parent.name) or directory.parent == cwd:
            continue
        doc = (
            yaml.safe_load((directory / "system.yaml").read_text(encoding="utf-8"))
            or {}
        )
        built = {t.get("name") for t in (doc.get("outputs") or {}).get("tables") or []}
        if _kind(doc) == kind and built & wanted:
            return directory.parent
    return None


def _repo_dir(cwd: Path, answers: dict, kind: str) -> Path:
    """The analytics repository a new layer goes in, one git work tree for its layers.

    The answers' `repo`, else the repository of the layer below that builds its
    sources (bronze for silver, silver for gold), else `hops-<prefix>` from the
    layer's slug, reused when it exists.
    """
    if isinstance(answers.get("repo"), str) and answers["repo"]:
        return cwd / answers["repo"]
    below = {"silver": "bronze", "gold": "silver"}.get(kind)
    if below:
        found = _builder_repo(cwd, answers.get("sources") or [], below)
        if found:
            return found
    return cwd / f"hops-{_repo_prefix(answers['slug'])}"


def _trust_new(repo: Path, answers: dict, fresh: bool) -> None:
    """Trust a work tree this layer created, never one the user named or an existing repository."""
    from hopsworks.cli import factory_spec

    value = answers.get("repo")
    if fresh and not isinstance(value, str) and factory_spec.creates_repo(value):
        factory_spec.trust(repo)


def _layer_repo(repo: Path, answers: dict) -> dict:
    """What a layer's system.yaml records of its repository: the work tree's name, and the URL and provider of an existing one.

    A layer with no repository answer that shares a work tree with another layer takes that layer's record, so a
    pipeline kept in Hopsworks only stays local.
    """
    import yaml

    record = {"name": repo.name}
    if isinstance(answers.get("repo"), dict) and not answers["repo"].get(
        "create", True
    ):
        record.update(repo_record(answers["repo"]))
    elif isinstance(answers.get("repo"), dict) and (
        account := repo_record(answers["repo"]).get("account")
    ):
        record["account"] = account
    elif answers.get("repo") is None:
        for sibling in sorted(repo.glob("*/system.yaml")):
            try:
                found = (yaml.safe_load(sibling.read_text(encoding="utf-8")) or {}).get(
                    "layer", {}
                )
            except (OSError, yaml.YAMLError):
                continue
            known = (found or {}).get("repo") or {}
            if known.get("url") and known.get("provider"):
                record.update(url=known["url"], provider=known["provider"])
                break
    return record


def _layer_files(
    template: Path, reference: Path | None, moved: dict[str, str] | None = None
) -> dict[Path, Path]:
    """The files of a new layer by their path in it: the template's, and those of the reference layer if any.

    `moved` puts a top directory of the reference elsewhere in the layer, such as `dbt` in `marts/<mart>`.
    """
    files = {}
    for item in template.iterdir():
        if item.name == "system.yaml":
            continue
        name = ".gitignore" if item.name == "gitignore" else item.name
        files[Path(name)] = item
    if reference is None:
        return files
    ignored = {
        "__pycache__",
        ".pytest_cache",
        f"{template.name.removesuffix('_template')}.yaml",
    }
    for item in reference.rglob("*"):
        relative = item.relative_to(reference)
        if item.is_file() and ignored.isdisjoint(relative.parts):
            top = relative.parts[0]
            if moved and top in moved:
                relative = Path(moved[top], *relative.parts[1:])
            files[relative] = item
    return files


def _check_parents(target: Path, relative: Path) -> None:
    """Refuse a file under `target` when one of its directories is a link or a file."""
    for parent in relative.parents:
        directory = target / parent
        if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
            raise click.ClickException(
                f"Cannot create layer: {directory} already exists."
            )


def _holds(dest: Path, payload: bytes) -> bool:
    """Whether `dest` is a regular file with exactly `payload`, as an interrupted build leaves it."""
    return (
        not dest.is_symlink()
        and dest.is_file()
        and dest.stat().st_size == len(payload)
        and dest.read_bytes() == payload
    )


def _write_new_file(dest: Path, source: Path, payload: bytes) -> None:
    """Create `dest` with `payload` and the mode of `source`, and remove it again if writing fails."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    output_file = dest.open("xb")
    try:
        with output_file:
            output_file.write(payload)
        shutil.copymode(source, dest)
    except OSError:
        # Removed once closed, since Windows cannot remove an open file.
        dest.unlink()
        raise


def _copy_template(
    repo: Path,
    slug: str,
    template: Path,
    reference: Path | None = None,
    rendered: dict[Path, bytes] | None = None,
    moved: dict[str, str] | None = None,
) -> tuple[Path, dict]:
    """Install the generated files, reusing identical files left by an interrupted build."""
    import yaml

    target = repo / slug
    spec = target / "system.yaml"
    if target.is_symlink() or spec.is_symlink() or spec.exists():
        raise click.ClickException(f"{target} already holds a system.yaml or is a link")
    prepared = {}
    for relative, source in _layer_files(template, reference, moved).items():
        _check_parents(target, relative)
        dest = target / relative
        if rendered and relative in rendered:
            payload = rendered[relative]
        else:
            payload = source.read_bytes()
        if dest.exists() or dest.is_symlink():
            if _holds(dest, payload):
                continue
            raise click.ClickException(f"Cannot create layer: {dest} already exists.")
        prepared[dest] = (source, payload)
    target.mkdir(parents=True, exist_ok=True)
    if shutil.which("git") and not (repo / ".git").exists():
        subprocess.run(["git", "init", "-q", str(repo)], check=False)
    for dest, (source, payload) in prepared.items():
        _write_new_file(dest, source, payload)
    return target, yaml.safe_load(
        (template / "system.yaml").read_text(encoding="utf-8")
    )


def _write(directory: Path, doc: dict) -> None:
    """Write the new layer's system.yaml."""
    from hopsworks.cli import system_doc

    system_doc.create(directory, doc)


def _sync_cadences(doc: dict, hours: Any = None) -> None:
    """Give each cadence the sources use a job schedule and a freshness target, keeping those already set.

    One job runs per cadence, so a cadence no source uses any more loses both.
    `hours` overrides the freshness targets, one number or one per cadence.
    """
    sources = doc.get("sources") or []
    used = [c for c in CADENCES if any(s.get("cadence") == c for s in sources)]
    schedule = doc.setdefault("schedule", {})
    known = schedule.get("cadences") or {}
    schedule["cadences"] = {
        c: known.get(c)
        or {"cron": CADENCES[c], "max_catchup_runs": MAX_CATCHUP_RUNS[c]}
        for c in used
    }
    targets = (doc.get("freshness") or {}).get("max_age_hours")
    if not isinstance(targets, dict):
        targets = dict.fromkeys(CADENCES, targets)
    doc["freshness"] = {
        "max_age_hours": {
            c: (hours.get(c) if isinstance(hours, dict) else hours)
            or targets.get(c)
            or FRESHNESS_HOURS[c]
            for c in used
        }
    }


def _create(cwd: Path, answers: dict) -> Path:
    """Copy the silver template into ``cwd/<slug>`` and write the answers into its system.yaml."""
    repo = _repo_dir(cwd, answers, "silver")
    fresh = not repo.exists()
    engine = answers.get("engine", "dbt_trino")
    target, doc = _copy_template(
        repo,
        answers["slug"],
        TEMPLATE,
        reference=DBT_LAYER if engine == "dbt_trino" else None,
    )
    doc["layer"]["repo"] = _layer_repo(repo, answers)
    _trust_new(repo, answers, fresh)
    cadence = answers.get("cadence", "daily")
    doc["layer"].update(
        name=answers.get("name") or answers["slug"],
        slug=answers["slug"],
        description=answers.get("description", ""),
        lifecycle=answers.get("lifecycle", "dev"),
    )
    doc["sources"] = [
        {
            "name": s["name"],
            "version": s.get("version", 1),
            "cadence": s.get("cadence", cadence),
            "arrival_column": s.get("arrival_column"),
        }
        for s in answers["sources"]
    ]
    doc["tasks"] = list(answers.get("tasks") or [])
    doc["extra_tasks"] = answers.get("extra_tasks", "")
    doc["engine"] = engine
    doc["schedule"] = {"cadence": cadence, "catchup": True, "cadences": {}}
    doc["history"] = answers.get("history", "full")
    doc["deletes"] = answers.get("deletes", "ignore")
    doc["schema_changes"] = answers.get("schema_changes", "fail")
    doc["late_data"] = {"lookback": answers.get("lookback", "interval")}
    doc["quality"] = {
        "max_reject_pct": answers.get("max_reject_pct", 5),
        "alert_on_failure": bool(answers.get("alert_on_failure", True)),
    }
    doc["freshness"] = {"max_age_hours": {}}
    _sync_cadences(doc, answers.get("freshness_hours"))
    _write(target, doc)
    return target


def _mart_problems(mart: Any, taken: set[str] = frozenset()) -> list[str]:
    if not isinstance(mart, dict):
        return ["a gold layer needs a data mart"]
    problems = [f"unknown mart answer {k!r}" for k in sorted(set(mart) - MART_KEYS)]
    slug = str(mart.get("slug", ""))
    if not SLUG.match(slug):
        problems.append(
            "the mart's slug must be lowercase letters, digits and hyphens, starting with a letter"
        )
    elif slug in taken:
        problems.append(f"the layer already has a data mart {slug!r}")
    if mart.get("cadence", "daily") not in CADENCES:
        problems.append(f"the mart's cadence must be one of {', '.join(CADENCES)}")
    hours = mart.get("freshness_hours", 1)
    if hours is not None and (not isinstance(hours, (int, float)) or hours <= 0):
        problems.append("freshness_hours must be a positive number of hours")
    requirements = mart.get("requirements") or {}
    if not isinstance(requirements, dict):
        return [*problems, "requirements must be an object"]
    problems += [
        f"unknown requirement {k!r}"
        for k in sorted(set(requirements) - REQUIREMENT_KEYS)
    ]
    grain = requirements.get("grain") or {}
    if grain.get("type") and grain["type"] not in GRAIN_TYPES:
        problems.append(f"grain.type must be one of {', '.join(GRAIN_TYPES)}")
    failure = requirements.get("on_check_failure")
    if failure and failure not in ON_CHECK_FAILURE:
        problems.append(
            f"on_check_failure must be one of {', '.join(ON_CHECK_FAILURE)}"
        )
    return problems


def _gold_problems(answers: dict) -> list[str]:
    problems = [f"unknown answer {k!r}" for k in sorted(set(answers) - GOLD_KEYS)]
    problems += _repo_problems(answers)
    if not SLUG.match(str(answers.get("slug", ""))):
        problems.append(
            "slug must be lowercase letters, digits and hyphens, starting with a letter"
        )
    problems += _source_problems(answers.get("sources"), "silver")
    if answers.get("modeling", "star") not in MODELINGS:
        problems.append(f"modeling must be one of {', '.join(MODELINGS)}")
    if answers.get("lifecycle", "dev") not in LIFECYCLES:
        problems.append(f"lifecycle must be one of {', '.join(LIFECYCLES)}")
    standards = answers.get("standards") or {}
    if not isinstance(standards, dict) or set(standards) - set(DEFAULT_STANDARDS):
        problems.append(f"standards takes {', '.join(DEFAULT_STANDARDS)}")
    return problems + _mart_problems(answers.get("mart"))


def _mart(answers: dict) -> dict:
    """A data mart's entry in system.yaml, before it is built."""
    cadence = answers.get("cadence", "daily")
    return {
        "slug": answers["slug"],
        "name": answers.get("name") or answers["slug"],
        "description": answers.get("description", ""),
        "status": "draft",
        "cadence": cadence,
        "freshness_hours": answers.get("freshness_hours") or FRESHNESS_HOURS[cadence],
        "requirements": dict(answers.get("requirements") or {}),
        "phases": {phase: {"status": "pending"} for phase in MART_PHASES},
        "tables": [],
        "jobs": [],
        "applied": {},
    }


def _create_gold(cwd: Path, answers: dict) -> Path:
    """Copy the gold template into ``cwd/<slug>`` and write the answers, with the first data mart, into its system.yaml."""
    repo = _repo_dir(cwd, answers, "gold")
    fresh = not repo.exists()
    mart = _mart(answers["mart"])
    # The first mart's dbt project starts from the runner's; a mart added later copies it.
    target, doc = _copy_template(
        repo,
        answers["slug"],
        GOLD_TEMPLATE,
        DBT_LAYER,
        moved={"dbt": f"marts/{mart['slug']}"},
    )
    doc["layer"]["repo"] = _layer_repo(repo, answers)
    _trust_new(repo, answers, fresh)
    doc["layer"].update(
        name=answers.get("name") or answers["slug"],
        slug=answers["slug"],
        description=answers.get("description", ""),
        queries=answers.get("queries", ""),
        modeling=answers.get("modeling", "star"),
        lifecycle=answers.get("lifecycle", "dev"),
    )
    doc["sources"] = [
        {"name": s["name"], "version": s.get("version", 1)} for s in answers["sources"]
    ]
    standards = answers.get("standards") or {}
    doc["standards"] = {k: standards.get(k) or v for k, v in DEFAULT_STANDARDS.items()}
    doc["marts"] = [mart]
    _write(target, doc)
    return target


def _bronze_problems(answers: dict) -> list[str]:
    problems = [f"unknown answer {k!r}" for k in sorted(set(answers) - BRONZE_KEYS)]
    problems += _repo_problems(answers)
    if not SLUG.match(str(answers.get("slug", ""))):
        problems.append(
            "slug must be lowercase letters, digits and hyphens, starting with a letter"
        )
    if answers.get("lifecycle", "dev") not in LIFECYCLES:
        problems.append(f"lifecycle must be one of {', '.join(LIFECYCLES)}")
    generator = str(answers.get("reference_code") or "")
    if (
        not GENERATOR.match(generator)
        or not (REFERENCES / generator / "bronze.yaml").is_file()
    ):
        known = ", ".join(
            sorted(d.parent.name for d in REFERENCES.glob("*/bronze.yaml"))
        )
        problems.append(
            f"reference_code must name a bronze generator in the hops-analytics references: {known}"
        )
    return problems


def _create_bronze(cwd: Path, answers: dict) -> Path:
    """Copy the bronze template and the generator into ``cwd/<slug>``, and describe both in its system.yaml."""
    import yaml

    repo = _repo_dir(cwd, answers, "bronze")
    fresh = not repo.exists()
    source = REFERENCES / answers["reference_code"]
    target, doc = _copy_template(repo, answers["slug"], BRONZE_TEMPLATE, source)
    generator = yaml.safe_load((source / "bronze.yaml").read_text(encoding="utf-8"))
    doc["layer"]["repo"] = _layer_repo(repo, answers)
    _trust_new(repo, answers, fresh)
    doc["layer"].update(
        name=answers.get("name") or answers["slug"],
        slug=answers["slug"],
        description=answers.get("description", ""),
        lifecycle=answers.get("lifecycle", "dev"),
    )
    doc["generator"] = {
        "reference": answers["reference_code"],
        "program": generator["program"],
        "environment": generator["environment"],
        "backfill": generator["backfill"],
    }
    doc["tables"] = generator["tables"]
    doc["schedule"]["cadences"] = generator["cadences"]
    doc["freshness"] = {
        "max_age_hours": {c: FRESHNESS_HOURS[c] for c in generator["cadences"]}
    }
    # A generator may come with metrics over the tables it writes and a dashboard of them,
    # each built in a phase of its own once the backfill has written the tables.
    added = {}
    if generator.get("semantic"):
        name = answers["slug"].replace("-", "_")
        doc["semantic_project"] = {"name": name, **generator["semantic"]}
        doc["reconcile"] = generator.get("reconcile") or {}
        added["semantic"] = {"status": "pending"}
    if generator.get("dashboard"):
        doc["dashboard"] = generator["dashboard"]
        added["dashboard"] = {"status": "pending"}
    phases = doc["phases"]
    doc["phases"] = {
        "code": phases["code"],
        "backfill": phases["backfill"],
        **added,
        **{k: v for k, v in phases.items() if k not in ("code", "backfill")},
    }
    _write(target, doc)
    return target


def _launch(target: Path, launch: bool, request: str | None = None) -> None:
    """Start the system's agent on the system in `target` with the build lease: `request` is the slash command, /hops-silver <slug> by default.

    Every create and resume ends here. A new system records the agent
    `hops factory run --agent` chose (ctx.meta) before anything starts, also
    with --no-launch; `hops factory run --here` runs the agent in this process.
    """
    from hopsworks.cli import agents

    ctx = click.get_current_context(silent=True)
    meta = ctx.meta if ctx is not None else {}
    if agents.AGENT in meta:
        # A create that resolved to a recorded system resumes it with its own agent.
        if meta.get(agents.NEW_SYSTEM) and agents.recorded(target) is None:
            agents.record(target, meta[agents.AGENT] or agents.DEFAULT)
        else:
            agents.refuse_other(target, meta[agents.AGENT])
    agent = agents.of(target)
    request = request or f"/hops-silver {target.name}"
    if meta.get(agents.NEW_REPO):
        request = agents.with_repo_go_ahead(
            request, target.name, meta.get(agents.REPO_ACCOUNT)
        )
    command = agents.argv(agent, request)
    if not launch or not shutil.which(command[0]):
        click.echo(
            f"\nBuild it with:  cd {shlex.quote(str(target))} && hops factory launch -- {shlex.quote(request)}"
        )
        return
    agents.start(target, agent, request, lease=True, here=bool(meta.get(agents.HERE)))
    meta[agents.HANDED] = True


def _register(ctx: click.Context, target: Path, name: str, layer: str) -> None:
    from hopsworks.cli import factory_spec
    from hopsworks.cli.commands import mlsystem

    try:
        factory_spec.record_factory(ctx.meta.get(factory_spec.META), target)
        mlsystem.register(
            ctx,
            target,
            name,
            factory_spec.factory_name(ctx, f"analytics-{layer}", target),
        )
    except Exception as exc:  # noqa: BLE001 - the layer is recorded either way
        output.warn(
            f"Not registered in the project's Factory ({exc}); run `hops factory system register {shlex.quote(str(target))} --factory analytics-{layer}`."
        )


def create_bronze(ctx: click.Context, data: dict, launch: bool) -> Path:
    """Record a bronze layer of generated data in ./<slug>/system.yaml, register it, and build it with Claude Code.

    The answers name the generator (`reference_code`, a directory of the
    hops-analytics references with a bronze.yaml), which is copied into the
    layer with the tables it writes and the jobs that run it on each cadence.

    Args:
        ctx: Click context.
        data: The answers of the bronze factory's form.
        launch: Start Claude Code on the layer.

    Returns:
        The layer's directory.
    """
    problems = _bronze_problems(data)
    if problems:
        raise click.ClickException("invalid answers:\n  " + "\n  ".join(problems))
    target = _create_bronze(Path.cwd(), data)
    output.success(f"Bronze layer recorded in {target / 'system.yaml'}")
    _register(ctx, target, data.get("name") or data["slug"], "bronze")
    _launch(target, launch, f"/hops-bronze {target.name}")
    return target


def create_silver(ctx: click.Context, data: dict, launch: bool) -> Path:
    """Record a silver layer in ./<slug>/system.yaml, register it, and build it with Claude Code.

    The answers name the bronze feature groups (sources) with the cadence each
    is refreshed at, the silver tasks, any extra tasks in the user's words, the
    engine (dbt_trino or pyspark), the settings and the lifecycle of the tables.

    Args:
        ctx: Click context.
        data: The answers of the silver factory's form.
        launch: Start Claude Code on the layer.

    Returns:
        The layer's directory.
    """
    # A factory form picks each bronze table as {table: {name, version}, cadence}.
    data = {
        **data,
        "sources": [
            {**s["table"], **{k: v for k, v in s.items() if k != "table"}}
            if isinstance(s, dict) and isinstance(s.get("table"), dict)
            else s
            for s in data.get("sources") or []
        ],
    }
    problems = _problems(data)
    if problems:
        raise click.ClickException("invalid answers:\n  " + "\n  ".join(problems))
    target = _create(Path.cwd(), data)
    output.success(f"Silver layer recorded in {target / 'system.yaml'}")
    _register(ctx, target, data.get("name") or data["slug"], "silver")
    _launch(target, launch)
    return target


def _with_default_mart(data: dict) -> dict:
    """The answers with the first data mart named after the layer when the form did not name it.

    The Factory's form asks only for the layer and the mart's refresh; the
    mart's requirements left blank are drafted by /hops-gold's requirements phase.
    """
    mart = data.get("mart")
    if mart is not None and not isinstance(mart, dict):
        return data
    mart = dict(mart or {})
    slug = str(data.get("slug", ""))
    mart.setdefault("slug", _repo_prefix(slug))
    mart.setdefault("name", data.get("name") or mart["slug"])
    if data.get("description") and not mart.get("description"):
        mart["description"] = data["description"]
    return {**data, "mart": mart}


def create_gold(ctx: click.Context, data: dict, launch: bool) -> Path:
    """Record a gold layer and its first data mart in ./<slug>/system.yaml, register it, and build it with Claude Code.

    The answers describe the queries the layer serves, its Kimball model
    (star or snowflake), the silver feature groups it reads, the standards
    every mart follows, and the first data mart with its requirements.
    More marts are added by an Add data mart change request.

    Args:
        ctx: Click context.
        data: The answers of the gold factory's form.
        launch: Start Claude Code on the layer.

    Returns:
        The layer's directory.
    """
    data = _with_default_mart(data)
    problems = _gold_problems(data)
    if problems:
        raise click.ClickException("invalid answers:\n  " + "\n  ".join(problems))
    target = _create_gold(Path.cwd(), data)
    output.success(f"Gold layer recorded in {target / 'system.yaml'}")
    _register(ctx, target, data.get("name") or data["slug"], "gold")
    _launch(target, launch, f"/hops-gold {target.name}")
    return target


def _semantic_problems(answers: dict) -> list[str]:
    problems = [f"unknown answer {k!r}" for k in sorted(set(answers) - SEMANTIC_KEYS)]
    problems += _repo_problems(answers)
    if not SLUG.match(str(answers.get("slug", ""))):
        problems.append(
            "slug must be lowercase letters, digits and hyphens, starting with a letter"
        )
    if answers.get("lifecycle", "dev") not in LIFECYCLES:
        problems.append(f"lifecycle must be one of {', '.join(LIFECYCLES)}")
    if answers.get("llm") is not None:
        from hopsworks.cli.factory_spec import llm_pick_problems

        problems += llm_pick_problems(answers["llm"], "llm")
    blueprint = str(answers.get("reference_code") or "")
    if (
        not BLUEPRINT.match(blueprint)
        or not (REFERENCES / blueprint / "semantic.yaml").is_file()
    ):
        known = ", ".join(
            sorted(d.parent.name for d in REFERENCES.glob("*/semantic.yaml"))
        )
        problems.append(
            f"reference_code must name a semantic layer blueprint in the hops-analytics references: {known}"
        )
    return problems


def _create_semantic(cwd: Path, answers: dict) -> Path:
    """Copy the semantic template and the blueprint into ``cwd/<slug>``, and describe both in its system.yaml."""
    import yaml

    repo = _repo_dir(cwd, answers, "semantic")
    fresh = not repo.exists()
    slug = answers["slug"]
    source = REFERENCES / answers["reference_code"]
    blueprint = yaml.safe_load((source / "semantic.yaml").read_text(encoding="utf-8"))
    name = slug.replace("-", "_")
    settings_file = Path(blueprint["app"]["path"]) / "app.json"
    settings = json.loads((source / settings_file).read_text(encoding="utf-8"))
    settings["semantic_project"] = name
    target, doc = _copy_template(
        repo,
        slug,
        SEMANTIC_TEMPLATE,
        source,
        {settings_file: (json.dumps(settings, indent=2) + "\n").encode("utf-8")},
    )
    doc["layer"]["repo"] = _layer_repo(repo, answers)
    _trust_new(repo, answers, fresh)
    doc["layer"].update(
        name=answers.get("name") or slug,
        slug=slug,
        description=answers.get("description", ""),
        lifecycle=answers.get("lifecycle", "dev"),
    )
    doc["generator"] = {
        "reference": answers["reference_code"],
        "program": blueprint["program"],
        "environment": blueprint["environment"],
        "backfill": blueprint["backfill"],
    }
    doc["tables"] = blueprint["tables"]
    doc["schedule"]["cadences"] = blueprint["cadences"]
    doc["freshness"] = {
        "max_age_hours": {c: FRESHNESS_HOURS[c] for c in blueprint["cadences"]}
    }
    doc["semantic_project"] = {"name": name, **blueprint["semantic"]}
    doc["reconcile"] = blueprint.get("reconcile") or {}
    doc["app"] = {"name": f"{slug}-chat", **blueprint["app"]}
    # The chat app's model on the project's LLM gateway; without an answer it follows the project default.
    if answers.get("llm") is not None:
        doc["app"]["llm"] = answers["llm"]
    _write(target, doc)
    return target


def create_semantic(ctx: click.Context, data: dict, launch: bool) -> Path:
    """Record a semantic layer over generated data in ./<slug>/system.yaml, register it, and build it with Claude Code.

    The answers name the blueprint (`reference_code`, a directory of the
    hops-analytics references with a semantic.yaml): its generator, the metric
    definitions registered as the semantic project `<slug>` with underscores,
    the totals its metrics reconcile with, and the chat app `<slug>-chat`, all
    copied into the layer.

    Args:
        ctx: Click context.
        data: The answers of the semantic layer factory's form.
        launch: Start Claude Code on the layer.

    Returns:
        The layer's directory.
    """
    problems = _semantic_problems(data)
    if problems:
        raise click.ClickException("invalid answers:\n  " + "\n  ".join(problems))
    target = _create_semantic(Path.cwd(), data)
    output.success(f"Semantic layer recorded in {target / 'system.yaml'}")
    _register(ctx, target, data.get("name") or data["slug"], "semantic")
    _launch(target, launch, f"/hops-semantic-layer {target.name}")
    return target


def _kind(doc: dict) -> str:
    return (doc.get("layer") or {}).get("kind") or "silver"


def silver_jobs(outputs: dict) -> list[dict]:
    """The silver layer's jobs, one per cadence; a layer built before that has one `job`.

    Args:
        outputs: The layer's `outputs` block.

    Returns:
        The jobs, each a mapping with its name.
    """
    jobs = [j for j in outputs.get("jobs") or [] if j.get("name")]
    if not jobs and (outputs.get("job") or {}).get("name"):
        jobs = [outputs["job"]]
    return jobs


def layer_jobs(doc: dict) -> list[dict]:
    """The jobs a layer runs: silver's one per cadence, gold's every data mart's, each with its `mart`.

    Args:
        doc: The layer's system.yaml.

    Returns:
        The jobs, each a mapping with its name.
    """
    if _kind(doc) != "gold":
        return silver_jobs(doc.get("outputs") or {})
    return [
        {**job, "mart": mart.get("slug")}
        for mart in doc.get("marts") or []
        for job in mart.get("jobs") or []
        if job.get("name")
    ]


def table_version(table: dict) -> int:
    """The version a layer records for one of its tables, 1 when it records none.

    Args:
        table: The table's entry in system.yaml.

    Returns:
        The version.

    Raises:
        click.ClickException: If the recorded version is not a whole number of at least 1.
    """
    recorded = table.get("version", 1)
    # int() would read 1.9 as 1 and true as 1, naming a version the layer does not record.
    version = None
    if isinstance(recorded, float) and recorded.is_integer():
        version = int(recorded)
    elif isinstance(recorded, int) and not isinstance(recorded, bool):
        version = recorded
    elif isinstance(recorded, str) and recorded.strip().isdecimal():
        version = int(recorded)
    if version is not None and version >= 1:
        return version
    raise click.ClickException(
        f"Table {table.get('name')} records version {recorded!r}, "
        "which is not a whole number of at least 1."
    )


def layer_tables(doc: dict) -> list[dict]:
    """The tables a layer built, each once, with its `kind` (bronze, silver, rejects, or gold) and, in gold, its `mart`.

    Args:
        doc: The layer's system.yaml.

    Returns:
        The tables, each a mapping with its name, version and kind.
    """
    if _kind(doc) != "gold":
        outputs = doc.get("outputs") or {}
        return [
            {**t, "kind": kind}
            for kind, key in ((_kind(doc), "tables"), ("rejects", "rejects"))
            for t in outputs.get(key) or []
            if t.get("name")
        ]
    seen: dict[tuple, dict] = {}
    for mart in doc.get("marts") or []:
        for table in mart.get("tables") or []:
            key = (table.get("name"), table_version(table))
            if not table.get("name"):
                continue
            # The mart that builds a shared dimension owns it, not one that reads it.
            if key not in seen or (seen[key].get("shared") and not table.get("shared")):
                seen[key] = {
                    **table,
                    "table_kind": table.get("kind"),
                    "kind": "gold",
                    "mart": mart.get("slug"),
                }
    return list(seen.values())


def _protected(fg: Any, sources: set[tuple[str, int]], kind: str | None) -> str | None:
    """Why a feature group may not be deleted by a system: a layer of `kind`, or an ML system when None."""
    if (fg.name, int(fg.version)) in sources:
        return "a source of this system"
    tags = fg.get_tags() or {}
    tag = tags.get("analytics_table")
    value = getattr(tag, "value", tag)
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    layer = value.get("layer") if isinstance(value, dict) else None
    # A bronze layer deletes the bronze tables it wrote; nothing else deletes a bronze table.
    lower = {"bronze": (), "silver": ("bronze",), "gold": ("bronze", "silver")}.get(
        kind, ("bronze", "silver", "gold")
    )
    return f"a {layer} table" if layer in lower else None


def _ingested(doc: dict) -> set[tuple[str, int]]:
    """The feature groups an ingestion system's `ingestion` block records it loading."""
    ingestion = doc.get("ingestion") if isinstance(doc.get("ingestion"), dict) else {}
    written = set()
    for source in ingestion.get("sources") or []:
        for table in (source.get("tables") if isinstance(source, dict) else None) or []:
            ingested = table.get("ingested") if isinstance(table, dict) else None
            if isinstance(ingested, dict) and ingested.get("feature_group"):
                written.add(
                    (ingested["feature_group"], int(ingested.get("version", 1)))
                )
    return written


def semantic_outputs(doc: dict) -> dict[tuple[str, str], dict]:
    """Find the deployed services recorded by a silver, gold or semantic build.

    Args:
        doc: The registered Factory build definition and its outputs.

    Returns:
        The recorded outputs keyed by service kind and name.
    """
    if "layer" not in doc:
        return {}
    kind = _kind(doc)
    if kind not in {"bronze", "silver", "gold", "semantic"}:
        return {}
    entries = (doc.get("marts") or []) if kind == "gold" else [doc.get("outputs") or {}]
    services = {}
    for entry in entries:
        record = entry.get("semantic_project") or {}
        name = record.get("name")
        if not name:
            continue
        key = ("semantic project", name)
        previous_id = services.get(key, {}).get("id")
        recorded_id = record.get("id")
        if previous_id is None:
            services[key] = record
        elif recorded_id is not None and str(recorded_id) != str(previous_id):
            raise click.ClickException(
                f"Conflicting recorded IDs for semantic project {name}."
            )
    if kind == "semantic":
        app = (doc.get("outputs") or {}).get("app") or {}
        if app.get("name"):
            services["app", app["name"]] = app
    return services


def _semantic_tables(doc: dict) -> set[tuple[str, int]]:
    """The feature groups a semantic layer records among its outputs, as names and versions."""
    tables = set()
    for table in (doc.get("outputs") or {}).get("tables") or []:
        tables.add((table["name"], table_version(table)))
    return tables


# The command that shows a service's ID, for a layer built before layers recorded it.
_ID_COMMANDS = {
    "app": "hops --json app info {name}",
    "semantic project": "hops semantic show {name}",
}


def _check_service_id(kind: str, record: dict, current_id: int | None) -> None:
    name = record["name"]
    if record.get("id") is None:
        command = _ID_COMMANDS[kind].format(name=name)
        raise click.ClickException(
            f"The layer recorded no ID for {kind} {name}. Verify that it is this layer's, "
            f"record the ID `{command}` shows as `id` beside its name in system.yaml, "
            "then retry."
        )
    if current_id is None or str(current_id) != str(record["id"]):
        raise click.ClickException(
            f"{kind} {name} has id {current_id}. The layer recorded {record['id']}. Nothing was deleted."
        )


def _check_semantic_project_id(record: dict, semantic: Any) -> None:
    # Older manifests sometimes recorded only the immutable build ID.
    build_id = record.get("build")
    if record.get("id") is None and build_id is not None:
        for build in semantic.get_builds():
            if (
                str(build.id) == str(build_id)
                and build.semantic_project_id == semantic.id
            ):
                return
    _check_service_id("semantic project", record, semantic.id)


def _created_services(services: dict) -> dict:
    """The services the layer created: a semantic project or an app only when its record says a build of the layer created it."""
    created = {}
    for (kind, name), record in services.items():
        if record.get("created") is not True:
            output.info(
                f"kept {kind} {name}: system.yaml does not record that this layer created it"
            )
            continue
        created[kind, name] = record
    return created


def _checked_services(
    project: Any, services: dict
) -> tuple[list[tuple[str, Any]], list[int]]:
    """The apps and the ids of the semantic projects to delete, each still the one the layer recorded.

    Raises before anything of the layer is deleted when a service of a recorded name now has another id.
    One that is gone is left out.
    """
    from hopsworks.cli.commands.app import _app_job_id

    semantic_ids = []
    for (kind, name), record in services.items():
        if kind != "semantic project":
            continue
        semantic = project.get_semantic_layer_api().get_project(name)
        if semantic is None:
            continue
        _check_semantic_project_id(record, semantic)
        semantic_ids.append(semantic.id)

    apps = []
    for (kind, name), record in services.items():
        if kind != "app":
            continue
        app = project.get_app_api().get_app(name)
        if app is not None:
            _check_service_id(kind, record, _app_job_id(app))
            apps.append((name, app))
    return apps, semantic_ids


def _delete_services(
    project: Any, apps: list[tuple[str, Any]], semantic_ids: list[int]
) -> None:
    """Delete what `_checked_services` returned, each by its checked id, so one created under the same name since is kept."""
    # The apps first: they query the semantic project.
    for name, app in apps:
        app.delete()
        output.success(f"✓ Deleted app {name}")
    for semantic_id in semantic_ids:
        project.get_semantic_layer_api()._delete_by_id(semantic_id)


def _source_tables(doc: dict, *, whole_layer: bool) -> set[tuple[str, int]]:
    """Collect tables that a cleanup must leave for this system or its remaining marts."""
    inputs = list(doc.get("sources") or [])
    requirements = doc.get("requirements") or {}
    inputs.extend(
        source
        for source in requirements.get("data_sources") or []
        if isinstance(source, dict) and source.get("kind") == "feature_group"
    )
    protected = {
        (source.get("name"), table_version(source))
        for source in inputs
        if isinstance(source, dict)
    }
    if (doc.get("layer") or {}).get("kind") != "gold":
        return protected
    protected.update(
        (table["name"], table_version(table))
        for table in layer_tables(doc)
        if table.get("shared")
    )
    if whole_layer:
        return protected

    # Older gold manifests can list the same dimension in several marts without a shared flag.
    seen = set()
    for mart in doc.get("marts") or []:
        tables = {
            (table["name"], table_version(table))
            for table in mart.get("tables") or []
            if table.get("name")
        }
        protected.update(tables & seen)
        seen.update(tables)
    return protected


def delete_assets(
    ctx: click.Context,
    doc: dict,
    job_names: list[str],
    tables: list[tuple[str, int | None]],
    check: _OwnershipCheck | None = None,
    *,
    whole_layer: bool = False,
) -> None:
    """Delete some of what a system built: jobs, then feature groups; what is gone is skipped.

    Every feature group is checked before anything is deleted: one the system reads (its
    `sources`, or a feature group among `requirements.data_sources`), or one tagged as a lower
    analytics layer (any layer, for an ML system), stops the delete with nothing gone. An
    ingestion system may delete the bronze tables it loads itself, and no others.

    Args:
        ctx: Click context.
        doc: The system's system.yaml.
        job_names: The jobs to delete.
        tables: Feature group names and versions.
            An omitted version must resolve uniquely.
        check: Checks service and job names, and feature group names, versions and descriptions, before deletion.
        whole_layer: Delete the entire layer, including its recorded services and owned tables shared between its marts.
    """
    project = session.get_project(ctx)
    kind = (doc.get("layer") or {}).get("kind")
    sources = _source_tables(doc, whole_layer=whole_layer)
    semantic_tables = _semantic_tables(doc) if kind == "semantic" else set()
    written = _ingested(doc) - sources
    fs = project.get_feature_store() if tables else None
    found = []
    for name, version in tables:
        fg = versions.feature_group(
            fs, name, version, exact=True, version_hint=f"--table {name}:VERSION"
        )
        if fg is None:
            label = name if version is None else f"{name} v{version}"
            output.info(f"feature group {label}: gone")
            continue
        key = (fg.name, int(fg.version))
        table_layer = kind
        if key in written:
            table_layer = "bronze"
        elif key in semantic_tables:
            # The semantic blueprint tags its generated outputs as gold.
            table_layer = "gold"
        why = _protected(fg, sources, table_layer)
        if why:
            raise click.ClickException(
                f"{fg.name} v{fg.version} is {why}; a system never deletes it"
            )
        found.append(fg)
    recorded = semantic_outputs(doc)
    services = _created_services(recorded) if whole_layer else {}
    app_jobs = {name for name in job_names if ("app", name) in recorded}
    if not whole_layer:
        _check_app_jobs(project, app_jobs)
    # Apps are backed by jobs. Handle a name recorded in both lists only as an app.
    job_names = [name for name in job_names if name not in app_jobs]
    if check is not None:
        for service_kind, name in services:
            check(service_kind, name)
        for job_name in job_names:
            check("job", job_name)
        for fg in found:
            check(
                "feature group",
                fg.name,
                version=int(fg.version),
                description=getattr(fg, "description", None),
            )
    # Before the dashboards go: a refusal here says that nothing was deleted.
    apps, semantic_ids = _checked_services(project, services)
    if whole_layer:
        _delete_dashboards(project, doc)
    _delete_services(project, apps, semantic_ids)
    for job_name in job_names:
        job = project.get_job_api().get_job(job_name)
        if job is None:
            output.info(f"job {job_name}: gone")
        else:
            job.delete()
            output.success(f"✓ Deleted job {job_name}")
    for fg in found:
        fg.delete()
        output.success(f"✓ Deleted feature group {fg.name} v{fg.version}")


def _delete_dashboards(project: Any, doc: dict) -> None:
    """Delete the Superset dashboards a layer records, by id: a gold layer's marts', any other layer's in `outputs`.

    One retitled since is kept, and said so.
    A Superset that cannot be read stops the delete: the layer's directory, which goes later, holds the only record of the dashboard's id.
    """
    from hopsworks.cli import teardown

    if _kind(doc) == "gold":
        holders = doc.get("marts") or []
    else:
        holders = [doc.get("outputs") or {}]
    for holder in holders:
        for record in holder.get("dashboards") or []:
            if not isinstance(record, dict) or not isinstance(record.get("id"), int):
                continue
            name = str(record.get("name"))
            try:
                outcome = teardown.Deleter(project).delete(
                    teardown.Asset("dashboard", name, id=record["id"])
                )
            except Exception as exc:
                raise click.ClickException(
                    f"Could not delete dashboard {name} (id {record['id']}) in Superset: {exc}. "
                    "system.yaml still records it, so run the same delete again once Superset answers."
                ) from exc
            if outcome == "deleted":
                output.success(f"✓ Deleted dashboard {name}")
            else:
                output.info(outcome if outcome != "gone" else f"dashboard {name}: gone")


def _check_app_jobs(project: Any, names: set[str]) -> None:
    """Refuse, before anything is deleted, to delete a job that runs an app the layer recorded.

    The app is deleted with its whole layer, or by hand, and its job goes with it.
    A job of its name found once the app is gone could be a replacement app's, so it is never looked up.
    """
    for name in sorted(names):
        if project.get_app_api().get_app(name) is not None:
            raise click.ClickException(
                f"Kept job {name}: it runs the app {name} this layer recorded. "
                "The server deletes apps by name, so it could delete a replacement. "
                f"Verify ownership and remove the app separately (hops app delete {name}). "
                "Nothing was deleted."
            )
    for name in sorted(names):
        output.info(f"job {name}: gone with the app this layer recorded")


def delete_layer(
    ctx: click.Context,
    directory: Path,
    doc: dict,
    check: _OwnershipCheck | None = None,
) -> str:
    """Delete a layer's jobs and feature groups (in gold, every data mart's), then its directory.

    A layer never deletes the tables it reads: a feature group that is one of
    its sources, or is tagged as a lower layer (bronze, and silver from gold),
    stops the delete before anything is deleted.

    Args:
        ctx: Click context.
        directory: The layer's directory.
        doc: The layer's system.yaml.
        check: Ownership check for the kind and name, with the version for feature groups.

    Returns:
        What was deleted.
    """
    from hopsworks.cli import teardown

    owned_tables = [
        (table["name"], table_version(table))
        for table in layer_tables(doc)
        if not table.get("shared")
    ]
    delete_assets(
        ctx,
        doc,
        [j["name"] for j in layer_jobs(doc)],
        owned_tables,
        check,
        whole_layer=True,
    )
    teardown.delete_code(directory)
    repo = directory.parent
    # In an analytics repository the other layers stay; record that this one went.
    if (repo / ".git").exists() and shutil.which("git"):
        git = ["git", "-C", str(repo)]
        subprocess.run([*git, "add", "-A", "--", directory.name], check=False)
        subprocess.run(
            [
                *git,
                "commit",
                "-q",
                "-m",
                f"[{directory.name}] delete layer",
                "--",
                directory.name,
            ],
            check=False,
            capture_output=True,
        )
    return "deleted"


def layer_status(
    project: Any,
    directory: Path,
    doc: dict,
    hours: int,
    no_summary: bool,
    out: Path | None = None,
) -> None:
    """Report the health of a layer as an HTML page, by default status/report.html in its directory.

    For each of the layer's jobs, its runs in the last HOURS with the log tail
    of each failure; for each table it built, its rows, when it was last
    written against the freshness target, in silver its share of rejected rows
    against the quality gate, and its file layout from the table's files, as
    hops-table-maintenance reads them.

    Args:
        project: The project the layer is in.
        directory: The layer's directory.
        doc: The layer's system.yaml.
        hours: How far back to read the job runs.
        no_summary: Skip the summary the layer's agent writes.
        out: Where to write the page; default: status/report.html in the layer's directory.
    """
    from hopsworks.cli import agents, health, silver_status

    facts = silver_status.collect(project, doc, directory.name, hours)
    if output.JSON_MODE:
        output.print_json(facts)
        return
    summary = None if no_summary else health.summarize(facts, agents.of(directory))
    target = out or directory / "status" / "report.html"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(health.render(facts, summary), encoding="utf-8")
    c = facts["counts"]
    output.success(
        f"{facts['overall']}: {c['failed_runs']} of {c['runs']} job runs failed in {hours} h, "
        f"{c['broken_jobs']} jobs missing or unreadable, "
        f"{c['table_problems']} of {c['tables']} tables with problems; report in {target}"
    )
