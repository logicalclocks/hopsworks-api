"""``hops job`` — Hopsworks jobs (reads + lifecycle writes).

Run, stop, schedule, unschedule, and log retrieval all go through the SDK
``Job``/``Execution`` classes. History uses ``job.get_executions()`` and
follows the same memoized-session pattern as the rest of the CLI.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import tempfile
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import click
from hopsworks.cli import output, session
from hopsworks.cli.commands.agent import _llm_pick


if TYPE_CHECKING:
    from collections.abc import Callable


def _user_label(value: Any) -> str:
    """Render a Hopsworks user reference (dict / str / object) as one string.

    The REST API returns ``creator`` as a dict (``{username, firstname, ...}``)
    on some endpoints and as a username string on others. Pick the most useful
    field; fall back to ``"-"`` rather than the dict's repr.
    """
    if not value:
        return "-"
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        return (
            value.get("username")
            or value.get("email")
            or f"{value.get('firstname', '')} {value.get('lastname', '')}".strip()
            or "-"
        )
    return getattr(value, "username", None) or getattr(value, "email", None) or "-"


def _ts_label(value: Any) -> str:
    """Render a Hopsworks timestamp (epoch ms / ISO string / None) as ISO-8601.

    Job endpoints return ``creationTime`` as epoch milliseconds; some other
    endpoints return ISO strings. Normalize to ISO-8601 UTC for display.
    """
    if value in (None, "", "-"):
        return "-"
    if isinstance(value, (int, float)):
        seconds = value / 1000 if value > 10**12 else value
        from datetime import datetime as _dt  # noqa: PLC0415

        return _dt.fromtimestamp(seconds, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
    return str(value)


@click.group("job")
def job_group() -> None:
    """Job commands."""


@job_group.command("list")
@click.pass_context
def job_list(ctx: click.Context) -> None:
    """List every job defined in the active project.

    Args:
        ctx: Click context.
    """
    project = session.get_project(ctx)
    try:
        jobs = project.get_job_api().get_jobs()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list jobs: {exc}") from exc

    rows = []
    for j in jobs or []:
        rows.append(
            [
                getattr(j, "id", "?"),
                getattr(j, "name", "?"),
                getattr(j, "job_type", "-"),
                _user_label(getattr(j, "creator", None)),
                _ts_label(getattr(j, "creation_time", None)),
            ]
        )
    output.print_table(["ID", "NAME", "TYPE", "CREATOR", "CREATED"], rows)


@job_group.command("info")
@click.argument("name")
@click.pass_context
def job_info(ctx: click.Context, name: str) -> None:
    """Show the configuration of a single job.

    Args:
        ctx: Click context.
        name: Job name.
    """
    project = session.get_project(ctx)
    try:
        job = project.get_job_api().get_job(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Job '{name}' not found: {exc}") from exc
    if job is None:
        raise click.ClickException(f"Job '{name}' not found.")

    schedule = getattr(job, "job_schedule", None)
    if output.JSON_MODE:
        info = _job_to_dict(job)
        info["schedule"] = _schedule_to_dict(schedule) if schedule else None
        output.print_json(info)
        return

    rows = [
        ["ID", getattr(job, "id", "?")],
        ["Name", getattr(job, "name", "?")],
        ["Type", getattr(job, "job_type", "-")],
        ["Creator", _user_label(getattr(job, "creator", None))],
        ["Created", _ts_label(getattr(job, "creation_time", None))],
        ["Description", output.first_line(getattr(job, "description", None))],
        ["Tags", output.format_mapping(output.read_tags(job))],
        ["Schedule", _schedule_label(schedule)],
    ]
    output.print_table(["FIELD", "VALUE"], rows)


def _schedule_label(schedule: Any) -> str:
    if schedule is None:
        return "-"
    state = "" if getattr(schedule, "enabled", True) else ", disabled"
    return f"{getattr(schedule, 'cron_expression', '?')}, next run {_next_run(schedule)}{state}"


def _next_run(schedule: Any) -> str:
    """The schedule's next fire, which with catch-up can be in the past: a missed window not replayed yet."""
    when = getattr(schedule, "next_execution_date_time", None)
    if when is None:
        return "-"
    behind = when.tzinfo is not None and when < datetime.now(timezone.utc)
    return f"{_utc(when)}{', catching up on missed runs' if behind else ''}"


def _job_to_dict(job: Any) -> dict[str, Any]:
    config = getattr(job, "config", None)
    creator = getattr(job, "creator", None)
    if creator is not None and not isinstance(creator, (str, dict)):
        creator = {
            k: v
            for k, v in (
                ("username", getattr(creator, "username", None)),
                ("email", getattr(creator, "email", None)),
                ("firstname", getattr(creator, "firstname", None)),
                ("lastname", getattr(creator, "lastname", None)),
            )
            if v is not None
        } or _user_label(creator)
    return {
        "id": getattr(job, "id", None),
        "name": getattr(job, "name", None),
        "type": getattr(job, "job_type", None),
        "creator": creator,
        "creation_time": getattr(job, "creation_time", None),
        "description": getattr(job, "description", None),
        "tags": output.read_tags(job),
        "config": config.to_dict() if hasattr(config, "to_dict") else config,
    }


# region Write commands


# The main class of the backend's default Spark configuration, which runs a Python script.
_PYTHON_RUNNER = "org.apache.spark.deploy.PythonRunner"
_SPARK_FILES = {"PYSPARK": (".py", ".ipynb"), "SPARK": (".jar",)}


def _set_spark_entry(
    config: dict, job_type: str, app_path: str, main_class: str | None
) -> None:
    """Set the entry class of a Spark JAR, and refuse an application the job type cannot run.

    The backend takes a Spark job's type from its entry class, so a PYSPARK job runs a Python file and a SPARK job a JAR.
    """
    jar = app_path.endswith(".jar")
    if main_class is not None and not jar:
        raise click.BadParameter(
            "A main class applies only to a Spark JAR.", param_hint="--main-class"
        )
    if not app_path.endswith(_SPARK_FILES[job_type]):
        raise click.UsageError(
            "A PYSPARK application is a .py or .ipynb file, and a SPARK one a .jar file."
        )
    if job_type == "PYSPARK":
        return
    if main_class is not None:
        if not main_class.strip():
            raise click.BadParameter(
                "Specify a JVM entry class for a Spark JAR.", param_hint="--main-class"
            )
        config["mainClass"] = main_class.strip()
    if (config.get("mainClass") or "").strip() in {"", _PYTHON_RUNNER}:
        # The backend treats a JAR with the PythonRunner class as a Python script.
        raise click.UsageError(
            "Set --main-class to the JVM entry class of the Spark JAR."
        )


def _job_config(
    api: Any,
    job_type: str,
    app_path: str,
    environment: str | None,
    main_class: str | None,
    app_args: str | None,
) -> dict:
    """The type's default configuration, with the job's application, environment, entry class and arguments."""
    try:
        config = api.get_configuration(job_type.upper())
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not load default config: {exc}") from exc
    config["appPath"] = app_path
    if environment:
        config["environmentName"] = environment
    if app_args:
        config["defaultArgs"] = app_args
    if job_type.upper() in {"SPARK", "PYSPARK"}:
        _set_spark_entry(config, job_type.upper(), app_path, main_class)
    elif main_class is not None:
        raise click.BadParameter(
            "A main class applies only to a Spark JAR.", param_hint="--main-class"
        )
    return config


def _job_as_deployed(api: Any, name: str, config: dict) -> dict:
    """The configuration of the job `name` when one of `config`'s type exists, else an empty dict."""
    try:
        existing = api.get_job(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read job {name}: {exc}") from exc
    before = getattr(existing, "config", None)
    if isinstance(before, dict) and before.get("type") == config.get("type"):
        return before
    return {}


def _size(
    config: dict,
    before: dict,
    cores: float | None,
    memory: int | None,
    gpus: int | None,
) -> None:
    """Give `config` the resources named, over those the job has in `before`, over the type's defaults.

    A deploy that names none must not shrink a job someone sized: it would run its next execution on one core.
    """
    named = {
        key: value
        for key, value in (("cores", cores), ("memory", memory), ("gpus", gpus))
        if value is not None
    }
    if "resourceConfig" not in config:
        if named:
            raise click.UsageError(
                "--cores, --memory and --gpus size a Python or Docker job; "
                "a Spark job is sized by its spark.* settings."
            )
        return
    config["resourceConfig"] = {
        **config["resourceConfig"],
        **(before.get("resourceConfig") or {}),
        **named,
    }


def _resource_options(command: Any) -> Any:
    """`--cores`, `--memory` and `--gpus` of a command that creates or updates a job."""
    for option in reversed(
        (
            click.option(
                "--cores",
                type=click.FloatRange(min=0, min_open=True),
                default=None,
                help="CPU cores of a Python or Docker job. When omitted, an existing job keeps its own.",
            ),
            click.option(
                "--memory",
                type=click.IntRange(min=1),
                default=None,
                help="Memory in MB of a Python or Docker job. When omitted, an existing job keeps its own.",
            ),
            click.option(
                "--gpus",
                type=click.IntRange(min=0),
                default=None,
                help="GPUs of a Python or Docker job. When omitted, an existing job keeps its own.",
            ),
        )
    ):
        command = option(command)
    return command


@job_group.command("create")
@click.argument("name")
@click.option(
    "--type",
    "job_type",
    type=click.Choice(["PYTHON", "PYSPARK", "SPARK", "DOCKER"], case_sensitive=False),
    required=True,
    help="Job type.",
)
@click.option(
    "--app-path", "app_path", required=True, help="HDFS/HopsFS path to the main file."
)
@click.option(
    "--env",
    "environment",
    help="Python environment name (sets environmentName; otherwise the type default).",
)
@click.option(
    "--main-class", help="JVM entry class for a Spark JAR (e.g. com.example.Main)."
)
@click.option("--args", "app_args", help="Arguments passed to the program.")
@click.option("--description", help="Free-form description of the job.")
@_resource_options
@click.pass_context
def job_create(
    ctx: click.Context,
    name: str,
    job_type: str,
    app_path: str,
    environment: str | None,
    main_class: str | None,
    app_args: str | None,
    description: str | None,
    cores: float | None,
    memory: int | None,
    gpus: int | None,
) -> None:
    """Create a new job from a ``type`` + ``--app-path``.

    A job of that name and type that already exists is updated, and keeps its resources and description unless they are given.
    It also keeps its LLM gateway model, which ``job deploy --llm`` sets.

    Args:
        ctx: Click context.
        name: Job name.
        job_type: One of ``PYTHON``/``PYSPARK``/``SPARK``/``DOCKER``.
        app_path: HopsFS path to the script or JAR.
        environment: Python environment the job runs in; the type's default when omitted.
        main_class: JVM entry class for a Spark JAR.
        app_args: Optional argument string passed to the job.
        description: Optional free-form description.
        cores: CPU cores of a Python or Docker job.
        memory: Memory in MB of a Python or Docker job.
        gpus: GPUs of a Python or Docker job.
    """
    project = session.get_project(ctx)
    api = project.get_job_api()
    config = _job_config(api, job_type, app_path, environment, main_class, app_args)
    before = _job_as_deployed(api, name, config)
    _size(config, before, cores, memory, gpus)
    if description or before.get("description"):
        config["description"] = description or before["description"]
    if before.get("llm"):
        config["llm"] = before["llm"]
    try:
        job = api.create_job(name=name, config=config)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not create job: {exc}") from exc
    output.success("✓ Created job %s", getattr(job, "name", name))


@job_group.command("deploy")
@click.argument("name")
@click.argument("script")
@click.option(
    "--type",
    "job_type",
    type=click.Choice(["PYTHON", "PYSPARK", "SPARK", "DOCKER"], case_sensitive=False),
    default="PYTHON",
    show_default=True,
    help="Job type.",
)
@click.option(
    "--env",
    "environment",
    help="Python environment name (sets environmentName; otherwise the type default).",
)
@click.option(
    "--main-class", help="JVM entry class for a Spark JAR (e.g. com.example.Main)."
)
@click.option("--args", "app_args", help="Arguments passed to the program.")
@click.option(
    "--cron",
    help="Schedule (Quartz cron or @hourly/@daily/@weekly/@monthly shorthand).",
)
@click.option("--run", "do_run", is_flag=True, help="Run once after deploying.")
@click.option(
    "--wait", is_flag=True, help="With --run, block until the execution finishes."
)
@click.option(
    "--upload-dir",
    default=None,
    help="HopsFS dir to upload a local script to (default: Resources/jobs/<name>).",
)
@click.option(
    "--overwrite/--no-overwrite",
    default=True,
    show_default=True,
    help="Overwrite the uploaded script if it exists: a redeploy runs the new script.",
)
@click.option("--description", help="Free-form description of the job.")
@click.option(
    "--llm",
    metavar="default|SOURCE:ID",
    callback=lambda _ctx, _param, value: _llm_pick(value),
    help="The model of the project's LLM gateway the job's code gets in "
    "HOPSWORKS_LLM_MODEL: 'default' for the project default model, or SOURCE:ID "
    "of a model ModelServing.get_llm_models() lists (PROJECT:<deployment>, "
    "SHARED:<project>/<deployment>, EXTERNAL:<provider>/<model>). When omitted, a "
    "new job follows the project default and an existing one keeps its model.",
)
@_resource_options
@click.pass_context
def job_deploy(
    ctx: click.Context,
    name: str,
    script: str,
    job_type: str,
    environment: str | None,
    main_class: str | None,
    app_args: str | None,
    cron: str | None,
    do_run: bool,
    wait: bool,
    upload_dir: str | None,
    overwrite: bool,
    description: str | None,
    llm: dict[str, str] | None,
    cores: float | None,
    memory: int | None,
    gpus: int | None,
) -> None:
    """Deploy a job end to end: upload, set environment, schedule, run.

    One-shot for what ``create``, ``schedule`` and ``run`` do separately, plus the local file upload.
    ``SCRIPT`` is either a local file, which is uploaded to HopsFS, or an existing HopsFS path.
    Deploying a job again, such as with a fixed script, keeps its resources, description and LLM gateway model unless they are given.

    Args:
        ctx: Click context.
        name: Job name (created or updated).
        script: Local file to upload, or an existing HopsFS path.
        job_type: One of PYTHON/PYSPARK/SPARK/DOCKER.
        environment: Python environment name; the type default if omitted.
        main_class: JVM entry class for a Spark JAR.
        app_args: Argument string passed to the job.
        cron: Schedule; Quartz or a shorthand. No schedule if omitted.
        do_run: Run once after deploying.
        wait: With ``do_run``, block until the execution terminates.
        upload_dir: HopsFS directory for a local script upload.
        overwrite: Overwrite an existing uploaded script.
        description: Free-form description of the job.
        llm: The model of the project's LLM gateway the job's code gets, or None to keep an existing job's and have a new one follow the project default.
        cores: CPU cores of a Python or Docker job.
        memory: Memory in MB of a Python or Docker job.
        gpus: GPUs of a Python or Docker job.
    """
    project = session.get_project(ctx)
    api = project.get_job_api()

    config = _job_config(api, job_type, script, environment, main_class, app_args)
    before = _job_as_deployed(api, name, config)
    _size(config, before, cores, memory, gpus)
    if description or before.get("description"):
        config["description"] = description or before["description"]
    # The project default is what a job follows without a pick, so only another model is sent.
    if llm is None and before.get("llm"):
        config["llm"] = before["llm"]
    elif llm is not None and llm["source"] != "DEFAULT":
        config["llm"] = llm

    if os.path.isfile(script):
        dataset = project.get_dataset_api()
        dest_dir = upload_dir or f"Resources/jobs/{name}"
        with contextlib.suppress(Exception):  # directory may already exist
            dataset.mkdir(dest_dir)
        try:
            uploaded = dataset.upload(
                local_path=script, upload_path=dest_dir, overwrite=overwrite
            )
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Could not upload script: {exc}") from exc
        config["appPath"] = uploaded or f"{dest_dir}/{os.path.basename(script)}"
        output.success(
            "✓ Uploaded %s -> %s", os.path.basename(script), config["appPath"]
        )

    try:
        job = api.create_job(name=name, config=config)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not deploy job: {exc}") from exc
    output.success("✓ Deployed job %s (env=%s)", name, environment or "default")

    if cron:
        cron_expr = _expand_cron_alias(cron)
        try:
            job.schedule(cron_expression=cron_expr)
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Schedule failed: {exc}") from exc
        output.success("✓ Scheduled %s (%s)", name, cron_expr)

    if do_run:
        execution = _submit(job, "Run", args=app_args, await_termination=wait)
        output.success(
            "✓ Started %s (execution #%s, state=%s)",
            name,
            getattr(execution, "id", "?"),
            getattr(execution, "state", "?"),
        )
        if output.JSON_MODE:
            output.print_json(_execution_to_dict(execution))
    elif output.JSON_MODE:
        output.print_json({"id": job.id, "name": job.name})


# With or without fractions of a second, as `date -u +%FT%T.%3NZ` prints them.
_DT_FORMATS = [
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y-%m-%d",
]


class _UtcDateTime(click.DateTime):
    """A timestamp without an offset is UTC, so it compares with one that has one."""

    def convert(self, value, param, ctx):
        parsed = super().convert(value, param, ctx)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


_UTC_DATETIME = _UtcDateTime(formats=_DT_FORMATS)


@job_group.command("run")
@click.argument("name")
@click.option("--args", "app_args", help="Argument string passed to this execution.")
@click.option("--wait", is_flag=True, help="Block until the execution terminates.")
@click.option(
    "--start-time",
    type=_UTC_DATETIME,
    default=None,
    help="ISO timestamp for HOPS_START_TIME (data interval start).",
)
@click.option(
    "--end-time",
    type=_UTC_DATETIME,
    default=None,
    help="ISO timestamp for HOPS_END_TIME (data interval end). Requires --start-time.",
)
@click.option(
    "--resources",
    default=None,
    help=(
        "Resources for this execution alone, as JSON with the compute fields to change, e.g. "
        '\'{"resourceConfig": {"memory": 16384, "gpus": 1}}\' or '
        "'{\"spark.executor.memory\": 16384}'. Other fields keep the job's value."
    ),
)
@click.pass_context
def job_run(
    ctx: click.Context,
    name: str,
    app_args: str | None,
    wait: bool,
    start_time: datetime | None,
    end_time: datetime | None,
    resources: str | None,
) -> None:
    """Start a new one-off execution of ``name``.

    ``--start-time`` / ``--end-time`` are passed straight through to the
    SDK and surface inside the job as ``HOPS_START_TIME`` /
    ``HOPS_END_TIME``. Useful when you want to nudge a single run to
    consume a specific data window without creating a schedule.

    Args:
        ctx: Click context.
        name: Job name.
        app_args: Argument string passed to this execution.
        wait: Block until the execution terminates.
        start_time: ISO timestamp for ``HOPS_START_TIME``.
        end_time: ISO timestamp for ``HOPS_END_TIME``.
        resources: JSON with the compute fields to change for this execution alone.
    """
    if end_time is not None and start_time is None:
        raise click.UsageError("--end-time requires --start-time.")
    run_resources = None
    if resources:
        try:
            run_resources = json.loads(resources)
        except ValueError as exc:
            raise click.UsageError(f"--resources is not valid JSON: {exc}") from exc
        if not isinstance(run_resources, dict):
            raise click.UsageError("--resources must be a JSON object.")
    execution = _submit(
        _get_job(ctx, name),
        "Run",
        args=app_args,
        await_termination=wait,
        start_time=start_time,
        end_time=end_time,
        resources=run_resources,
    )

    output.success(
        "✓ Started job %s (execution #%s, state=%s)",
        name,
        getattr(execution, "id", "?"),
        getattr(execution, "state", "?"),
    )
    if output.JSON_MODE:
        output.print_json(_execution_to_dict(execution))


@job_group.command("backfill")
@click.argument("name")
@click.option(
    "--start-time",
    type=_UTC_DATETIME,
    required=True,
    help="ISO timestamp for the start of the backfill window (HOPS_START_TIME).",
)
@click.option(
    "--end-time",
    type=_UTC_DATETIME,
    required=True,
    help="ISO timestamp for the end of the backfill window (HOPS_END_TIME).",
)
@click.option("--args", "app_args", help="Argument string passed to this execution.")
@click.option(
    "--wait/--no-wait",
    "wait",
    default=True,
    show_default=True,
    help="Block until the execution terminates (default: yes).",
)
@click.pass_context
def job_backfill(
    ctx: click.Context,
    name: str,
    start_time: datetime,
    end_time: datetime,
    app_args: str | None,
    wait: bool,
) -> None:
    """Run ``name`` once over an explicit [start_time, end_time] window.

    Same SDK call as ``run`` (which sets ``HOPS_START_TIME`` /
    ``HOPS_END_TIME`` env vars on the execution); the difference is that
    both timestamps are required, signalling intent to backfill a fixed
    historical interval rather than a normal one-off run.

    Args:
        ctx: Click context.
        name: Job name.
        start_time: ISO timestamp for the start of the backfill window.
        end_time: ISO timestamp for the end of the backfill window.
        app_args: Argument string passed to this execution.
        wait: Block until the execution terminates.
    """
    if end_time <= start_time:
        raise click.UsageError("--end-time must be strictly after --start-time.")
    execution = _submit(
        _get_job(ctx, name),
        "Backfill",
        args=app_args,
        await_termination=wait,
        start_time=start_time,
        end_time=end_time,
    )

    output.success(
        "✓ Backfill of %s started (execution #%s, window %s → %s)",
        name,
        getattr(execution, "id", "?"),
        start_time.isoformat(),
        end_time.isoformat(),
    )
    if output.JSON_MODE:
        output.print_json(_execution_to_dict(execution))


def _submit(job: Any, action: str, **kwargs: Any) -> Any:
    try:
        execution = job.run(**kwargs)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"{action} failed: {exc}") from exc
    if execution is None:
        raise click.ClickException(f"{action} skipped: no new execution was started.")
    return execution


@job_group.command("stop")
@click.argument("name")
@click.pass_context
def job_stop(ctx: click.Context, name: str) -> None:
    """Stop the most recent execution of ``name``.

    Args:
        ctx: Click context.
        name: Job name.
    """
    executions = _executions(_get_job(ctx, name))
    if not executions:
        raise click.ClickException(f"No executions for job '{name}'.")
    latest = executions[0]
    try:
        latest.stop()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Stop failed: {exc}") from exc
    output.success("✓ Stopped execution %s of %s", getattr(latest, "id", "?"), name)


def _log_dir(path: str | None) -> str | None:
    if path is None:
        return None
    path = os.path.expanduser(path)
    os.makedirs(path, exist_ok=True)
    return path


@job_group.command("logs")
@click.argument("name")
@click.argument("execution", type=int, required=False)
@click.option(
    "--execution",
    "execution_id",
    type=int,
    help="Specific execution ID, also given as the second argument; defaults to the most recent.",
)
@click.option(
    "--stdout",
    "to_stdout",
    is_flag=True,
    help="Print the log content to the terminal instead of downloading log "
    "directories into the working directory.",
)
@click.option(
    "--dir",
    "log_dir",
    type=click.Path(file_okay=False),
    help="Directory to download into, created if missing; the working directory "
    "by default. Keep logs out of a git work tree, such as an ML system's "
    "directory: in the factory, ${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>.",
)
@click.option(
    "--tail",
    type=click.IntRange(min=0),
    help="With --stdout, print only the last N lines of each stream. A running "
    "execution is read from its pod, which gives 1000 lines at most.",
)
@click.pass_context
def job_logs(
    ctx: click.Context,
    name: str,
    execution: int | None,
    execution_id: int | None,
    to_stdout: bool,
    log_dir: str | None,
    tail: int | None,
) -> None:
    """Read stdout/stderr logs for a job execution.

    By default this downloads ``stdout.log`` / ``stderr.log`` into a
    ``logs-job-<name>-exec-<id>_*`` directory in the working directory, or in
    ``--dir``, and prints the paths. Pass ``--stdout`` to print the content to the terminal
    instead, leaving no files behind. The files are written when the execution
    stops; for one that is still running, ``--stdout`` prints the log of its
    pod, stdout and stderr interleaved, and fails when the pod cannot be read.

    Args:
        ctx: Click context.
        name: Job name.
        execution: Specific execution, as `hops job history` lists it; latest if omitted.
        execution_id: The same, as an option.
        to_stdout: Print content to the terminal instead of downloading files.
        log_dir: Directory to download into instead of the working directory.
        tail: With ``--stdout``, keep only the last N lines of each stream.
    """
    if None not in (execution, execution_id) and execution != execution_id:
        raise click.UsageError(
            "Give the execution once, as an argument or --execution."
        )
    execution_id = execution_id if execution is None else execution
    job = _get_job(ctx, name)
    executions = _executions(job)
    if not executions:
        raise click.ClickException(f"No executions for job '{name}'.")
    target = executions[0]
    if execution_id is not None:
        matches = [e for e in executions if getattr(e, "id", None) == execution_id]
        if not matches:
            raise click.ClickException(f"Execution #{execution_id} not found.")
        target = matches[0]

    if to_stdout:
        try:
            out, err = _logs_to_print(
                target, tail, lambda: _execution_again(job, target)
            )
        except click.ClickException:
            raise
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Could not read logs: {exc}") from exc
        if output.JSON_MODE:
            output.print_json({"stdout": out, "stderr": err})
            return
        output.info("=== stdout ===")
        click.echo(out or "(empty)")
        output.info("=== stderr ===")
        click.echo(err or "(empty)")
        return

    try:
        stdout_path, stderr_path = target.download_logs(path=_log_dir(log_dir))
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not download logs: {exc}") from exc

    if output.JSON_MODE:
        output.print_json({"stdout": stdout_path, "stderr": stderr_path})
        return
    output.info("stdout: %s", stdout_path or "<none>")
    output.info("stderr: %s", stderr_path or "<none>")
    if log_dir is None:
        output.info(
            "(downloaded to the working directory; use --stdout to print instead)"
        )


@job_group.command("history")
@click.argument("name")
@click.pass_context
def job_history(ctx: click.Context, name: str) -> None:
    """List past executions of a job (newest first), with how long each ran.

    Args:
        ctx: Click context.
        name: Job name.
    """
    executions = _executions(_get_job(ctx, name))
    rows = [
        [
            getattr(e, "id", "?"),
            getattr(e, "state", "?"),
            getattr(e, "final_status", "-"),
            getattr(e, "submission_time", "-"),
            _duration_s(e),
        ]
        for e in executions
    ]
    output.print_table(["ID", "STATE", "FINAL", "SUBMITTED", "DURATION_S"], rows)


# Names agents guess for the history, as `hops trino sql` is for `hops trino query`.
job_group.add_command(job_history, name="executions")
job_group.add_command(job_history, name="status")


def _duration_s(execution: Any) -> int | str:
    """Seconds the execution ran, from the millisecond duration the backend reports."""
    duration = getattr(execution, "duration", None)
    return round(duration / 1000) if isinstance(duration, (int, float)) else "-"


# Quartz cron (sec min hour day-of-month month day-of-week) for the common
# crontab shorthands. day-of-month and day-of-week are mutually exclusive in
# Quartz, hence the `?` placeholder in one of the two.
_CRON_ALIASES = {
    "@hourly": "0 0 * * * ?",
    "@daily": "0 0 0 * * ?",
    "@midnight": "0 0 0 * * ?",
    "@weekly": "0 0 0 ? * SUN",
    "@monthly": "0 0 0 1 * ?",
    "@yearly": "0 0 0 1 1 ?",
    "@annually": "0 0 0 1 1 ?",
}


def _expand_cron_alias(cron: str) -> str:
    """Translate ``@daily``-style shorthands to a Quartz cron expression."""
    return _CRON_ALIASES.get(cron.strip().lower(), cron)


@job_group.command("schedule")
@click.argument("name")
@click.argument("cron")
@click.option(
    "--start-time",
    type=_UTC_DATETIME,
    help="ISO timestamp in UTC. The first run is the first time the cron fires after it, "
    "not at it: an hourly job started from 09:00:00 first runs at 10:00, for 09:00 to 10:00.",
)
@click.option(
    "--end-time",
    type=_UTC_DATETIME,
    help="ISO timestamp for the last trigger.",
)
@click.option(
    "--start-offset-seconds",
    "start_offset_seconds",
    type=int,
    default=None,
    help=(
        "Per-fire offset for HOPS_START_TIME (data window start). Current servers "
        "refuse negative values ('must be non-negative'); prefer omitting it and "
        "deriving a look-back in the program from HOPS_END_TIME. Default "
        "(omitted) = previous cron fire (last execution time)."
    ),
)
@click.option(
    "--end-offset-seconds",
    "end_offset_seconds",
    type=int,
    default=None,
    help=(
        "Per-fire offset for HOPS_END_TIME (data window end). Current servers no "
        "longer honour it; HOPS_END_TIME is the cron fire time."
    ),
)
@click.option(
    "--catchup/--no-catchup",
    "catchup",
    default=False,
    show_default=True,
    help="Replay missed fires on recovery (one execution per missed interval).",
)
@click.option(
    "--max-active-runs",
    "max_active_runs",
    type=int,
    default=1,
    show_default=True,
    help="Upper bound on concurrent executions of this job.",
)
@click.option(
    "--max-catchup-runs",
    "max_catchup_runs",
    type=int,
    default=None,
    help="Upper bound on missed intervals to replay during catchup (most-recent wins).",
)
@click.pass_context
def job_schedule(
    ctx: click.Context,
    name: str,
    cron: str,
    start_time: datetime | None,
    end_time: datetime | None,
    start_offset_seconds: int | None,
    end_offset_seconds: int | None,
    catchup: bool,
    max_active_runs: int,
    max_catchup_runs: int | None,
) -> None:
    """Attach (or update) a Quartz cron schedule to ``name``.

    The cron interval is the firing cadence. The data window the job
    consumes per fire is the previous fire to this one; current servers
    refuse a negative ``--start-offset-seconds`` and ignore
    ``--end-offset-seconds``, so a program that needs another window derives
    it from ``HOPS_END_TIME``. ``--catchup``
    replays missed intervals after an outage; ``--max-catchup-runs``
    caps how many missed intervals are replayed.

    Args:
        ctx: Click context.
        name: Job name.
        cron: Quartz cron expression, or a shorthand (@hourly, @daily,
            @midnight, @weekly, @monthly, @yearly).
        start_time: The first run is the first time the cron fires after it, not at it.
        end_time: ISO timestamp for the last trigger.
        start_offset_seconds: Per-fire offset for ``HOPS_START_TIME``.
        end_offset_seconds: Per-fire offset for ``HOPS_END_TIME``.
        catchup: Replay missed fires on recovery.
        max_active_runs: Upper bound on concurrent executions.
        max_catchup_runs: Upper bound on missed intervals to replay during catchup.
    """
    job = _get_job(ctx, name)
    cron = _expand_cron_alias(cron)
    try:
        schedule = job.schedule(
            cron_expression=cron,
            start_time=start_time,
            end_time=end_time,
            catchup=catchup,
            max_active_runs=max_active_runs,
            start_time_offset_seconds=start_offset_seconds,
            end_time_offset_seconds=end_offset_seconds,
            max_catchup_runs=max_catchup_runs,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Schedule failed: {exc}") from exc
    output.success("✓ Scheduled %s (%s)", name, cron)
    if schedule is not None and schedule.next_execution_date_time:
        output.info("Next run: %s", _next_run(schedule))
    if output.JSON_MODE:
        output.print_json(_schedule_to_dict(schedule))


def _utc(when: datetime | None) -> str:
    return f"{when:%Y-%m-%d %H:%M:%S} UTC" if when else "-"


@job_group.command("schedule-info")
@click.argument("name")
@click.pass_context
def job_schedule_info(ctx: click.Context, name: str) -> None:
    """Print the currently attached schedule, if any.

    Args:
        ctx: Click context.
        name: Job name.
    """
    job = _get_job(ctx, name)
    schedule = getattr(job, "job_schedule", None)
    if output.JSON_MODE:
        output.print_json(_schedule_to_dict(schedule) if schedule else None)
        return
    if schedule is None:
        output.info("No schedule attached to %s.", name)
        return
    rows = [
        ["Cron", getattr(schedule, "cron_expression", "-")],
        ["Next run", _utc(schedule.next_execution_date_time)],
        ["Start", getattr(schedule, "start_date_time", "-")],
        ["End", getattr(schedule, "end_date_time", "-")],
        ["Enabled", getattr(schedule, "enabled", "-")],
    ]
    output.print_table(["FIELD", "VALUE"], rows)


def _set_schedule_enabled(ctx: click.Context, name: str, enabled: bool) -> None:
    job = _get_job(ctx, name)
    if getattr(job, "job_schedule", None) is None:
        raise click.ClickException(f"No schedule attached to {name}.")
    verb = "resume" if enabled else "pause"
    try:
        schedule = job.resume_schedule() if enabled else job.pause_schedule()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(
            f"Could not {verb} the schedule of job '{name}': {exc}"
        ) from exc
    output.success(
        "✓ %s schedule of %s (%s, enabled: %s)",
        "Resumed" if enabled else "Paused",
        name,
        schedule.cron_expression,
        schedule.enabled,
    )
    if output.JSON_MODE:
        output.print_json(_schedule_to_dict(schedule))


@job_group.command("schedule-pause")
@click.argument("name")
@click.pass_context
def job_schedule_pause(ctx: click.Context, name: str) -> None:
    """Stop a schedule firing; its cron and settings are kept.

    Args:
        ctx: Click context.
        name: Job name.
    """
    _set_schedule_enabled(ctx, name, False)


@job_group.command("schedule-resume")
@click.argument("name")
@click.pass_context
def job_schedule_resume(ctx: click.Context, name: str) -> None:
    """Let a paused schedule fire again, cron and settings unchanged.

    Args:
        ctx: Click context.
        name: Job name.
    """
    _set_schedule_enabled(ctx, name, True)


@job_group.command("unschedule")
@click.argument("name")
@click.pass_context
def job_unschedule(ctx: click.Context, name: str) -> None:
    """Remove the schedule from a job.

    Args:
        ctx: Click context.
        name: Job name.
    """
    job = _get_job(ctx, name)
    try:
        job.unschedule()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Unschedule failed: {exc}") from exc
    output.success("✓ Removed schedule from %s", name)


@job_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation.")
@click.pass_context
def job_delete(ctx: click.Context, name: str, yes: bool) -> None:
    """Delete a job definition (does not affect past execution logs).

    Args:
        ctx: Click context.
        name: Job name.
        yes: Skip confirmation when True.
    """
    job = _get_job(ctx, name)
    if not yes and not output.JSON_MODE:
        click.confirm(f"Delete job '{name}'?", abort=True)
    try:
        job.delete()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Delete failed: {exc}") from exc
    output.success("✓ Deleted job %s", name)


@job_group.command("tags")
@click.argument("name")
@click.pass_context
def job_tags(ctx: click.Context, name: str) -> None:
    """Show all tags attached to a job.

    Args:
        ctx: Click context.
        name: Job name.
    """
    job = _get_job(ctx, name)
    try:
        tags = job.get_tags_metadata()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read tags: {exc}") from exc
    output.render_tags(tags)


@job_group.command("add-tag")
@click.argument("name")
@click.argument("tag")
@click.option("--value", required=True, help="Tag value, JSON or a plain string.")
@click.pass_context
def job_add_tag(ctx: click.Context, name: str, tag: str, value: str) -> None:
    """Attach a tag (name/value pair) to a job.

    Args:
        ctx: Click context.
        name: Job name.
        tag: Tag name (a registered tag schema).
        value: Tag value, JSON or a plain string.
    """
    job = _get_job(ctx, name)
    try:
        job.add_tag(name=tag, value=output.parse_tag_value(value))
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not add tag: {exc}") from exc
    output.success("✓ Added tag '%s' to %s", tag, name)


@job_group.command("remove-tag")
@click.argument("name")
@click.argument("tag")
@click.pass_context
def job_remove_tag(ctx: click.Context, name: str, tag: str) -> None:
    """Remove a tag from a job.

    Args:
        ctx: Click context.
        name: Job name.
        tag: Tag name.
    """
    job = _get_job(ctx, name)
    try:
        job.delete_tag(tag)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not remove tag: {exc}") from exc
    output.success("✓ Removed tag '%s' from %s", tag, name)


@job_group.command("describe")
@click.argument("name")
@click.argument("text", required=False)
@click.option("--description", help="New description of the job.")
@click.pass_context
def job_describe(
    ctx: click.Context, name: str, text: str | None, description: str | None
) -> None:
    """Set the description of the job NAME to TEXT, or to --description.

    Args:
        ctx: Click context.
        name: Job name.
        text: New description.
        description: New description, as an option.
    """
    if (text is None) == (description is None):
        raise click.UsageError(
            "Give the description once: hops job describe NAME 'TEXT', or --description 'TEXT'."
        )
    description = text if description is None else description
    job = _get_job(ctx, name)
    try:
        job.description = description
        job.save()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not update description: {exc}") from exc
    output.success("✓ Updated description of %s", name)


# The states an execution ends in (JobState.isFinalState()); its log files are written then.
_FINAL_EXECUTION_STATES = frozenset(
    {
        "FINISHED",
        "FAILED",
        "KILLED",
        "FRAMEWORK_FAILURE",
        "APP_MASTER_START_FAILED",
        "INITIALIZATION_FAILED",
        "COMPLETED",
        "SUBMISSION_FAILED",
        "SUCCEEDED",
    }
)


def _logs_to_print(
    execution: Any, tail: int | None, refresh: Callable[[], Any]
) -> tuple[str, str]:
    """The stdout and stderr of an execution: its log files once it has ended, its pod's log until then.

    A running execution's output is only in its pod: stdout and stderr
    interleaved, the last 1000 lines at most, given as stdout. An execution
    whose pod has not started has no output yet.

    A pod that cannot be read is judged on the execution as `refresh` reads it
    again: one that has ended meanwhile is read from its files, whose paths
    only the fresh read carries; one still running is an error with the
    backend's reason, never an empty log or the files of an earlier container.
    """
    if _has_ended(execution):
        return _archived_logs(execution, tail)

    # Zero lines are still asked of the pod, so a read that fails is reported; the backend takes 1 at least.
    pod_log = execution.get_pod_logs(lines=max(tail, 1) if tail is not None else None)
    if getattr(pod_log, "available", False):
        log = getattr(pod_log, "log", None) or ""
        return _last_lines(log.splitlines(keepends=True), tail), ""
    status = getattr(pod_log, "status", None)
    if status == "WAITING_FOR_POD":
        return "", ""

    current = refresh()
    if _has_ended(current):
        return _archived_logs(current, tail)
    reason = getattr(pod_log, "message", None) or status
    raise click.ClickException(
        f"Could not read the logs of running execution "
        f"#{getattr(execution, 'id', '?')} from its pod: {reason}"
    )


def _execution_again(job: Any, execution: Any) -> Any:
    """`execution` as Hopsworks has it now: its state, and the log paths set when it ends."""
    for current in _executions(job):
        if getattr(current, "id", None) == getattr(execution, "id", None):
            return current
    raise click.ClickException(
        f"Execution #{getattr(execution, 'id', '?')} does not exist anymore."
    )


def _has_ended(execution: Any) -> bool:
    state = str(getattr(execution, "state", None) or "").upper()
    return state in _FINAL_EXECUTION_STATES


def _archived_logs(execution: Any, tail: int | None) -> tuple[str, str]:
    """The content of an execution's log files; a file that is missing is empty."""
    tmp = tempfile.mkdtemp(prefix="hops-joblogs-")
    try:
        stdout_path, stderr_path = execution.download_logs(path=tmp)
        return _read_log(stdout_path, tail), _read_log(stderr_path, tail)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _read_log(path: str | None, tail: int | None) -> str:
    """Read a downloaded log file, optionally keeping only the last ``tail`` lines."""
    if not path or not os.path.isfile(path):
        return ""
    with open(path, encoding="utf-8", errors="replace") as fd:
        lines = fd.readlines()
    return _last_lines(lines, tail)


def _last_lines(lines: list[str], tail: int | None) -> str:
    """The last `tail` lines joined, all of them without a `tail`, and none for zero."""
    if tail is not None and tail >= 0:
        lines = lines[-tail:] if tail else []
    return "".join(lines)


def _get_job(ctx: click.Context, name: str) -> Any:
    project = session.get_project(ctx)
    try:
        job = project.get_job_api().get_job(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Job '{name}' not found: {exc}") from exc
    if job is None:
        raise click.ClickException(f"Job '{name}' not found.")
    return job


def _executions(job: Any) -> list[Any]:
    try:
        execs = list(job.get_executions() or [])
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list executions: {exc}") from exc
    return _newest_first(execs)


def _newest_first(execs: list[Any]) -> list[Any]:
    """Executions by submission time, latest first; by id where they carry no comparable time.

    Not by id alone: ids are not monotonic across database nodes, so a newer
    execution can have the lower one.
    """
    times = [getattr(e, "submission_time", None) for e in execs]
    kinds = {type(t) for t in times}
    if len(kinds) == 1 and kinds <= {datetime, str, int, float}:
        return sorted(
            execs,
            key=lambda e: (e.submission_time, getattr(e, "id", 0)),
            reverse=True,
        )
    return sorted(execs, key=lambda e: getattr(e, "id", 0), reverse=True)


def _execution_to_dict(execution: Any) -> dict[str, Any]:
    return {
        "id": getattr(execution, "id", None),
        "state": getattr(execution, "state", None),
        "final_status": getattr(execution, "final_status", None),
        "submission_time": getattr(execution, "submission_time", None),
        "duration_s": _duration_s(execution),
        "resources": getattr(execution, "resources", None),
    }


def _schedule_to_dict(schedule: Any) -> dict[str, Any]:
    to_dict = getattr(schedule, "to_dict", None)
    if callable(to_dict):
        return to_dict()
    return {
        "cron_expression": getattr(schedule, "cron_expression", None),
        "start_date_time": getattr(schedule, "start_date_time", None),
        "end_date_time": getattr(schedule, "end_date_time", None),
    }
