"""Deleting a named list of assets, for ``hops prune``.

The caller names every asset; nothing is matched by pattern. An asset the
caller did not create is kept, and an asset that is not named but depends on a
named one blocks the whole run before anything is deleted. The deletes run
downstream first, each through the step ``hops factory system delete`` uses
(`teardown.Deleter.delete_one`), and each is polled until Hopsworks no longer
lists the asset.
"""

from __future__ import annotations

import contextlib
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from hopsworks.cli import output, teardown


# Downstream first, as teardown.ORDER has them.
ORDER = [
    "app",
    "deployment",
    "job",
    "model",
    "feature view",
    "feature group",
    "environment",
]
VERSIONED = {"model", "feature view", "feature group"}
# How long Hopsworks may keep listing an asset after its delete returned.
GONE_SECONDS = {"app": 60, "deployment": 60, "job": 60}
GONE_SECONDS_DEFAULT = 20
POLL_SECONDS = 2


@dataclass(frozen=True)
class Named:
    """One asset as the caller named it."""

    kind: str
    name: str
    version: int | None = None

    def __str__(self) -> str:
        return f"{self.kind} {self.name}" + (
            f" v{self.version}" if self.version is not None else ""
        )


@dataclass
class Plan:
    """What a run would do, read from Hopsworks before any delete."""

    delete: list[tuple[Named, Any, str]] = field(default_factory=list)
    kept: list[str] = field(default_factory=list)
    blocks: list[str] = field(default_factory=list)
    not_found: list[Named] = field(default_factory=list)
    unchecked: list[str] = field(default_factory=list)
    # The feature monitoring configuration behind a monitoring job to delete: Hopsworks refuses to delete such a job,
    # and deleting its configuration removes it.
    configs: dict[Named, Any] = field(default_factory=dict)


def parse(kind: str, value: str) -> Named:
    """A flag's value as a named asset; a versioned kind takes NAME:VERSION only.

    Args:
        kind: The kind the flag names.
        value: The flag's value.

    Returns:
        The named asset.

    Raises:
        ValueError: when a versioned kind has no version, or the version is not a number.
    """
    if kind not in VERSIONED:
        return Named(kind, value)
    name, sep, version = value.rpartition(":")
    if not sep or not name or not version.isdigit():
        raise ValueError(
            f"{kind} {value}: name its version as NAME:VERSION; every version to delete is named"
        )
    return Named(kind, name, int(version))


# The one field Hopsworks names a creator by, per kind, compared with the same field of the caller: a full name only
# where Hopsworks gives nothing else.
_FIELD = {
    "app": "username",
    "job": "username",
    "environment": "username",
    "feature group": "email",
    "feature view": "email",
    "model": "full name",
    "deployment": "full name",
}


def _field(who: Any, name: str) -> str | None:
    """One field of a user as Hopsworks or the SDK gives it, or None."""
    if who is None:
        return None
    get = who.get if isinstance(who, dict) else lambda key: getattr(who, key, None)
    if name == "full name":
        first = get("firstname") or get("first_name") or get("firstName") or ""
        last = get("lastname") or get("last_name") or get("lastName") or ""
        value = f"{first} {last}".strip()
    else:
        value = get(name)
    return str(value).strip() or None if value else None


def _creator(kind: str, obj: Any) -> str | None:
    """Who created `obj`, in the field of its kind (`_FIELD`); None when Hopsworks does not say."""
    field = _FIELD[kind]
    if kind == "app":
        # An app carries its creator's username without a public property.
        raw = getattr(obj, "_creator", None)
    elif kind == "model":
        # A model's creator is a link only; its full name is in `user`.
        raw = getattr(obj, "user", None)
    else:
        raw = getattr(obj, "creator", None)
    if kind == "feature view" and raw is None:
        # The SDK's feature view drops the creator the backend returns.
        from hopsworks_common.core import rest

        raw = (
            rest._send_request(
                "GET",
                rest._project_path(
                    "featurestores",
                    obj.featurestore_id,
                    "featureview",
                    obj.name,
                    "version",
                    obj.version,
                ),
            )
            or {}
        ).get("creator")
    if isinstance(raw, str):
        return raw.strip() or None
    return _field(raw, field)


def _mine(kind: str, obj: Any, caller: Any) -> tuple[bool, str | None]:
    """Whether the caller created `obj`, and the creator as Hopsworks names it."""
    creator = _creator(kind, obj)
    return creator is not None and creator == _field(caller, _FIELD[kind]), creator


class Reader:
    """Reads assets of one project by kind; a missing one is None."""

    def __init__(self, project: Any) -> None:
        self.project = project
        self._fs = None

    @property
    def fs(self) -> Any:
        if self._fs is None:
            self._fs = self.project.get_feature_store()
        return self._fs

    def get(self, named: Named) -> Any:
        try:
            if named.kind == "app":
                return self.project.get_app_api().get_app(named.name)
            if named.kind == "deployment":
                return self.project.get_model_serving().get_deployment(named.name)
            if named.kind == "job":
                return self.project.get_job_api().get_job(named.name)
            if named.kind == "model":
                return self.project.get_model_registry().get_model(
                    named.name, named.version
                )
            if named.kind == "feature view":
                return self.fs.get_feature_view(named.name, named.version)
            if named.kind == "environment":
                return self.project.get_environment_api().get_environment(named.name)
            return self.fs.get_feature_group(named.name, named.version)
        except Exception as exc:
            if teardown._missing(exc):
                return None
            raise


def _linked(links: Any) -> list[Any]:
    """What a provenance read found that still exists, readable by the caller or not."""
    if links is None:
        return []
    return list(getattr(links, "accessible", None) or []) + list(
        getattr(links, "inaccessible", None) or []
    )


def _label(kind: str, obj: Any) -> str:
    # A deployment has a version of its own that is not part of its name.
    version = getattr(obj, "version", None) if kind in VERSIONED else None
    return str(Named(kind, getattr(obj, "name", "?"), version))


def _state(named: Named, obj: Any) -> str:
    """One line of what the listing says beside an asset."""
    notes: list[str] = []
    if named.kind == "deployment":
        with_model = getattr(obj, "model_name", None)
        if with_model:
            notes.append(f"serves {with_model} v{getattr(obj, 'model_version', '?')}")
    if named.kind == "job":
        schedule = getattr(obj, "job_schedule", None)
        if schedule is not None and getattr(schedule, "enabled", False):
            notes.append("schedule on")
    if named.kind == "feature view":
        # A count for the listing only.
        with contextlib.suppress(Exception):
            notes.append(
                f"with {len(obj.get_training_datasets() or [])} training datasets"
            )
    if named.kind == "feature group" and type(obj).__name__ in (
        "ExternalFeatureGroup",
        "SpineGroup",
    ):
        notes.append("metadata only: the data at its source stays")
    notes.append(f"created by {_creator(named.kind, obj) or 'nobody Hopsworks names'}")
    created = getattr(obj, "created", None) or getattr(obj, "creation_time", None)
    if isinstance(created, (int, float)):
        # A model's creation time is epoch milliseconds.
        created = datetime.fromtimestamp(created / 1000, tz=timezone.utc)
    if created:
        notes.append(f"created {output.format_ts(created)}")
    return "; ".join(notes)


def plan(project: Any, caller: Any, asked: list[Named]) -> Plan:
    """Read every named asset and what depends on it; nothing is deleted.

    Args:
        project: The project.
        caller: The caller's profile.
        asked: The assets named.

    Returns:
        The plan: what would be deleted, in order, and why anything is kept, blocks the run or was not found.
    """
    reader = Reader(project)
    out = Plan()
    asked = sorted(
        set(asked), key=lambda n: (ORDER.index(n.kind), n.name, n.version or 0)
    )
    found: dict[Named, Any] = {}
    for named in asked:
        obj = reader.get(named)
        if obj is None:
            out.not_found.append(named)
            continue
        if named.kind == "environment" and getattr(obj, "preinstalled", None):
            out.kept.append(f"kept {named}: it is one of Hopsworks' own environments")
            continue
        mine, creator = _mine(named.kind, obj, caller)
        if creator is None:
            out.kept.append(f"kept {named}: Hopsworks names no creator")
        elif not mine:
            out.kept.append(f"kept {named}: created by {creator}")
        else:
            found[named] = obj

    def block(kind: str, obj: Any, why: str, on: Named) -> None:
        # Only what will be deleted is out of the way: a dependant that was named and kept still blocks.
        key = Named(
            kind,
            getattr(obj, "name", None),
            getattr(obj, "version", None) if kind in VERSIONED else None,
        )
        if key not in found:
            out.blocks.append(
                f"{_label(kind, obj)} {why} {on}, and is not being deleted"
            )

    def unread(what: str, on: Named, exc: Exception) -> None:
        out.blocks.append(f"could not read {what} {on}: {exc}")

    # A view's or group's own logging and monitoring jobs go with it when the caller created them; another member's
    # blocks it, as any dependant does. A job's name does not say whether a feature view or a feature group of that
    # name and version owns it: a logging job is a feature view's only, and a monitoring job is its owner's only
    # when that owner holds the configuration the job runs.
    views = {(n.name, n.version): n for n in found if n.kind == "feature view"}
    monitored = {
        (n.name, n.version, n.kind): n
        for n in found
        if n.kind in ("feature view", "feature group")
    }
    try:
        jobs = project.get_job_api().get_jobs() or []
    except Exception as exc:  # noqa: BLE001 - an unread link blocks
        jobs = []
        if monitored:
            unread("the jobs of", next(iter(monitored.values())), exc)
        else:
            out.unchecked.append(f"could not list the project's jobs: {exc}")
    for job in jobs:
        name = getattr(job, "name", "")
        mine, creator = _mine("job", job, caller)
        owner, config = None, None
        logging = teardown._LOGGING_JOB.match(name)
        monitoring = teardown._MONITORING_JOB.match(name)
        if logging:
            owner = views.get((logging.group(1), int(logging.group(2))))
        elif monitoring:
            entity, version = monitoring.group(1), int(monitoring.group(2))
            for kind in ("feature view", "feature group"):
                candidate = monitored.get((entity, version, kind))
                if candidate is None:
                    continue
                try:
                    held = found[candidate].get_feature_monitoring_configs(
                        name=monitoring.group(3)
                    )
                except Exception as exc:  # noqa: BLE001 - an unread link blocks
                    if not teardown._missing(exc):
                        unread(f"whether job {name} monitors", candidate, exc)
                    continue
                if held is not None and getattr(held, "job_name", None) == name:
                    owner, config = candidate, held
                    break
        if owner:
            if mine:
                if Named("job", name) not in found:
                    found[Named("job", name)] = job
                if config is not None:
                    out.configs[Named("job", name)] = config
            elif Named("job", name) not in found:
                out.blocks.append(
                    f"job {name} belongs to {owner} and was created by "
                    f"{creator or 'nobody Hopsworks names'}: it goes only with its creator's own delete"
                )
            continue
        schedule = getattr(job, "job_schedule", None)
        if (
            Named("job", name) not in found
            and mine
            and schedule is not None
            and getattr(schedule, "enabled", False)
        ):
            out.unchecked.append(name)
    # Hopsworks refuses to delete a monitoring job itself: it goes through its configuration, which only a named owner
    # reaches.
    for named in found:
        if (
            named.kind == "job"
            and named not in out.configs
            and teardown._MONITORING_JOB.match(named.name)
        ):
            out.blocks.append(
                f"job {named.name} is a feature monitoring job: delete its feature view or group, "
                "or its monitoring configuration"
            )

    models = {(n.name, n.version): n for n in found if n.kind == "model"}
    deployments = {
        getattr(o, "id", None): n for n, o in found.items() if n.kind == "deployment"
    }
    if models:
        try:
            for d in project.get_model_serving().get_deployments() or []:
                on = models.get(
                    (getattr(d, "model_name", None), getattr(d, "model_version", None))
                )
                if on:
                    block("deployment", d, "serves", on)
        except Exception as exc:  # noqa: BLE001 - an unread link blocks
            unread("the deployments serving", next(iter(models.values())), exc)
    if deployments:
        try:
            for a in project.get_app_api().get_apps() or []:
                on = deployments.get(getattr(a, "agent_deployment_id", None))
                if on and getattr(a, "agent_deployment_id", None) is not None:
                    block("app", a, "is the chat of", on)
        except Exception as exc:  # noqa: BLE001
            unread("the apps bound to", next(iter(deployments.values())), exc)
    for named, obj in found.items():
        if named.kind == "feature group":
            for kind, read, why in (
                ("feature view", "get_generated_feature_views", "reads"),
                ("feature group", "get_generated_feature_groups", "is derived from"),
            ):
                try:
                    for dependant in _linked(getattr(obj, read)()):
                        block(kind, dependant, why, named)
                except Exception as exc:  # noqa: BLE001
                    unread(f"what {why}", named, exc)
        if named.kind == "feature view":
            try:
                for model in obj.get_models() or []:
                    block("model", model, "was trained on", named)
            except Exception as exc:  # noqa: BLE001
                unread("the models trained on", named, exc)

    environments = {n.name: n for n in found if n.kind == "environment"}
    if environments:
        # What runs in a named environment loses it; a job has no other record of it.
        def runs_in(kind: str, items: list, env_of) -> None:
            for item in items or []:
                on = environments.get(env_of(item))
                if on:
                    block(kind, item, "runs in", on)

        try:
            runs_in(
                "job",
                project.get_job_api().get_jobs(),
                lambda j: (getattr(j, "config", None) or {}).get("environmentName"),
            )
            runs_in(
                "app",
                project.get_app_api().get_apps(),
                lambda a: getattr(a, "environment_name", None),
            )
            deployments_listed = project.get_model_serving().get_deployments()
            runs_in(
                "deployment",
                deployments_listed,
                lambda d: getattr(getattr(d, "predictor", None), "environment", None),
            )
            runs_in(
                "deployment",
                deployments_listed,
                lambda d: getattr(getattr(d, "transformer", None), "environment", None),
            )
            from hopsworks_common.core import rest

            saved = rest._send_request("GET", rest._project_path("jupyter", "settings"))
            jupyter = ((saved or {}).get("environment") or {}).get("name")
            if jupyter in environments:
                out.blocks.append(
                    f"your Jupyter server is set to run in {environments[jupyter]}: "
                    "change it in the Jupyter settings first"
                )
        except Exception as exc:  # noqa: BLE001 - an unread link blocks
            unread("what runs in", next(iter(environments.values())), exc)

    out.delete = [
        (n, found[n], _state(n, found[n]))
        for n in sorted(
            found, key=lambda n: (ORDER.index(n.kind), n.name, n.version or 0)
        )
    ]
    return out


def gone(reader: Reader, named: Named, sleep=time.sleep, clock=time.monotonic) -> bool:
    """Whether Hopsworks stops listing `named` within its bound, asked every `POLL_SECONDS`.

    Args:
        reader: Reads the asset again.
        named: The asset deleted.
        sleep: Waits between reads.
        clock: The monotonic clock the bound is read on.

    Returns:
        True once Hopsworks no longer lists the asset, False at the bound.
    """
    deadline = clock() + GONE_SECONDS.get(named.kind, GONE_SECONDS_DEFAULT)
    while True:
        if reader.get(named) is None:
            return True
        if clock() >= deadline:
            return False
        sleep(POLL_SECONDS)


def run(project: Any, planned: Plan, report) -> list[str]:
    """Delete the planned assets in order, up to the first failure, then read each one again.

    Args:
        project: The project.
        planned: The plan, with no block.
        report: Called with each asset and its outcome.

    Returns:
        A line for each named asset Hopsworks still lists, with why.
    """
    deleter = teardown.Deleter(project)
    reader = Reader(project)
    why: dict[Named, str] = {}
    failed = False
    for named, obj, _ in planned.delete:
        if failed:
            why[named] = "not reached: an earlier delete failed"
            continue
        try:
            if named in planned.configs:
                planned.configs[named].delete()
            else:
                deleter.delete_one(named.kind, obj)
            if gone(reader, named):
                report(named, "deleted: Hopsworks no longer lists it")
                continue
            bound = GONE_SECONDS.get(named.kind, GONE_SECONDS_DEFAULT)
            why[named] = f"deleted, but Hopsworks still lists it after {bound} s"
        except Exception as exc:  # noqa: BLE001 - reported, and the run stops here
            why[named] = f"failed: {exc}"
        report(named, why[named])
        failed = True
    left = []
    for named, _, _ in planned.delete:
        try:
            listed = reader.get(named) is not None
        except Exception as exc:  # noqa: BLE001
            left.append(f"{named}: could not be read again: {exc}")
            continue
        if listed:
            left.append(f"{named}: {why.get(named, 'still listed')}")
    return left
