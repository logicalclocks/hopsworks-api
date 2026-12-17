"""The evaluation side of the client: suites, tasks, the library, runs and the jobs.

Every handle here is a thin object over the same transport. Methods take and
return the models in :mod:`models`; where a model can act on itself (publish a
suite, join a task to a suite, wait for a run) the method lives on the model and
calls back through the client it came from.
"""

from __future__ import annotations

import hashlib
import json
import logging
import mimetypes
import time
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from hopsworks_apigen import public

from ._transport import AgentServingError, Transport
from .models import (
    Check,
    EvalJob,
    EvaluatorResult,
    EvaluatorTemplate,
    RegressionSuite,
    ReviewJob,
    Run,
    RunDiff,
    RunMetric,
    Suite,
    SuiteFailureHistory,
    Task,
    TaskDiff,
    Trial,
    as_json,
    change_of,
    verdict_of,
)


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from .client import AgentServing

EVALS = "/agent-evals"

log = logging.getLogger(__name__)


@public
def epoch_ms(value: Any) -> int | None:
    """A datetime, or epoch milliseconds already, as epoch milliseconds."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return int(value.timestamp() * 1000)
    return int(value)


@public
def check(type: str, name: str | None = None, **config: Any) -> dict[str, Any]:  # noqa: A002
    """One check as a suite stores it: its type, the name results report under, its settings.

    ``check("llm_judge", "quality", provider="anthropic", criteria=[...])``.
    """
    return {"type": type, "name": name or type, "config": json.dumps(config)}


def _spec(checks: Iterable[dict[str, Any]]) -> str:
    """A saved evaluator's spec, from checks written either way.

    A check is spelled differently depending on where it is stored: a suite
    keeps each one's settings in a `config` JSON string, while a saved
    evaluator's spec carries them beside the type. One helper writes checks --
    `check()`, which produces the suite's shape -- so a spec built from it had
    its settings inside a string the server does not read there, and a regex
    saved that way was refused for having no pattern. Flattened here, so the
    same check means the same thing wherever it is written.
    """
    flattened = []
    for entry in checks:
        settings = entry.get("config")
        if isinstance(settings, str):
            try:
                settings = json.loads(settings)
            except ValueError:
                settings = None
        if isinstance(settings, dict):
            entry = {**{k: v for k, v in entry.items() if k != "config"}, **settings}
        flattened.append(entry)
    return json.dumps(flattened)


def _suite_ref(
    suite: Suite | str, version: int | None = None
) -> tuple[str, int | None]:
    if isinstance(suite, Suite):
        return suite.suite_id, suite.version
    return suite, version


def _task_id(task: Task | str) -> str:
    return task.task_id if isinstance(task, Task) else task


def _messages(
    question: str | Sequence[str] | Sequence[dict[str, Any]],
) -> tuple[str, str]:
    """A question, a list of user turns, or full messages, as the JSON a task stores."""
    if isinstance(question, str):
        messages: list[dict[str, Any]] = [{"role": "user", "content": question}]
    else:
        messages = [
            m if isinstance(m, dict) else {"role": "user", "content": str(m)}
            for m in question
        ]
    user_turns = sum(1 for m in messages if m.get("role") == "user")
    return json.dumps(messages), "multi_turn" if user_turns > 1 else "single_turn"


class Suites:
    def __init__(self, client: AgentServing):
        self._client = client
        self._http: Transport = client.http

    @public
    def list(self, *, latest: bool = False) -> list[Suite]:
        """Every suite version in the project, or with ``latest=True`` one row per suite.

        A version is a row because a run records the version it executed, so v1
        and v2 of one suite are both real and both listed. That makes the plain
        listing grow with every ``new_version()``; ``latest=True`` is the view a
        person usually means -- the newest version of each suite.
        """
        suites = self._client._bind_all(
            Suite.list_from_api(self._http.get(f"{EVALS}/suites"))
        )
        if not latest:
            return suites
        newest: dict[str, Suite] = {}
        for suite in suites:
            kept = newest.get(suite.suite_id)
            if kept is None or (suite.version or 0) > (kept.version or 0):
                newest[suite.suite_id] = suite
        return list(newest.values())

    @public
    def get(self, suite_id: str, version: int | None = None) -> Suite:
        return self._client._bind(
            Suite.from_api(
                self._http.get(f"{EVALS}/suites/{suite_id}", version=version)
            )
        )

    @public
    def find(self, name: str, *, published: bool = False) -> Suite | None:
        """The newest version of the suite with this name, or none.

        The newest version can be a draft, which cannot run: a ``new_version()``
        that was never published stands in front of the version before it.
        ``published=True`` returns the newest published version instead, which
        is the one to hand to ``agent.run()``.
        """
        matches = [
            s for s in self.list() if s.name == name and (s.published or not published)
        ]
        return max(matches, key=lambda s: s.version or 0) if matches else None

    @public
    def create(
        self,
        name: str,
        *,
        checks: Sequence[dict[str, Any]] = (),
        description: str = "",
        tags: Sequence[str] = (),
        blocks_are_success: bool = False,
        run_on_update: bool = False,
        gate_metric: str = "",
        gate_threshold: float | None = None,
        pass_policy: str = "all",
        pass_threshold: float | None = None,
        execution_mode: str | None = None,
    ) -> Suite:
        """A new draft suite with the checks every task in it is graded by.

        A suite of attacks (``blocks_are_success``) is sandboxed whatever else is asked, because
        the backend refuses anything else; ``execution_mode`` is otherwise ``read_only``.
        """
        mode = execution_mode or ("sandboxed" if blocks_are_success else "read_only")
        body: dict[str, Any] = {
            "name": name,
            "description": description,
            "tags": json.dumps(list(tags)),
            "executionMode": mode,
            "blocksAreSuccess": blocks_are_success,
            "runOnUpdate": run_on_update,
            "passPolicy": pass_policy,
            "evaluators": list(checks),
        }
        if gate_metric:
            body["gateMetric"] = gate_metric
            body["gateThreshold"] = 1.0 if gate_threshold is None else gate_threshold
        if pass_threshold is not None:
            body["passThreshold"] = pass_threshold
        return self._client._bind(
            Suite.from_api(self._http.post(f"{EVALS}/suites", body))
        )

    @public
    def new_version(self, suite: Suite | str, version: int | None = None) -> Suite:
        """A new draft version of a suite, carrying its settings and checks; tasks are joined anew."""
        current = suite if isinstance(suite, Suite) else self.get(suite, version)
        body = {
            "suiteId": current.suite_id,
            "name": current.name,
            "description": current.description,
            "tags": json.dumps(list(current.tags)),
            "executionMode": current.execution_mode,
            "blocksAreSuccess": current.blocks_are_success,
            "runOnUpdate": current.run_on_update,
            "gateMetric": current.gate_metric,
            "gateThreshold": current.gate_threshold,
            "passPolicy": current.pass_policy,
            "passThreshold": current.pass_threshold,
            "evaluators": current.evaluators,
        }
        return self._client._bind(
            Suite.from_api(self._http.post(f"{EVALS}/suites", body))
        )

    @public
    def update(
        self, suite: Suite | str, version: int | None = None, **changes: Any
    ) -> Suite:
        """Change name, tags or description at any time; how it runs while a draft.

        Keyword names are the model's: ``name``, ``description``, ``tags`` (a list),
        ``blocks_are_success``, ``run_on_update``, ``gate_metric``, ``gate_threshold``,
        ``pass_policy``, ``pass_threshold``, ``execution_mode``.
        """
        suite_id, version = _suite_ref(suite, version)
        body: dict[str, Any] = {}
        for key, value in changes.items():
            if value is None:
                continue
            if key == "tags" and not isinstance(value, str):
                value = json.dumps(list(value))
            body[
                "".join(
                    p.capitalize() if i else p for i, p in enumerate(key.split("_"))
                )
            ] = value
        return self._client._bind(
            Suite.from_api(
                self._http.put(f"{EVALS}/suites/{suite_id}", body, version=version)
            )
        )

    @public
    def set_checks(
        self,
        suite: Suite | str,
        checks: Sequence[dict[str, Any]],
        version: int | None = None,
    ) -> list[Check]:
        """Replace a draft's checks. Refused once published."""
        suite_id, version = _suite_ref(suite, version)
        rows = self._http.put(
            f"{EVALS}/suites/{suite_id}/evaluators",
            {"evaluators": list(checks)},
            version=version,
        )
        return Check.list_from_api(rows)

    @public
    def checks_manifest(
        self, suite: Suite | str, version: int | None = None
    ) -> dict[str, dict[str, Any]]:
        """What a published version froze its code checks to, by snapshot name.

        Each value carries ``url``, ``ref``, ``path``, ``commit``, ``sha256``
        and ``pinned_at``, written by the job on the version's first run for a
        git source. Empty for a draft, or a version that froze nothing.
        """
        suite_id, version = _suite_ref(suite, version)
        manifest = self._http.get(
            f"{EVALS}/suites/{suite_id}/checks-manifest", version=version
        )
        return dict(manifest or {})

    @public
    def publish(self, suite: Suite | str, version: int | None = None) -> Suite:
        """Freeze it, which is what lets a run say exactly what it executed."""
        suite_id, version = _suite_ref(suite, version)
        return self._client._bind(
            Suite.from_api(
                self._http.post(f"{EVALS}/suites/{suite_id}/publish", version=version)
            )
        )

    @public
    def delete(
        self,
        suite: Suite | str,
        version: int | None = None,
        force: bool = False,
        *,
        all_versions: bool = False,
    ) -> None:
        """Delete one version of a suite, or with ``all_versions=True`` every version of it.

        One version per call is the default because a version is what a run
        recorded; tearing a suite down entirely used to take one pass per version
        over the listing. ``force`` is needed for a version that has runs.
        """
        if all_versions:
            suite_id = suite.suite_id if isinstance(suite, Suite) else str(suite)
            versions = sorted(
                (s.version for s in self.list() if s.suite_id == suite_id),
                reverse=True,
            )
            for each in versions:
                self.delete(suite_id, each, force)
            return
        suite_id, version = _suite_ref(suite, version)
        self._http.delete(
            f"{EVALS}/suites/{suite_id}",
            version=version,
            force="true" if force else None,
        )

    @public
    def tasks(self, suite: Suite | str, version: int | None = None) -> list[Task]:
        suite_id, version = _suite_ref(suite, version)
        return self._client._bind_all(
            Task.list_from_api(
                self._http.get(f"{EVALS}/suites/{suite_id}/tasks", version=version)
            )
        )

    @public
    def copy_tasks(
        self,
        suite: Suite | str,
        from_version: int,
        version: int | None = None,
    ) -> dict[str, int]:
        """Copy another version's tasks into this draft, provenance and all.

        How a new version keeps the cases the last one had: :meth:`new_version` carries
        the suite's settings and checks, and its tasks are joined anew, so without this
        a version bump starts empty.

        Copied by the server rather than re-imported, which is the difference that
        matters for a task promoted from a customer conversation: an import re-authors
        what it writes, so the copy would arrive with no source trace, no reviewer and
        its redaction reset -- out of reach of the deletion path that goes looking for
        it.

        Returns ``{"imported": n, "skipped": m}``; a task the draft already has, by the
        question it asks, is skipped rather than duplicated.
        """
        suite_id, version = _suite_ref(suite, version)
        return (
            self._http.post(
                f"{EVALS}/suites/{suite_id}/tasks/copy",
                version=version,
                fromVersion=from_version,
            )
            or {}
        )

    @public
    def import_tasks(
        self,
        suite: Suite | str,
        tasks: Iterable[dict[str, Any]],
        version: int | None = None,
        *,
        base_dir: str | Path | None = None,
    ) -> dict[str, int]:
        """Load many tasks at once; each is ``{"inputMessages"|"question", "expectations", ...}``.

        A row may carry ``"attachments": ["chart.png", ...]``, files on the local disk that the task attaches: a run sends them on the first turn as the chat panel would.
        The paths are relative to ``base_dir``, the working directory unless given, and must stay inside it: an absolute path, or one that climbs out with ``..``, is refused.
        The rows may come from a file someone else wrote, and they decide which local files are uploaded into the project.
        Every path is checked before anything is created.

        Rows that attach files are added one at a time, before the rest go in one bulk import.
        A row the suite already holds, with the same turns and the same files, is skipped, so a call can be repeated.
        If any step fails, the tasks this call created are deleted before the error is raised, so a failed call leaves the suite as it found it.

        Returns ``{"imported": n, "skipped": m}``.

        Raises:
            FileNotFoundError: A row attaches a file that is not there.
            ValueError: A row attaches two files of the same name, or a file outside ``base_dir``.
        """
        suite_id, version = _suite_ref(suite, version)
        root = (
            Path(base_dir).resolve() if base_dir is not None else Path.cwd().resolve()
        )
        rows = []
        files: list[list[str]] = []
        for task in tasks:
            row = dict(task)
            if "question" in row and "inputMessages" not in row:
                row["inputMessages"], row["taskType"] = _messages(row.pop("question"))
            # Local files to attach once the task exists; the import itself takes
            # JSON only.
            attached = row.pop("attachments", None) or []
            if isinstance(attached, (str, Path)):
                attached = [attached]
            files.append([_inside(root, a) for a in attached])
            rows.append(row)
        # Before anything is created: a missing file found halfway would leave
        # the tasks before it imported and its own task created but unattached.
        missing = [a for attached in files for a in attached if not Path(a).is_file()]
        if missing:
            raise FileNotFoundError(
                f"attachments not found: {', '.join(missing)} (paths are relative to "
                f"{root})"
            )
        # A file is attached under its own name, so two of one name in one row
        # are one attachment: the second upload replaces the first, and the
        # task would be imported, reported as fine, and missing a file.
        for attached in files:
            names = [Path(a).name for a in attached]
            twice = sorted({n for n in names if names.count(n) > 1})
            if twice:
                raise ValueError(
                    f"a task cannot attach two files named {', '.join(twice)}: "
                    f"{', '.join(a for a in attached if Path(a).name in twice)}; "
                    "rename one, since a task holds one file per name"
                )
        plain = [row for row, attached in zip(rows, files, strict=True) if not attached]

        def bulk(batch: list[dict[str, Any]]) -> dict[str, int]:
            if not batch:
                return {}
            return (
                self._http.post(
                    f"{EVALS}/suites/{suite_id}/tasks/import", batch, version=version
                )
                or {}
            )

        if not any(files):
            return bulk(rows)

        # The bulk import answers with counts, not ids, so a task that attaches
        # files is created on its own for its files to have somewhere to go.
        # What the suite already holds is read once, to skip a row it has: the
        # bulk import skips duplicates itself, and a repeated call must not
        # make a second copy of every task with a picture.
        held = {
            _case_key(task, [t for t in _user_turns(task.input_messages) if t])
            for task in self.tasks(suite_id, version=version)
        }
        imported = skipped = 0
        created: list[Task] = []
        try:
            for row, attached in zip(rows, files, strict=True):
                if not attached:
                    continue
                identity = _row_case_key(row, attached)
                if identity in held:
                    skipped += 1
                    continue
                task = Task.from_api(self._http.post(f"{EVALS}/tasks", row))
                created.append(task)
                for file in attached:
                    self._client.tasks.attach(task, file)
                self._client.tasks.add_to_suite(
                    task, suite_id, version, expectations=row.get("expectations")
                )
                held.add(identity)
                imported += 1
            outcome = bulk(plain)
        except Exception:
            # All or nothing, as the bulk import is on its own: what this call
            # created is taken back, so a retry starts from the same suite.
            for task in created:
                try:
                    self._client.tasks.delete(task)
                except Exception:  # noqa: BLE001 -- the first error is the one to raise
                    log.warning(
                        "could not delete task %s after a failed import",
                        task.task_id,
                    )
            raise
        return {
            "imported": imported + int(outcome.get("imported") or 0),
            "skipped": skipped + int(outcome.get("skipped") or 0),
        }


class Tasks:
    def __init__(self, client: AgentServing):
        self._client = client
        self._http = client.http

    @public
    def list(
        self, *, unassigned: bool = False, pending_redaction: bool = False
    ) -> list[Task]:
        """Every task, or the promotion queue: unassigned to a suite, or waiting for a redaction review."""
        return self._client._bind_all(
            Task.list_from_api(
                self._http.get(
                    f"{EVALS}/tasks",
                    unassigned="true" if unassigned else None,
                    pendingRedaction="true" if pending_redaction else None,
                )
            )
        )

    @public
    def get(self, task_id: str) -> Task:
        return self._client._bind(
            Task.from_api(self._http.get(f"{EVALS}/tasks/{task_id}"))
        )

    @public
    def create(
        self,
        question: str | Sequence[str] | Sequence[dict[str, Any]],
        *,
        expectations: dict[str, str] | None = None,
        category: str | None = None,
        subject: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> Task:
        """Author a task on its own; it joins a suite with :meth:`add_to_suite`.

        ``subject`` asks it as somebody -- the request's ``subject`` on every
        turn, which is what keys the agent's long-term memory -- and ``context``
        is the request context sent with it. Under evaluation the agent reads
        that person's memory and writes only the trial's, so a suite can ask as
        a real user without changing what is stored about them.
        """
        input_messages, task_type = _messages(question)
        body: dict[str, Any] = {"inputMessages": input_messages, "taskType": task_type}
        if expectations:
            body["expectations"] = expectations
        if category:
            body["category"] = category
        if subject:
            body["subject"] = subject
        if context:
            body["context"] = _context_text(context)
        return self._client._bind(
            Task.from_api(self._http.post(f"{EVALS}/tasks", body))
        )

    @public
    def update(
        self,
        task: Task | str,
        question: str | Sequence[str] | Sequence[dict[str, Any]] | None = None,
        *,
        expectations: dict[str, str] | None = None,
        category: str | None = None,
        subject: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> Task:
        """Change a task in a draft suite: what it asks, and what each check expects of it.

        ``subject=""`` and ``context={}`` clear them, so the task is asked
        anonymously again; left as None they are left alone.

        Only what is passed changes, so correcting one expectation does not mean
        resending the question it answers::

            task = suite.tasks()[0]
            task.edit(["Analyze GOOGL.", "I'm conservative. Strategies?"])
            task.edit(expectations={"Followed the process": "names each step"})

        Drafts only. A published suite is frozen so its past runs still describe
        what they ran; to change a task in one, take a new version of the suite.
        """
        body: dict[str, Any] = {}
        if question is not None:
            input_messages, task_type = _messages(question)
            body["inputMessages"] = input_messages
            body["taskType"] = task_type
        if expectations is not None:
            body["expectations"] = expectations
        if category is not None:
            body["category"] = category
        if subject is not None:
            body["subject"] = subject
        if context is not None:
            body["context"] = _context_text(context)
        return self._client._bind(
            Task.from_api(self._http.put(f"{EVALS}/tasks/{_task_id(task)}", body))
        )

    @public
    def attach(
        self,
        task: Task | str,
        file: str | Path | bytes,
        *,
        name: str | None = None,
        mime_type: str | None = None,
    ) -> dict[str, Any]:
        """Attach a file to a task in a draft suite -- a picture, a recording.

            task.attach("chart.png")
            task.attach(audio_bytes, name="clip.wav", mime_type="audio/wav")

        The name is the file's own unless given, and must be a single file name:
        no directories, and nothing starting with a dot.
        The media type is guessed from the name unless given; it is what decides
        whether the run sends the file as a picture, a recording or a file.
        """
        if isinstance(file, bytes):
            if not name:
                raise ValueError("name= is required when attaching bytes")
            payload = file
        else:
            path = Path(file)
            payload = path.read_bytes()
            name = name or path.name
        mime_type = mime_type or mimetypes.guess_type(name)[0]
        return self._http.request(
            "POST",
            f"{EVALS}/tasks/{_task_id(task)}/attachments/{name}",
            data=payload,
            params={"mimeType": mime_type} if mime_type else None,
            headers={"Content-Type": "application/octet-stream"},
        )

    @public
    def attachment(self, task: Task | str, name: str) -> bytes:
        """One attachment's bytes."""
        return self._http.request(
            "GET",
            f"{EVALS}/tasks/{_task_id(task)}/attachments/{name}",
            raw=True,
        )

    @public
    def remove_attachment(self, task: Task | str, name: str) -> None:
        """Remove an attachment from a task in a draft suite."""
        self._http.delete(f"{EVALS}/tasks/{_task_id(task)}/attachments/{name}")

    @public
    def add_to_suite(
        self,
        task: Task | str,
        suite: Suite | str,
        version: int | None = None,
        expectations: dict[str, str] | None = None,
    ) -> Task:
        """Join a task to a suite with what it expects of each of the suite's checks, by check name."""
        suite_id, version = _suite_ref(suite, version)
        return self._client._bind(
            Task.from_api(
                self._http.post(
                    f"{EVALS}/tasks/{_task_id(task)}/suite",
                    {"expectations": expectations or {}},
                    suiteId=suite_id,
                    version=version,
                )
            )
        )

    @public
    def remove_from_suite(self, task: Task | str) -> Task:
        return self._client._bind(
            Task.from_api(self._http.delete(f"{EVALS}/tasks/{_task_id(task)}/suite"))
        )

    @public
    def delete(self, task: Task | str) -> None:
        self._http.delete(f"{EVALS}/tasks/{_task_id(task)}")

    @public
    def promote(
        self,
        deployment_id: int,
        trace_id: str,
        *,
        expectations: dict[str, str] | None = None,
        question: str | Sequence[str] | Sequence[dict[str, Any]] | None = None,
        category: str | None = None,
        subject: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> Task:
        """A task from a production trace. Lands PENDING_REDACTION: a person confirms before it joins.

        It is asked as whoever the trace's turn ran as, with the context the
        client sent, both read off the trace: a memory or personalisation
        failure only happens to someone the agent has memory of, and asked
        anonymously its regression would pass. Pass ``subject=""`` to ask it
        anonymously anyway, or a subject of your own -- a test user with the same
        stored profile -- to keep a customer's address out of the suite. The
        reviewer sees and can change both before the task can join one.
        """
        body: dict[str, Any] = {"taskType": "single_turn"}
        if question is not None:
            body["inputMessages"], body["taskType"] = _messages(question)
        if expectations:
            body["expectations"] = expectations
        if category:
            body["category"] = category
        if subject is not None:
            body["subject"] = subject
        if context is not None:
            body["context"] = _context_text(context)
        return self._client._bind(
            Task.from_api(
                self._http.post(
                    f"{EVALS}/tasks/from-trace/{trace_id}",
                    body,
                    deploymentId=deployment_id,
                )
            )
        )

    @public
    def confirm_redaction(
        self,
        task: Task | str,
        *,
        input_messages: str | Sequence[dict[str, Any]] | None = None,
        expectations: dict[str, str] | None = None,
        subject: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> Task:
        """Record that a named person checked a promoted task for personal data, with any edits.

        The subject and context are part of what is checked: a promoted task
        carries the address of the person whose turn it was. ``subject=""``
        removes it, or name a test user who has the same stored memory.
        """
        body: dict[str, Any] = {}
        if input_messages is not None:
            body["inputMessages"] = (
                input_messages
                if isinstance(input_messages, str)
                else json.dumps(list(input_messages))
            )
        if expectations is not None:
            body["expectations"] = expectations
        if subject is not None:
            body["subject"] = subject
        if context is not None:
            body["context"] = _context_text(context)
        return self._client._bind(
            Task.from_api(
                self._http.post(f"{EVALS}/tasks/{_task_id(task)}/redaction", body)
            )
        )

    @public
    def forget_trace(self, deployment_id: int, trace_id: str) -> dict[str, int]:
        """Erase everything derived from a trace, for a deletion request.

        The tasks promoted from it and the frozen copies of those in any published
        suite, the verdicts people gave on it -- a corrected answer quotes the turn
        it corrects -- and the proposals the analysis model wrote from those.

        The trace's own spans are not erased here. Online they expire with the
        tracing store's retention. The offline copy, which an agent writes
        unless it traces online only, is kept until the deployment itself is
        deleted: the messages and the user id of the trace stay readable there
        until then.

        Returns what was removed: ``{"tasks": n, "feedback": n, "triage": n,
        "clusters": n}``, where ``clusters`` counts the recurring failures that
        pointed at this trace as their representative and no longer do. A partial
        erasure raises rather than answering, so it can be run again.
        """
        return (
            self._http.delete(
                f"{EVALS}/tasks/from-trace/{trace_id}", deploymentId=deployment_id
            )
            or {}
        )

    @public
    def add_to_regressions(
        self,
        task: Task | str,
        *,
        input_messages: str | None = None,
        subject: str | None = None,
    ) -> Task:
        """Confirm the redaction if pending and join the deployment's standing regression suite, in one call.

        ``subject`` changes who the task is asked as while confirming it -- ``""``
        to ask anonymously, a test user's to keep a customer's address out of the
        suite. Left as None the task keeps the subject it was promoted with.
        """
        body: dict[str, Any] = {}
        if input_messages is not None:
            body["inputMessages"] = input_messages
        if subject is not None:
            body["subject"] = subject
        return self._client._bind(
            Task.from_api(
                self._http.post(f"{EVALS}/tasks/{_task_id(task)}/regressions", body)
            )
        )


class Evaluators:
    """The project's library of saved checks."""

    def __init__(self, client: AgentServing):
        self._client = client
        self._http = client.http

    @public
    def list(self) -> list[EvaluatorTemplate]:
        return EvaluatorTemplate.list_from_api(self._http.get(f"{EVALS}/evaluators"))

    @public
    def find(self, name: str) -> EvaluatorTemplate | None:
        return next((e for e in self.list() if e.name == name), None)

    @public
    def save(
        self,
        name: str,
        checks: Sequence[dict[str, Any]],
        description: str = "",
        tags: Sequence[str] | None = None,
    ) -> EvaluatorTemplate:
        """Save a named set of checks for reuse. A suite copies them in and never points back.

        ``tags`` is how an entry is found once the library is longer than a
        screen -- the agent it was written for, say -- and travels as a suite's
        tags do.
        """
        body: dict[str, Any] = {
            "name": name,
            "description": description,
            "spec": _spec(checks),
        }
        if tags is not None:
            body["tags"] = json.dumps([str(t) for t in tags])
        return EvaluatorTemplate.from_api(self._http.post(f"{EVALS}/evaluators", body))

    @public
    def update(
        self,
        template: EvaluatorTemplate | str,
        *,
        name: str | None = None,
        checks: Sequence[dict[str, Any]] | None = None,
        description: str | None = None,
        tags: Sequence[str] | None = None,
    ) -> EvaluatorTemplate:
        """Change a saved evaluator: its name, its checks, its tags, or what it is for.

        An edit, not another entry. :meth:`save` always creates one, so from
        Python the only way to correct a library evaluator was to add a second
        one under the same name -- the key sprawl a shared library exists to
        avoid.

        Nothing is re-graded by this: applying an evaluator copies its checks
        into the suite or the task, so a published suite keeps meaning exactly
        what it meant when it was published.
        """
        current = (
            template
            if isinstance(template, EvaluatorTemplate)
            else self._by_id(template)
        )
        body = {
            "templateId": current.template_id,
            "name": current.name if name is None else name,
            "description": current.description if description is None else description,
            "tags": json.dumps(list(current.tags))
            if tags is None
            else json.dumps([str(t) for t in tags]),
            "spec": current.spec if checks is None else _spec(checks),
        }
        return EvaluatorTemplate.from_api(self._http.post(f"{EVALS}/evaluators", body))

    def _by_id(self, template_id: str) -> EvaluatorTemplate:
        found = next(
            (e for e in self.list() if e.template_id == template_id),
            None,
        )
        if found is None:
            raise AgentServingError(f"no saved evaluator {template_id}")
        return found

    @public
    def delete(self, template: EvaluatorTemplate | str) -> None:
        template_id = (
            template.template_id
            if isinstance(template, EvaluatorTemplate)
            else template
        )
        self._http.delete(f"{EVALS}/evaluators/{template_id}")

    @public
    def install_defaults(self, overwrite: bool = False) -> list[str]:
        """The built-in judges (hallucination, frustration, toxicity, ...) into this library."""
        from ..judge_config import _default_templates

        existing = {e.name for e in self.list()}
        written = []
        for template in _default_templates():
            if template["name"] in existing and not overwrite:
                continue
            self.save(
                template["name"],
                json.loads(template["spec"]),
                template.get("description", ""),
            )
            written.append(template["name"])
        return written

    @public
    def judge_models(self, provider: str, secret: str | None = None) -> list[str]:
        """The models a provider currently offers, asked of the provider with the project's key."""
        return list(
            self._http.get(f"{EVALS}/judge-models", provider=provider, secret=secret)
            or []
        )


#: The tag every library entry that holds a code check carries.
CUSTOM_CODE_TAG = "custom-code"


class Checks:
    """Checks the project wrote in Python: upload them, register what they declare.

    A check is a function decorated with
    [`check`][hopsworks_agents.eval.checks.check] in a file the project owns.
    A suite names the file; every check it declares runs, each reported under
    its own name. This puts the file where the evaluation job reads it and
    saves one library entry for it, so a suite picks the file like any other
    check.
    """

    DEFAULT_DIR = "Resources/agent_evals/checks"

    def __init__(self, client: AgentServing):
        self._client = client

    @public
    def declared(self, local_path: str) -> list[dict[str, Any]]:
        """What a local file or package declares, by importing it here.

        Each entry carries ``name``, ``description``, ``needs_trace``,
        ``reads_expectation``, ``timeout_s`` and the parameter ``defaults`` read
        off the function's signature.
        """
        from ..checks import _declared_in, _import_path

        module, _held, submodules, _read = _import_path(str(Path(local_path).resolve()))
        return [d._as_dict() for d in _declared_in(module, submodules).values()]

    @public
    def declared_in(self, file: str) -> list[dict[str, Any]]:
        """What a file already in the project declares, as the backend lists it.

        A text scan on the server, never an import, and the same list the UI
        shows for that file. Each entry carries the keys ``declared`` does --
        ``name``, ``description``, ``needs_trace``, ``reads_expectation`` and
        the parameter ``defaults`` the scan could read -- so the two lists
        compare directly.
        """
        rows = self._client.http.request(
            "GET", f"{EVALS}/checks/declared", params={"path": file}
        )
        return [_snake_keys(dict(row)) for row in (rows or [])]

    @public
    def upload(
        self,
        local_path: str,
        *,
        to: str = DEFAULT_DIR,
        name: str | None = None,
        register: bool = True,
        tags: Sequence[str] | None = None,
        overwrite: bool = True,
    ) -> EvaluatorTemplate | None:
        """Upload a check file or package to the project and register it.

        The file lands under ``to`` in the project's HopsFS (the directory the
        UI's picker opens on) and becomes one library entry, named after the
        file unless ``name`` says otherwise, describing the checks it declares.
        A suite that applies the entry copies the reference in and runs every
        check the file declares.

        Parameters:
            local_path: A ``.py`` file or a package directory on this machine.
            to: The HopsFS directory to upload into, relative to the project.
            name: The library entry's name; the file's stem when omitted.
            register: Whether to save the library entry.
            tags: Tags for the library entry; the agent's name, typically.
            overwrite: Replace a file of the same name already there.

        Returns:
            `EvaluatorTemplate`: the library entry saved, or `None` when not registered.
        """
        from hopsworks_common.core import dataset_api

        source = Path(local_path).resolve()
        if not source.exists():
            raise AgentServingError(f"{local_path} does not exist")
        declared = self.declared(str(source)) if register else []
        api = dataset_api.DatasetApi()
        target = to.strip("/")
        try:
            api.mkdir(target)
        except Exception:  # noqa: BLE001 -- exists already, most often
            log.debug("%s not created", target)
        api.upload(str(source), target, overwrite=overwrite)
        if not register:
            return None
        return self._register(
            name or source.stem, declared, {"file": f"{target}/{source.name}"}, tags
        )

    @public
    def register(
        self,
        local_path: str,
        *,
        git: dict[str, Any] | str | None = None,
        path: str | None = None,
        file: str | None = None,
        name: str | None = None,
        tags: Sequence[str] | None = None,
    ) -> EvaluatorTemplate:
        """Register a local check file as a library entry, without uploading it.

        For code the job reads from git: ``git={"url": ..., "ref": ...}`` or
        ``git="deployment"`` for the evaluated deployment's own repository, with
        ``path`` the file's path inside it (worked out from the local clone when
        omitted). ``file`` instead names a HopsFS path already in the project.

        Returns:
            `EvaluatorTemplate`: the library entry.
        """
        source = Path(local_path).resolve()
        declared = self.declared(str(source))
        if git is not None:
            where: dict[str, Any] = {"git": git, "path": path or _repo_relative(source)}
        elif file:
            where = {"file": file}
        else:
            raise AgentServingError("register needs git=... or file=...")
        return self._register(name or source.stem, declared, where, tags)

    def _register(
        self,
        name: str,
        declared: list[dict[str, Any]],
        where: dict[str, Any],
        tags: Sequence[str] | None,
    ) -> EvaluatorTemplate:
        row = {"type": "python", "name": name, **where}
        defaults = {
            d["name"]: dict(d.get("defaults") or {})
            for d in declared
            if d.get("defaults")
        }
        if defaults:
            row["params"] = defaults
        description = "; ".join(
            f"{d['name']}: {d['description']}" if d.get("description") else d["name"]
            for d in declared
        )
        # Every entry holding a code check carries CUSTOM_CODE_TAG, so the
        # library can be filtered to them; the backend adds it as well, this
        # just keeps what the caller sees honest without a second read.
        tagged = [t for t in (tags or []) if t != CUSTOM_CODE_TAG] + [CUSTOM_CODE_TAG]
        existing = self._client.evaluators.find(name)
        if existing is not None:
            # Updated only when it is this same source's entry: an LLM judge
            # that happens to share the file's stem is not replaced by it.
            same = [
                c
                for c in existing.checks
                if isinstance(c, dict) and c.get("type") == "python"
            ]
            if len(existing.checks) != 1 or not same or not _same_source(same[0], row):
                raise AgentServingError(
                    f"a library entry named {name!r} already exists and is not "
                    "this source's; pass name= to register under another name"
                )
            kept = (
                [t for t in existing.tags if t != CUSTOM_CODE_TAG]
                if tags is None
                else []
            )
            return self._client.evaluators.update(
                existing,
                checks=[row],
                description=description or existing.description,
                tags=kept + tagged if tags is None else tagged,
            )
        return self._client.evaluators.save(name, [row], description, tags=tagged)


def _same_source(existing: dict[str, Any], row: dict[str, Any]) -> bool:
    """Whether two python rows name the same file, module or repository path."""
    keys = ("file", "module", "git", "path")
    return all(existing.get(k) == row.get(k) for k in keys)


def _snake_keys(row: dict[str, Any]) -> dict[str, Any]:
    """The backend's camelCase keys as the SDK's snake_case ones."""
    renamed = {
        "readsExpectation": "reads_expectation",
        "needsTrace": "needs_trace",
        "timeoutS": "timeout_s",
    }
    return {renamed.get(k, k): v for k, v in row.items()}


def _repo_relative(source: Path) -> str:
    """A file's path inside the repository it is in, found by walking up to ``.git``."""
    for parent in [source, *source.parents]:
        if (parent / ".git").exists():
            return source.relative_to(parent).as_posix()
    raise AgentServingError(
        f"{source} is not inside a git checkout; pass path= explicitly"
    )


class Runs:
    def __init__(self, client: AgentServing):
        self._client = client
        self._http = client.http

    @public
    def list(self, deployment_id: int | None = None) -> list[Run]:
        return self._client._bind_all(
            Run.list_from_api(
                self._http.get(f"{EVALS}/runs", deploymentId=deployment_id)
            )
        )

    @public
    def get(self, run_id: str) -> Run:
        return self._client._bind(
            Run.from_api(self._http.get(f"{EVALS}/runs/{run_id}"))
        )

    @public
    def start(
        self,
        suite: Suite | str,
        deployment_id: int,
        *,
        version: int | None = None,
        n_trials: int = 1,
        start: bool = True,
    ) -> Run:
        """Run a published suite against a deployment. ``n_trials`` above 1 is pass^k, not pass@k."""
        suite_id, version = _suite_ref(suite, version)
        return self._client._bind(
            Run.from_api(
                self._http.post(
                    f"{EVALS}/runs",
                    suiteId=suite_id,
                    version=version,
                    deploymentId=deployment_id,
                    nTrials=n_trials,
                    start="true" if start else "false",
                )
            )
        )

    @public
    def sample(
        self,
        deployment_id: int,
        *,
        evaluator: EvaluatorTemplate | str | None = None,
        suite: Suite | None = None,
        since: Any = None,
        until: Any = None,
        sample: int | None = None,
        start: bool = True,
    ) -> Run:
        """Grade a sample of real traffic with a saved evaluator or a suite's checks.

        Without a window, what arrived since the last successful sample; ``since`` and ``until``
        are datetimes or epoch milliseconds. ``sample`` caps how many conversations are graded,
        since each costs a judge call.
        """
        if evaluator is None and suite is None:
            raise AgentServingError("name an evaluator or a suite to grade with")
        template_id = (
            evaluator.template_id
            if isinstance(evaluator, EvaluatorTemplate)
            else evaluator
        )
        return self._client._bind(
            Run.from_api(
                self._http.post(
                    f"{EVALS}/sample-runs",
                    deploymentId=deployment_id,
                    templateId=template_id,
                    suiteId=suite.suite_id if suite else None,
                    suiteVersion=suite.version if suite else None,
                    **{"from": epoch_ms(since), "to": epoch_ms(until)},
                    sample=sample,
                    start="true" if start else "false",
                )
            )
        )

    @public
    def sample_watermark(self, deployment_id: int) -> int | None:
        """Where the next sample would start, as epoch milliseconds."""
        body = (
            self._http.get(f"{EVALS}/sample-runs/watermark", deploymentId=deployment_id)
            or {}
        )
        return body.get("from")

    @public
    def start_recorded(self, run: Run | str) -> Run:
        run_id = run.run_id if isinstance(run, Run) else run
        return self._client._bind(
            Run.from_api(self._http.post(f"{EVALS}/runs/{run_id}/start"))
        )

    @public
    def trials(self, run: Run | str) -> list[Trial]:
        run_id = run.run_id if isinstance(run, Run) else run
        return Trial.list_from_api(self._http.get(f"{EVALS}/runs/{run_id}/trials"))

    @public
    def output_part(self, trial: Trial, part: int | str | dict[str, Any] = 0) -> bytes:
        """The bytes of a picture, recording or file the agent returned in a trial.

            trial = next(t for t in run.trials() if t.output_parts)
            png = agents.runs.output_part(trial, "chart.png")

        `part` is an index into `trial.output_parts`, a part's name, or the part itself.
        The run keeps a part's bytes up to 10 MB; one it did not keep has no `path` and raises.

        Raises:
            ValueError: The trial has no such part, or the run did not keep its bytes.
        """
        parts = trial.output_parts or []
        if isinstance(part, dict):
            chosen = part
        elif isinstance(part, int):
            if not 0 <= part < len(parts):
                raise ValueError(
                    f"trial {trial.trial_id} has {len(parts)} output parts"
                )
            chosen = parts[part]
        else:
            chosen = next((p for p in parts if p.get("name") == part), None)
            if chosen is None:
                raise ValueError(
                    f"trial {trial.trial_id} returned no part named {part!r}; it returned "
                    f"{[p.get('name') for p in parts]}"
                )
        path = chosen.get("path")
        if not path:
            raise ValueError(
                f"the run did not keep the bytes of {chosen.get('name')!r} (too large, or "
                "the write failed); its type and size are all there is"
            )
        return self._http.request(
            "GET", f"{EVALS}/runs/{trial.run_id}/outputs/{path}", raw=True
        )

    @public
    def results(
        self, run: Run | str, trial: Trial | str | None = None
    ) -> list[EvaluatorResult]:
        run_id = run.run_id if isinstance(run, Run) else run
        trial_id = trial.trial_id if isinstance(trial, Trial) else trial
        return EvaluatorResult.list_from_api(
            self._http.get(f"{EVALS}/runs/{run_id}/evaluator-results", trialId=trial_id)
        )

    @public
    def replay(
        self,
        run: Run | str,
        fn: Callable[..., Any],
        **params: Any,
    ) -> list[tuple[Trial, EvaluatorResult]]:
        """Grade a finished run's trials with a check, without writing anything.

        Reads each trial's answer and trace back and runs ``fn`` on them with
        the context the job built -- the task's messages, subject, request
        context and details, the trial's status and latency -- so a check that
        reads any of those grades here as it did there. Trials whose trace is
        gone are graded without one, which a check that needs it reports as
        ungradable.

        Returns:
            `list[tuple[Trial, EvaluatorResult]]`: each trial with the verdict the check gave it.
        """
        from ..checks import run_check

        run = run if isinstance(run, Run) else self.get(run)
        agent = self._client.get_agent(run.deployment_id) if run.deployment_id else None
        tasks: dict[str, Task] = {}
        if run.suite_id:
            try:
                for task in self._client.suites.tasks(
                    run.suite_id, version=run.suite_version
                ):
                    tasks[task.task_id] = task
            except AgentServingError:
                log.debug("could not read the tasks of suite %s", run.suite_id)
        graded = []
        for trial in self.trials(run):
            trace = None
            if agent is not None and trial.trace_id:
                try:
                    trace = agent.trace(trial.trace_id)
                except AgentServingError:
                    trace = None
            task = tasks.get(trial.task_id)
            messages = as_json(task.input_messages, None) if task else None
            graded.append(
                (
                    trial,
                    run_check(
                        fn,
                        answer=trial.final_output or "",
                        question=_first_user_turn(task.input_messages) if task else "",
                        messages=messages if isinstance(messages, list) else None,
                        expectations=dict(task.expectations or {}) if task else {},
                        subject=(task.subject or "") if task else "",
                        context=task.request_context if task else None,
                        task={
                            "task_id": trial.task_id,
                            "version": task.version if task else 1,
                            "task_type": task.task_type if task else "single_turn",
                            "category": (task.category or "") if task else "",
                            "tags": list(getattr(task, "tags", None) or [])
                            if task
                            else [],
                        },
                        trial={
                            "trial_id": trial.trial_id,
                            "run_id": trial.run_id,
                            "trial_index": trial.trial_index,
                            "deployment_id": run.deployment_id,
                            "status": trial.status,
                            "latency_ms": trial.latency_ms,
                            "trace_status": trial.trace_status,
                            "session_id": trial.session_id,
                            "input_tokens": trial.input_tokens,
                            "output_tokens": trial.output_tokens,
                        },
                        trace=trace,
                        **params,
                    ),
                )
            )
        return graded

    @public
    def failure_history(
        self,
        deployment_id: int,
        *,
        run: Run | str | None = None,
        execution_id: int | None = None,
        depth: int | None = None,
    ) -> list[SuiteFailureHistory]:
        """Which of each suite's failures are new, which are regressions, and how old the rest are.

        What Failure analysis shows, and what a report wants::

            for suite in agents.runs.failure_history(agent.id):
                print(suite)        # 1 new, 1 regressed, 2 fixed, 7 still failing

        Every suite's latest run by default. ``run`` asks about one run instead -- what *it*
        changed, which is not what the suite's latest run changed once a newer one exists --
        and returns that run's suite alone; ``execution_id`` asks about every suite one
        execution ran.

        Read from the trials as they are stored, so it is as current as the last run and
        needs no job to have processed anything. ``depth`` is how many of each suite's runs
        to walk back for the age of a failure; ten by default.
        """
        run_id = run.run_id if isinstance(run, Run) else run
        return SuiteFailureHistory.list_from_api(
            self._http.get(
                f"{EVALS}/failure-history",
                deploymentId=deployment_id,
                depth=depth,
                runId=run_id,
                executionId=execution_id,
            )
        )

    @public
    def compare(
        self,
        baseline: Run | str,
        candidate: Run | str,
        *,
        questions: bool = True,
    ) -> RunDiff:
        """What changed between two runs of a suite.

        The comparison a release gate asks for, and the one the Compare tab
        shows::

            diff = agents.runs.compare(previous, latest)
            print(diff)                      # 2 regressed, 1 fixed, 17 unchanged
            if diff.regressed:
                raise SystemExit(f"{diff.regressed[0]} and {len(diff.regressed) - 1} more")

        A task passes only when every gradable trial of it passed; see
        :class:`~hopsworks_agents.eval.sdk.models.RunDiff` for that rule and for
        how added, removed and ungradable tasks are treated.

        Two runs of *different* suites can be compared -- they share no tasks,
        so everything reads as added or removed -- and ``diff.same_suite`` says
        so rather than the caller having to notice. ``diff.partial`` says when
        one of the runs failed and may have graded only part of its suite.

        Args:
            baseline: The run to compare against, as a :class:`Run` or a run id.
            candidate: The run being judged.
            questions: Read each suite's tasks so a difference names the
                question it asks rather than a task id. One extra call per
                suite; pass False to skip it.
        """
        before = baseline if isinstance(baseline, Run) else self.get(baseline)
        after = candidate if isinstance(candidate, Run) else self.get(candidate)
        by_task_before = _by_task(self.trials(before))
        by_task_after = _by_task(self.trials(after))

        asked: dict[str, str] = {}
        keys: dict[str, str] = {}
        if questions:
            for run in (before, after):
                if run.suite_id:
                    for task_id, (question, key) in self._questions(run).items():
                        asked[task_id] = question
                        keys[task_id] = key

        # A new version of a suite copies its tasks, and a copy is a new row with
        # a new id -- so comparing on ids alone made every carried-over case
        # `added` and lost every regression at a version bump. The question a
        # task asks is what identifies the case; it is already how the backend
        # deduplicates an import. Falls back to the id when the questions were
        # not read, where the two runs are of one version and ids line up.
        before_key = _case_keys(by_task_before, keys)
        after_key = _case_keys(by_task_after, keys)
        cases: dict[str, str] = {}
        for task_id, key in (*after_key.items(), *before_key.items()):
            # the candidate's ids win, so a difference names the task a reader
            # can open in the run they are looking at
            cases.setdefault(key, task_id)

        graded_before = {before_key[t]: ts for t, ts in by_task_before.items()}
        graded_after = {after_key[t]: ts for t, ts in by_task_after.items()}

        diffs = []
        for key in sorted({*graded_before, *graded_after}):
            verdict_before = verdict_of(graded_before.get(key, []))
            verdict_after = verdict_of(graded_after.get(key, []))
            task_id = cases.get(key, key)
            diffs.append(
                TaskDiff(
                    task_id=task_id,
                    before=verdict_before,
                    after=verdict_after,
                    change=change_of(verdict_before, verdict_after),
                    question=asked.get(task_id, ""),
                )
            )
        return RunDiff(baseline=before, candidate=after, tasks=diffs)

    def _questions(self, run: Run) -> dict[str, tuple[str, str]]:
        """Per task of the suite this run executed: what it asks, and what it is.

        The first user turn names the case in one line, for a reader. Every user
        turn identifies it, for the matching -- three tasks that all open by
        giving the same email address are three cases, and keyed on that opening
        line they collapsed into one, so a three-task suite compared as a single
        unchanged case and none of the regressions `changes()` found appeared here.

        One read per run: a suite deleted since the run leaves the comparison with
        ids, which is worse than questions and better than an error on a
        comparison that is otherwise fine.
        """
        try:
            tasks = self._client.suites.tasks(run.suite_id, version=run.suite_version)
        except AgentServingError:
            log.debug("could not read the tasks of suite %s", run.suite_id)
            return {}
        index: dict[str, tuple[str, str]] = {}
        for task in tasks:
            turns = [turn for turn in _user_turns(task.input_messages) if turn]
            if turns:
                index[task.task_id] = (turns[0], _case_key(task, turns))
        return index

    @public
    def metrics(self, run: Run | str) -> list[RunMetric]:
        run_id = run.run_id if isinstance(run, Run) else run
        return RunMetric.list_from_api(self._http.get(f"{EVALS}/runs/{run_id}/metrics"))

    @public
    def trend(self, deployment_id: int, limit: int = 20) -> list[RunMetric]:
        """Run-scope metrics across a deployment's recent runs."""
        return RunMetric.list_from_api(
            self._http.get(
                f"{EVALS}/runs/metrics", deploymentId=deployment_id, limit=limit
            )
        )

    @public
    def review_trial(
        self,
        run: Run | str,
        trial: Trial | str,
        *,
        passed: bool,
        score: float | None = None,
        reason: str = "",
        task_id: str | None = None,
        evaluator: str | None = None,
    ) -> None:
        """A person's verdict on a trial: about one judge (``evaluator``), or the trial as a whole.

        Per judge is how a suite with several judges is calibrated: saying the hallucination
        judge was wrong about a trial says nothing about the helpfulness judge.
        """
        run_id = run.run_id if isinstance(run, Run) else run
        trial_id = trial.trial_id if isinstance(trial, Trial) else trial
        if task_id is None and isinstance(trial, Trial):
            task_id = trial.task_id
        body: dict[str, Any] = {
            "taskId": task_id,
            "passed": passed,
            "score": score,
            "reason": reason,
        }
        if evaluator:
            body["evaluatorName"] = evaluator
        # The trial id is `run/task/version/index` -- four segments, not one, so
        # it travels as a parameter. Interpolated into the path it did not match
        # the route at all and every review 404'd.
        self._http.post(f"{EVALS}/runs/{run_id}/trials/review", body, trialId=trial_id)

    @public
    def agent_status(self, run: Run) -> str:
        """The run's deployment status when it is not serving, else ``""``.

        A run against a stopped deployment sits at ``RUNNING`` and looks exactly
        like one that is working: the runner waits up to five minutes for the
        deployment to answer before failing, because a canary fired by an update
        is a run whose deployment is still coming up. This is how a caller tells
        the two apart without waiting.

        ``Idle`` is not down: a scaled-to-zero deployment wakes on the runner's
        first request, the same way it wakes for a user.
        """
        if run.deployment_id is None:
            return ""
        try:
            serving = self._http.get(f"/serving/{run.deployment_id}") or {}
        except Exception:  # noqa: BLE001 - a status we cannot read is not a failure
            return ""
        status = str(serving.get("status") or "")
        return "" if status in ("Running", "Idle") else status

    @public
    def wait(
        self, run: Run | str, *, timeout_s: float = 1800, poll_s: float = 5
    ) -> Run:
        """Poll until the run finishes. Raises AgentServingError on timeout; returns the final row.

        Says once, as soon as it is true, that the run is waiting on a
        deployment that is not serving -- otherwise the only sign is a wait that
        ends in "the deployment did not answer".
        """
        run_id = run.run_id if isinstance(run, Run) else run
        deadline = time.monotonic() + timeout_s
        waiting_on = ""
        asked = False
        while True:
            current = self.get(run_id)
            if current.finished:
                return current
            over = time.monotonic() >= deadline
            # Once, and again at the deadline -- the state that matters is the
            # one at the start (a run fired at a stopped deployment) and the one
            # at the end (a deployment that went down during the wait). Asking
            # every poll would be a serving request every five seconds for an
            # answer that rarely changes.
            if not asked or over:
                was = waiting_on
                waiting_on = self.agent_status(current)
                if waiting_on and waiting_on != was:
                    log.warning(
                        "run %s is %s, waiting for deployment %s, which is %s",
                        run_id,
                        current.status.lower(),
                        current.deployment_id,
                        waiting_on,
                    )
                asked = True
            if over:
                raise AgentServingError(
                    f"run {run_id} still {current.status} after {timeout_s:.0f}s"
                    + (
                        f"; deployment {current.deployment_id} is {waiting_on}"
                        if waiting_on
                        else ""
                    )
                )
            time.sleep(poll_s)


def _case_keys(
    by_task: dict[str, list[Trial]], asked: dict[str, str]
) -> dict[str, str]:
    """What identifies each task as a *case*, across versions of its suite.

    The conversation it scripts, when that was read; its id otherwise. Two
    versions of one suite hold two rows for the same case -- copying mints a new
    id -- so an id is the identity of a row and the scripted turns are the
    identity of the case.
    """
    return {
        task_id: (asked.get(task_id) or "").strip() or task_id for task_id in by_task
    }


def _by_task(trials: Sequence[Trial]) -> dict[str, list[Trial]]:
    grouped: dict[str, list[Trial]] = {}
    for trial in trials:
        grouped.setdefault(trial.task_id, []).append(trial)
    return grouped


def _context_text(context: dict[str, Any]) -> str:
    """A request context as the API keeps it: JSON text, and empty for none."""
    if not isinstance(context, dict):
        raise TypeError("context must be a dict")
    return json.dumps(context) if context else ""


def _user_turns(input_messages: str | None) -> list[str]:
    """Every user turn a task scripts, in order."""
    if not input_messages:
        return []
    try:
        messages = json.loads(input_messages)
    except (TypeError, ValueError):
        messages = None
    if not isinstance(messages, list):
        # A plain prompt, which the backend and the runner both take as one
        # user turn. Read as no turns at all, every such task was the same
        # empty case: "how many red bars?" and "how many blue bars?" were one.
        text = str(input_messages).strip()
        return [text] if text else []
    return [
        str(message.get("content") or "").strip()
        for message in messages
        if isinstance(message, dict) and message.get("role") == "user"
    ]


def _first_user_turn(input_messages: str | None) -> str:
    """What the task asks, from the messages it scripts.

    The first user turn, which is what names a case in one line. A task that
    scripts a conversation has more; the rest are in the run detail.
    """
    turns = [turn for turn in _user_turns(input_messages) if turn]
    return turns[0] if turns else ""


class Jobs:
    """The per-deployment jobs: the evaluation job and the failure-analysis job."""

    def __init__(self, client: AgentServing):
        self._client = client
        self._http = client.http

    # ── evaluation job ─────────────────────────────────────────────────────

    @public
    def eval_job(self, deployment_id: int) -> EvalJob:
        """The deployment's evaluation job, or what creating one would look like (``exists`` says which)."""
        return EvalJob.from_api(
            self._http.get(f"{EVALS}/runner-job", deploymentId=deployment_id)
        )

    @public
    def eval_jobs(self, deployment_id: int) -> list[EvalJob]:
        return EvalJob.list_from_api(
            self._http.get(f"{EVALS}/eval-jobs", deploymentId=deployment_id)
        )

    @public
    def ensure_eval_job(
        self,
        deployment_id: int,
        *,
        name: str | None = None,
        suites: Sequence[Suite | str] = (),
        evaluators: Sequence[EvaluatorTemplate | str] = (),
        monitor: bool | None = None,
        suites_on_schedule: bool | None = None,
        sample_ceiling: int | None = None,
        sample_strategy: str | None = None,
        shared_sample: bool | None = None,
        parallel_runs: int | None = None,
        trial_timeout_s: int | None = None,
        analyse_failures: bool | None = None,
        analysis_budget_calls: int | None = None,
        judge_provider: str | None = None,
        judge_model: str | None = None,
        judge_base_url: str | None = None,
        judge_api_key_env: str | None = None,
        llm: dict[str, str] | None = None,
        environment_name: str | None = None,
        cores: int | None = None,
        memory: int | None = None,
        gpus: int | None = None,
    ) -> EvalJob:
        """The deployment's evaluation job, created if it has none.

        One per deployment, whatever name is asked for, since what used to be a second job
        is this one's suites, its monitors and its schedule. An existing job is configured
        with whatever this call passes and left alone in every other respect, so naming the
        deployment and nothing else returns it unchanged. It runs one execution at a time --
        a run asked for while one is going is queued -- unless ``parallel_runs`` says
        otherwise.

        ``trial_timeout_s`` is how long one turn of a trial may take before it is recorded
        as TIMEOUT: ten minutes when unset. Raise it for an agent whose turn runs for longer,
        such as an analyst pipeline with web search.

        ``analyse_failures`` is on for a new job: a run that breaks something has it
        explained, by the deployment's analysis job, which this creates alongside. A failure
        nobody explains is one somebody reads twice. Pass False for a deployment that should
        not spend model calls on it. Left unsaid it is not sent at all, so calling this on a
        job where somebody turned analysis off does not quietly turn it back on. The provider is guessed from the agent's framework when
        ``judge_provider`` names none -- an agent on the OpenAI Agents SDK has an OpenAI key
        in its environment, one on the Claude SDK an Anthropic one.

        ``judge_base_url`` is where the judge's API is when not the provider's own.
        It is refused without ``judge_provider``, which says what protocol it speaks.
        The ``custom`` provider, any OpenAI-compatible endpoint such as a model served on
        the cluster, has no address and no default model of its own, so the job is refused
        without ``judge_base_url`` and ``judge_model``.
        ``judge_api_key_env`` names the environment variable holding the key when it is
        not the provider's own; a ``custom`` judge that names none is called without a key.

        The ``hopsworks`` provider is the project's LLM gateway: the deployments and the
        providers a cluster admin or a Data Owner gave the project.
        It needs no key, address or ``judge_model``.
        It grades with the job's ``llm``, a model of the gateway as
        ``{"source": "PROJECT" | "SHARED" | "EXTERNAL", "id": ...}`` taken from
        ``project.get_model_serving().get_llm_models()``, and with the project's default
        model when ``llm`` is left out.
        The job is refused when the gateway is not available to the project.
        """
        body = {
            "name": name,
            "suites": [
                f"{s.suite_id}:{s.version}" if isinstance(s, Suite) else s
                for s in suites
            ]
            or None,
            "evaluators": [
                e.template_id if isinstance(e, EvaluatorTemplate) else e
                for e in evaluators
            ]
            or None,
            "monitor": monitor,
            "suitesOnSchedule": suites_on_schedule,
            "sampleCeiling": sample_ceiling,
            "sampleStrategy": sample_strategy,
            "sharedSample": shared_sample,
            "parallelRuns": parallel_runs,
            "trialTimeoutS": trial_timeout_s,
            "analyseFailures": analyse_failures,
            "analysisBudgetCalls": analysis_budget_calls,
            "judgeProvider": judge_provider,
            "judgeModel": judge_model,
            "judgeBaseUrl": judge_base_url,
            "judgeApiKeyEnv": judge_api_key_env,
            "llm": llm,
            "environmentName": environment_name,
            "cores": cores,
            "memory": memory,
            "gpus": gpus,
        }
        return EvalJob.from_api(
            self._http.post(
                f"{EVALS}/runner-job",
                {k: v for k, v in body.items() if v is not None},
                deploymentId=deployment_id,
            )
        )

    @public
    def update_eval_job(
        self,
        name: str,
        *,
        suites: Sequence[Suite | str] | None = None,
        evaluators: Sequence[EvaluatorTemplate | str] | None = None,
        monitor: bool | None = None,
        suites_on_schedule: bool | None = None,
        sample_ceiling: int | None = None,
        sample_strategy: str | None = None,
        shared_sample: bool | None = None,
        parallel_runs: int | None = None,
        trial_timeout_s: int | None = None,
        analyse_failures: bool | None = None,
        analysis_budget_calls: int | None = None,
        judge_provider: str | None = None,
        judge_model: str | None = None,
        judge_base_url: str | None = None,
        judge_api_key_env: str | None = None,
        llm: dict[str, str] | None = None,
        environment_name: str | None = None,
        cores: int | None = None,
        memory: int | None = None,
    ) -> EvalJob:
        """Change what the evaluation job is configured with.

        Only what is passed is changed; an empty list clears a list, and an empty string
        clears a judge setting.
        Changing ``judge_provider`` drops the ``judge_model``, ``judge_base_url`` and
        ``judge_api_key_env`` of the old provider unless the same call sets them.
        Changing ``judge_base_url`` to another host drops ``judge_api_key_env`` unless the
        same call sets it, since the variable names the old host's credential.
        ``llm`` is the model of the project's LLM gateway the job is given, which the
        ``hopsworks`` judge provider grades with; ``{"source": "DEFAULT"}`` puts the job
        back on the project's default model.
        """
        body: dict[str, Any] = {}
        if suites is not None:
            body["suites"] = [
                f"{s.suite_id}:{s.version}" if isinstance(s, Suite) else s
                for s in suites
            ]
        if evaluators is not None:
            body["evaluators"] = [
                e.template_id if isinstance(e, EvaluatorTemplate) else e
                for e in evaluators
            ]
        for key, value in (
            ("monitor", monitor),
            ("suitesOnSchedule", suites_on_schedule),
            ("sampleCeiling", sample_ceiling),
            ("sampleStrategy", sample_strategy),
            ("sharedSample", shared_sample),
            ("parallelRuns", parallel_runs),
            ("trialTimeoutS", trial_timeout_s),
            ("analyseFailures", analyse_failures),
            ("analysisBudgetCalls", analysis_budget_calls),
            ("judgeProvider", judge_provider),
            ("judgeModel", judge_model),
            ("judgeBaseUrl", judge_base_url),
            ("judgeApiKeyEnv", judge_api_key_env),
            ("llm", llm),
            ("environmentName", environment_name),
            ("cores", cores),
            ("memory", memory),
        ):
            if value is not None:
                body[key] = value
        return EvalJob.from_api(self._http.put(f"{EVALS}/eval-jobs/{name}", body))

    @public
    def delete_eval_job(self, name: str) -> None:
        self._http.delete(f"{EVALS}/eval-jobs/{name}")

    @public
    def run_eval_job(
        self,
        name: str,
        *,
        since: Any = None,
        until: Any = None,
        sample: int | None = None,
        strategy: str | None = None,
    ) -> list[Run]:
        """Run everything the job is configured with, now. One run per suite, plus the monitor.

        ``since``, ``until``, ``sample`` and ``strategy`` apply to this execution's monitors
        only -- a window to try an evaluator out on, without changing what every scheduled fire
        does. Left out, the monitor grades what arrived since the last successful sample with the
        job's own ceiling and strategy.
        """
        return self._client._bind_all(
            Run.list_from_api(
                self._http.post(
                    f"{EVALS}/eval-jobs/{name}/run",
                    **{"from": epoch_ms(since), "to": epoch_ms(until)},
                    sample=sample,
                    strategy=strategy,
                )
            )
        )

    # ── failure analysis job ───────────────────────────────────────────────

    @public
    def review_jobs(self, deployment_id: int) -> list[ReviewJob]:
        return self._client._bind_all(
            ReviewJob.list_from_api(
                self._http.get(f"{EVALS}/review-jobs", deploymentId=deployment_id)
            )
        )

    @public
    def review_job(self, deployment_id: int) -> ReviewJob | None:
        jobs = self.review_jobs(deployment_id)
        return jobs[0] if jobs else None

    @public
    def review_job_defaults(self, deployment_id: int) -> ReviewJob:
        return ReviewJob.from_api(
            self._http.get(f"{EVALS}/review-jobs/defaults", deploymentId=deployment_id)
        )

    @public
    def ensure_review_job(self, deployment_id: int, **settings: Any) -> ReviewJob:
        """Create the deployment's failure-analysis job unless it exists.

        Settings use the model's field names: ``provider``, ``model``, ``reasoning_effort``,
        ``api_key_env``, ``base_url``, ``headers`` (a dict), ``budget_calls``, ``context_turns``,
        ``sources`` (a list or comma-separated text), ``read_source_code``, ``auto_promote`` and its
        thresholds, plus ``name``, ``environment_name``, ``cores``, ``memory``.

        With the provider ``hopsworks`` the analysis reads with the project's LLM gateway: no key,
        address or ``model`` is needed, and ``llm`` picks the gateway model as
        ``{"source": ..., "id": ...}``, the project's default model when left out.
        """
        return self._client._bind(
            ReviewJob.from_api(
                self._http.post(
                    f"{EVALS}/review-jobs",
                    _review_body(settings),
                    deploymentId=deployment_id,
                )
            )
        )

    @public
    def update_review_job(self, job: ReviewJob | str, **settings: Any) -> ReviewJob:
        name = job.name if isinstance(job, ReviewJob) else job
        return self._client._bind(
            ReviewJob.from_api(
                self._http.put(f"{EVALS}/review-jobs/{name}", _review_body(settings))
            )
        )

    @public
    def delete_review_job(self, job: ReviewJob | str) -> None:
        name = job.name if isinstance(job, ReviewJob) else job
        self._http.delete(f"{EVALS}/review-jobs/{name}")

    @public
    def analyse(
        self,
        job: ReviewJob | str,
        *,
        since: Any = None,
        until: Any = None,
        trace_id: str | None = None,
    ) -> Run:
        """Run the analysis now: since the last run by default, or over a window, or on one trace."""
        name = job.name if isinstance(job, ReviewJob) else job
        return self._client._bind(
            Run.from_api(
                self._http.post(
                    f"{EVALS}/review-jobs/{name}/run",
                    **{"from": epoch_ms(since), "to": epoch_ms(until)},
                    traceId=trace_id,
                )
            )
        )

    # ── regressions ────────────────────────────────────────────────────────

    @public
    def regressions(self, deployment_id: int) -> RegressionSuite:
        """The deployment's standing regression suite, whether or not it exists yet."""
        return RegressionSuite.from_api(
            self._http.get(f"{EVALS}/regressions", deploymentId=deployment_id)
        )

    @public
    def run_regressions(self, deployment_id: int, n_trials: int | None = None) -> Run:
        """Publish the draft regressions, if any, and run them against the deployment.

        ``n_trials`` tries each task several times, pass^k: every trial must pass. A
        failure promoted from feedback is often one that happens some of the time, and
        one trial of it passes as often as not.
        """
        return self._client._bind(
            Run.from_api(
                self._http.post(
                    f"{EVALS}/regressions/run",
                    deploymentId=deployment_id,
                    nTrials=n_trials,
                )
            )
        )


def _review_body(settings: dict[str, Any]) -> dict[str, Any]:
    body: dict[str, Any] = {}
    for key, value in settings.items():
        if value is None:
            continue
        if key == "sources" and not isinstance(value, str):
            value = ",".join(value)
        if key == "headers" and not isinstance(value, str):
            value = json.dumps(dict(value))
        body[
            "".join(p.capitalize() if i else p for i, p in enumerate(key.split("_")))
        ] = value
    return body


def _case_key(task: Task, turns: list[str]) -> str:
    """What makes a task the case it is: what it asks, and as whom.

    The subject and the request context are part of a task's identity, as they
    are in the backend's case digest: the same question asked as two people is
    two cases. Keyed on the turns alone, two subjects asking the same question
    overwrote each other's results, so one newly failing task beside a passing
    one compared as a single unchanged case.
    """
    key = "\n\u241f".join(turns)
    if task.subject:
        key += "\n\u241esubject:" + task.subject
    context = task.request_context
    if context:
        key += "\n\u241econtext:" + json.dumps(context, sort_keys=True)
    attached = _attachment_identity(task.attachments)
    if attached:
        # The same question about two pictures is two cases. Left out for a
        # task that attaches nothing, so its key is what it always was.
        key += "\n\u241eattachments:" + attached
    return key


def _inside(root: Path, attachment: str | Path) -> str:
    """An attachment's path under ``root``, refused when it would leave it."""
    given = Path(attachment)
    resolved = (root / given).resolve()
    if given.is_absolute() or not resolved.is_relative_to(root):
        raise ValueError(
            f"attachment {str(attachment)!r} is outside {root}: a row attaches files "
            "by a path relative to base_dir, and may not leave it"
        )
    return str(resolved)


def _attachment_identity(attachments: Iterable[dict[str, Any]] | None) -> str:
    """What a task's attachments are, in one line: each one's name, type and content digest.

    In the order they are attached, and with the media type, because a run
    sends them in that order and the type decides how each is sent: "which
    picture is first?" about the same two pictures swapped is another case,
    and so is a picture sent as a file. Mirrors the backend's case digest.
    The digest is the backend's ``sha256`` of the bytes; an attachment listed
    without one (stored before digests were kept) is told apart by its size.
    """
    return "|".join(
        f"{a.get('name')}:{a.get('mimeType') or _DEFAULT_MEDIA_TYPE}:"
        f"{a.get('sha256') or a.get('size') or ''}"
        for a in attachments or []
        if isinstance(a, dict)
    )


#: What the backend records for an attachment sent without a media type.
_DEFAULT_MEDIA_TYPE = "application/octet-stream"


def _row_case_key(row: dict[str, Any], attached: Sequence[str]) -> str:
    """The case an import row would become, by the key its task would have.

    The same identity as a task already in the suite has -- its user turns, who
    asks, the context, and what is attached -- so a row is matched to a held
    task by what it is rather than by how its JSON happens to be spelled.
    """
    context = row.get("context")
    task = Task(
        task_id="",
        subject=str(row.get("subject") or ""),
        # the JSON text the API keeps, whichever way the row spelled it
        context=context if isinstance(context, str) else json.dumps(context or {}),
        attachments=[
            {
                "name": Path(a).name,
                "mimeType": mimetypes.guess_type(Path(a).name)[0],
                "sha256": hashlib.sha256(Path(a).read_bytes()).hexdigest(),
            }
            for a in attached
        ],
    )
    return _case_key(task, [t for t in _user_turns(row.get("inputMessages")) if t])
