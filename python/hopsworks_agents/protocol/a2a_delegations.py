#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
"""What an agent asked of other agents, kept so a turn run again asks nothing twice.

A handler that calls another agent (``remote_agent``) opens a task there.
The handler can run more than once for one turn: ``ctx.interrupt`` replays it
from the start when the person answers, and a lost task of an idempotent agent
is run again.
Each run would open another task on the remote agent, and a remote agent that
acts (books, pays, writes) would act again.

So every task a turn opens elsewhere is recorded, under the turn and the call
that opened it, before the handler sees the task; a later run of the same turn
finds the record and follows the task that exists.
The records are in the project's online database when the agent keeps its
tasks there, shared by every replica, and in the process otherwise.

The same record holds the hash of the token the remote agent sends back with
its push notifications, so the notification route recognises a notification on
whichever replica it lands.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections import OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any

from . import pending as _pending
from .a2a_store import _serving_id


_logger = logging.getLogger(__name__)

#: The table, in the project's online database. Created by the platform.
DELEGATIONS_TABLE = "agent_a2a_delegations"
#: How many records a process keeps when there is no database, oldest dropped first.
PROCESS_LIMIT = 10_000
#: How long a record is kept after it last changed, when nothing says longer: as
#: long as a question nobody answers keeps its turn resumable, so a turn that
#: can still run again still finds what it asked.
#: A turn that pauses on a question with a later expiry keeps its records
#: until then (``_keep``).
RETENTION = _pending.RETENTION + _pending.EXPIRED_GRACE
#: How much of a request's words a record keeps, for a model to recognise the request by.
REQUEST_CHARS = 300
#: The state of a record whose call was answered with a message, kept in ``reply``.
REPLIED = "MESSAGE"
#: The state of a record whose call was answered with a message too large to keep.
REPLIED_UNKEPT = "MESSAGE_UNKEPT"
#: The largest reply a record keeps, in characters of JSON.
REPLY_CHARS = 1_000_000


def _digest(*parts: str) -> str:
    """One fixed-width key from parts of any length: a primary key NDB can index."""
    joined = "\x1f".join(parts)
    return hashlib.sha256(joined.encode()).hexdigest()


#: The widths of the columns a record is found by or follows a task by.
OWNER_CHARS = 255
OUTER_CHARS = 512
MESSAGE_ID_CHARS = 255
CONTEXT_ID_CHARS = 255
TASK_ID_CHARS = 512


def _fit(value: str, width: int) -> str:
    """A value as it is kept in a column of a width: itself when it fits, its digest otherwise.

    Never cut short: a record is found again by digests of these values, and
    a value read back shorter than it was written would name another record.
    Fitting a fitted value changes nothing.
    """
    if len(value) <= width:
        return value
    return "sha256:" + hashlib.sha256(value.encode()).hexdigest()


def _record_id(owner: str, outer: str, call: str) -> str:
    return _digest(_fit(owner, OWNER_CHARS), _fit(outer, OUTER_CHARS), call)


def _turn_id(owner: str, outer: str) -> str:
    return _digest(_fit(owner, OWNER_CHARS), _fit(outer, OUTER_CHARS))


def _token_hash(token: str) -> str:
    """What is kept of a notification token: enough to recognise it, not to forge it."""
    return hashlib.sha256(token.encode()).hexdigest()


@dataclass(frozen=True)
class _Delegation:
    """One task a turn opened on another agent."""

    #: Whose turn it is: the deployment, or one caller of it in a private agent.
    owner: str
    #: The turn that asked: a task over A2A, the conversation otherwise.
    outer: str
    #: Which of the turn's calls: the same on every run of the turn. Short
    #: whatever the agent's URL and the author's key are (``a2a_client._call_key``).
    call: str
    #: A digest of what was sent, so a call that changed is not taken for this one.
    asked: str
    #: The remote agent, by its card's name and the URL it was called at: task ids are unique per agent only.
    remote_name: str
    remote_url: str
    task_id: str
    context_id: str
    state: str
    #: The hash of the token the remote agent's notifications carry, when it was asked for them.
    token_hash: str | None = None
    #: The id of the message that opened the task: the same when it is sent
    #: again, and what a task is recognised by when its id never came back.
    message_id: str = ""
    #: The start of the request in words, for a model's tool call to be recognised by.
    request: str = ""
    #: The remote agent's answer, as JSON, when it replied with a message and
    #: opened no task: there is nothing on the remote agent to read it from again.
    reply: str = ""

    @property
    def _sent(self) -> bool:
        """Whether the remote task's id is known; before that, the record is only the intent to open one."""
        return bool(self.task_id)

    @property
    def _id(self) -> str:
        return _record_id(self.owner, self.outer, self.call)

    @property
    def _outer_id(self) -> str:
        return _turn_id(self.owner, self.outer)


class _ProcessDelegations:
    """The records of a process that has no database: per replica, gone with it."""

    durable = False

    def __init__(self, limit: int = PROCESS_LIMIT):
        self._limit = limit
        self._records: OrderedDict[str, _Delegation] = OrderedDict()

    async def _get(self, owner: str, outer: str, call: str) -> _Delegation | None:
        return self._records.get(_record_id(owner, outer, call))

    async def _put(self, record: _Delegation) -> None:
        self._records[record._id] = record
        self._records.move_to_end(record._id)
        while len(self._records) > self._limit:
            self._records.popitem(last=False)

    async def _set_state(self, record: _Delegation, state: str) -> _Delegation:
        changed = replace(record, state=state)
        if record._id in self._records:
            self._records[record._id] = changed
        return changed

    async def _exists(self) -> bool:
        return True

    async def _forget(self, record: _Delegation) -> None:
        self._records.pop(record._id, None)

    async def _clear(self, owner: str, outer: str) -> None:
        outer_id = _turn_id(owner, outer)
        for key in [k for k, r in self._records.items() if r._outer_id == outer_id]:
            del self._records[key]

    async def _list(self, owner: str, outer: str) -> list[_Delegation]:
        outer_id = _turn_id(owner, outer)
        return [r for r in self._records.values() if r._outer_id == outer_id]

    async def _keep(self, owner: str, outer: str, until: datetime) -> None:
        """Nothing to do: a process's records go by count, not by age."""

    async def _token_known(self, token_hash: str) -> bool:
        return any(r.token_hash == token_hash for r in self._records.values())

    async def _expire(self) -> int:
        return 0


class _StoredDelegations:
    """The records in the project's online database, shared by every replica."""

    durable = True

    def __init__(self, engine: Any, create_table: bool):
        from sqlalchemy import (  # noqa: PLC0415
            Column,
            DateTime,
            Index,
            MetaData,
            String,
            Table,
            Text,
        )

        self._engine = engine
        self._create_table = create_table
        self._ready = False
        self._metadata = MetaData()
        self.table = Table(
            DELEGATIONS_TABLE,
            self._metadata,
            Column("id", String(64), primary_key=True),
            Column("outer_id", String(64), nullable=False),
            Column("deployment_id", String(64), nullable=False),
            Column("owner", String(255), nullable=False),
            Column("outer_key", String(512), nullable=False),
            Column("call_key", String(512), nullable=False),
            Column("asked", String(64), nullable=False),
            Column("remote_name", String(255), nullable=False),
            Column("remote_url", String(1024), nullable=False),
            Column("remote_task_id", String(TASK_ID_CHARS), nullable=False),
            Column("remote_context_id", String(CONTEXT_ID_CHARS), nullable=False),
            Column("state", String(32), nullable=False),
            Column("token_hash", String(64), nullable=True),
            Column("message_id", String(MESSAGE_ID_CHARS), nullable=False),
            Column("request", String(REQUEST_CHARS), nullable=False),
            Column("reply", Text, nullable=True),
            Column("updated_at", DateTime, nullable=False),
            Column("expires_at", DateTime, nullable=False),
            Index(f"idx_{DELEGATIONS_TABLE}_outer", "outer_id"),
            Index(f"idx_{DELEGATIONS_TABLE}_token", "token_hash"),
            Index(f"idx_{DELEGATIONS_TABLE}_expires", "deployment_id", "expires_at"),
        )

    async def _ensure(self) -> None:
        if self._ready:
            return
        if self._create_table:
            async with self._engine.begin() as conn:
                await conn.run_sync(self._metadata.create_all)
        self._ready = True

    async def _exists(self) -> bool:
        """Whether the table is there, as this SDK writes it: a platform older than the client side of A2A has none.

        Raises:
            Exception: The database could not be asked, which says nothing
                about the table: the caller asks again.
        """
        from sqlalchemy import select  # noqa: PLC0415

        try:
            await self._ensure()
            async with self._engine.connect() as conn:
                # every column, so a table of another shape is not taken for this one
                await conn.execute(select(self.table).limit(1))
        except Exception as err:
            if _no_such_table(err):
                _logger.debug("the A2A delegation table is not there", exc_info=True)
                return False
            raise
        return True

    @staticmethod
    def _of(row: Any) -> _Delegation:
        return _Delegation(
            owner=str(row.owner),
            outer=str(row.outer_key),
            call=str(row.call_key),
            asked=str(row.asked),
            remote_name=str(row.remote_name),
            remote_url=str(row.remote_url),
            task_id=str(row.remote_task_id),
            context_id=str(row.remote_context_id),
            state=str(row.state),
            token_hash=str(row.token_hash) if row.token_hash else None,
            message_id=str(row.message_id or ""),
            request=str(row.request or ""),
            reply=str(row.reply or ""),
        )

    async def _get(self, owner: str, outer: str, call: str) -> _Delegation | None:
        from sqlalchemy import select  # noqa: PLC0415

        await self._ensure()
        async with self._engine.connect() as conn:
            row = (
                await conn.execute(
                    select(self.table).where(
                        self.table.c.id == _record_id(owner, outer, call)
                    )
                )
            ).first()
        return self._of(row) if row is not None else None

    async def _put(self, record: _Delegation) -> None:
        """File the record, in place of whatever the call had before."""
        from sqlalchemy import delete, func, insert  # noqa: PLC0415

        await self._ensure()
        table = self.table
        async with self._engine.begin() as conn:
            await conn.execute(delete(table).where(table.c.id == record._id))
            await conn.execute(
                insert(table).values(
                    id=record._id,
                    outer_id=record._outer_id,
                    deployment_id=_serving_id(),
                    # found by their digests, so kept whole or as a digest
                    owner=_fit(record.owner, OWNER_CHARS),
                    outer_key=_fit(record.outer, OUTER_CHARS),
                    call_key=record.call,
                    asked=record.asked,
                    remote_name=record.remote_name[:255],
                    remote_url=record.remote_url[:1024],
                    remote_task_id=record.task_id,
                    remote_context_id=record.context_id,
                    state=record.state,
                    token_hash=record.token_hash,
                    message_id=record.message_id,
                    request=record.request[:REQUEST_CHARS],
                    reply=record.reply or None,
                    updated_at=func.now(),
                    expires_at=_now() + RETENTION,
                )
            )

    async def _set_state(self, record: _Delegation, state: str) -> _Delegation:
        from sqlalchemy import func, update  # noqa: PLC0415

        table = self.table
        async with self._engine.begin() as conn:
            await conn.execute(
                update(table)
                .where(table.c.id == record._id)
                .values(state=state, updated_at=func.now())
            )
        return replace(record, state=state)

    async def _list(self, owner: str, outer: str) -> list[_Delegation]:
        from sqlalchemy import select  # noqa: PLC0415

        await self._ensure()
        async with self._engine.connect() as conn:
            rows = (
                await conn.execute(
                    select(self.table).where(
                        self.table.c.outer_id == _turn_id(owner, outer)
                    )
                )
            ).all()
        return [self._of(row) for row in rows]

    async def _keep(self, owner: str, outer: str, until: datetime) -> None:
        """Keep a turn's records at least until an instant: the turn can run again until then."""
        from sqlalchemy import update  # noqa: PLC0415

        await self._ensure()
        table = self.table
        until = until.astimezone(timezone.utc).replace(tzinfo=None)
        async with self._engine.begin() as conn:
            await conn.execute(
                update(table)
                .where(
                    table.c.outer_id == _turn_id(owner, outer),
                    table.c.expires_at < until,
                )
                .values(expires_at=until)
            )

    async def _forget(self, record: _Delegation) -> None:
        from sqlalchemy import delete  # noqa: PLC0415

        async with self._engine.begin() as conn:
            await conn.execute(delete(self.table).where(self.table.c.id == record._id))

    async def _clear(self, owner: str, outer: str) -> None:
        from sqlalchemy import delete  # noqa: PLC0415

        await self._ensure()
        async with self._engine.begin() as conn:
            await conn.execute(
                delete(self.table).where(
                    self.table.c.outer_id == _turn_id(owner, outer)
                )
            )

    async def _token_known(self, token_hash: str) -> bool:
        from sqlalchemy import select  # noqa: PLC0415

        await self._ensure()
        table = self.table
        async with self._engine.connect() as conn:
            row = (
                await conn.execute(
                    select(table.c.id)
                    .where(
                        table.c.token_hash == token_hash,
                        table.c.deployment_id == _serving_id(),
                    )
                    .limit(1)
                )
            ).first()
        return row is not None

    async def _expire(self) -> int:
        """Drop this deployment's records whose turn can no longer run again; how many went."""
        from sqlalchemy import delete  # noqa: PLC0415

        await self._ensure()
        table = self.table
        async with self._engine.begin() as conn:
            result = await conn.execute(
                delete(table).where(
                    table.c.deployment_id == _serving_id(),
                    table.c.expires_at < _now(),
                )
            )
        return int(result.rowcount or 0)


def _now() -> datetime:
    """Now, as the rows carry it: naive UTC."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _no_such_table(err: BaseException) -> bool:
    """Whether a failed read says the table (or one of its columns) is not there, rather than that the database could not be asked."""
    seen: BaseException | None = err
    while seen is not None:
        code = seen.args[0] if seen.args else None
        # MySQL: no such table, unknown column
        if code in (1146, 1054):
            return True
        said = str(seen).lower()
        if (
            "no such table" in said
            or "no such column" in said
            or "doesn't exist" in said
            or "unknown column" in said
        ):
            return True
        seen = getattr(seen, "orig", None) or seen.__cause__
    return False


class _Wakeups:
    """Who in this process waits on which remote task, by the hash of its notification token.

    A notification says only that the remote task changed; whoever waits
    reads the task itself.
    A notification that lands on another replica wakes nobody, and the waiter
    finds out on its next poll.
    """

    def __init__(self) -> None:
        self._events: dict[str, asyncio.Event] = {}

    def _expect(self, token_hash: str) -> asyncio.Event:
        return self._events.setdefault(token_hash, asyncio.Event())

    def _done(self, token_hash: str) -> None:
        self._events.pop(token_hash, None)

    def _wake(self, token_hash: str) -> bool:
        """Wake the waiter of a token; whether anyone here waits on it."""
        event = self._events.get(token_hash)
        if event is None:
            return False
        event.set()
        return True
