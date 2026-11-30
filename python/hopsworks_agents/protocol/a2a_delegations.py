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
from typing import Any

from .a2a_store import _serving_id


_logger = logging.getLogger(__name__)

#: The table, in the project's online database. Created by the platform.
DELEGATIONS_TABLE = "agent_a2a_delegations"
#: How many records a process keeps when there is no database, oldest dropped first.
PROCESS_LIMIT = 10_000
#: How long a record is kept after it last changed, in days: by then the turn
#: that made it ended one way or another, and nothing replays it.
RETENTION_DAYS = 7


def _digest(*parts: str) -> str:
    """One fixed-width key from parts of any length: a primary key NDB can index."""
    joined = "\x1f".join(parts)
    return hashlib.sha256(joined.encode()).hexdigest()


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
    #: Which of the turn's calls: the same on every run of the turn.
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

    @property
    def _id(self) -> str:
        return _digest(self.owner, self.outer, self.call)

    @property
    def _outer_id(self) -> str:
        return _digest(self.owner, self.outer)


class _ProcessDelegations:
    """The records of a process that has no database: per replica, gone with it."""

    durable = False

    def __init__(self, limit: int = PROCESS_LIMIT):
        self._limit = limit
        self._records: OrderedDict[str, _Delegation] = OrderedDict()

    async def _get(self, owner: str, outer: str, call: str) -> _Delegation | None:
        return self._records.get(_digest(owner, outer, call))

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

    async def _forget(self, record: _Delegation) -> None:
        self._records.pop(record._id, None)

    async def _clear(self, owner: str, outer: str) -> None:
        outer_id = _digest(owner, outer)
        for key in [k for k, r in self._records.items() if r._outer_id == outer_id]:
            del self._records[key]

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
            Column("remote_task_id", String(255), nullable=False),
            Column("remote_context_id", String(255), nullable=False),
            Column("state", String(32), nullable=False),
            Column("token_hash", String(64), nullable=True),
            Column("updated_at", DateTime, nullable=False),
            Index(f"idx_{DELEGATIONS_TABLE}_outer", "outer_id"),
            Index(f"idx_{DELEGATIONS_TABLE}_token", "token_hash"),
            Index(f"idx_{DELEGATIONS_TABLE}_updated", "deployment_id", "updated_at"),
        )

    async def _ensure(self) -> None:
        if self._ready:
            return
        if self._create_table:
            async with self._engine.begin() as conn:
                await conn.run_sync(self._metadata.create_all)
        self._ready = True

    async def _exists(self) -> bool:
        """Whether the table is there: a platform older than the client side of A2A has none."""
        from sqlalchemy import select  # noqa: PLC0415

        try:
            await self._ensure()
            async with self._engine.connect() as conn:
                await conn.execute(select(self.table.c.id).limit(1))
        except Exception:  # noqa: BLE001 -- said by the caller
            _logger.debug("the A2A delegation table could not be read", exc_info=True)
            return False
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
        )

    async def _get(self, owner: str, outer: str, call: str) -> _Delegation | None:
        from sqlalchemy import select  # noqa: PLC0415

        await self._ensure()
        async with self._engine.connect() as conn:
            row = (
                await conn.execute(
                    select(self.table).where(
                        self.table.c.id == _digest(owner, outer, call)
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
                    owner=record.owner,
                    outer_key=record.outer[:512],
                    call_key=record.call[:512],
                    asked=record.asked,
                    remote_name=record.remote_name[:255],
                    remote_url=record.remote_url[:1024],
                    remote_task_id=record.task_id,
                    remote_context_id=record.context_id,
                    state=record.state,
                    token_hash=record.token_hash,
                    updated_at=func.now(),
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

    async def _forget(self, record: _Delegation) -> None:
        from sqlalchemy import delete  # noqa: PLC0415

        async with self._engine.begin() as conn:
            await conn.execute(delete(self.table).where(self.table.c.id == record._id))

    async def _clear(self, owner: str, outer: str) -> None:
        from sqlalchemy import delete  # noqa: PLC0415

        await self._ensure()
        async with self._engine.begin() as conn:
            await conn.execute(
                delete(self.table).where(self.table.c.outer_id == _digest(owner, outer))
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
        """Drop this deployment's records nothing has touched for the retention; how many went."""
        from datetime import datetime, timedelta, timezone  # noqa: PLC0415

        from sqlalchemy import delete  # noqa: PLC0415

        await self._ensure()
        table = self.table
        # the rows carry the database's clock, read back here as naive UTC
        before = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
            days=RETENTION_DAYS
        )
        async with self._engine.begin() as conn:
            result = await conn.execute(
                delete(table).where(
                    table.c.deployment_id == _serving_id(),
                    table.c.updated_at < before,
                )
            )
        return int(result.rowcount or 0)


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
