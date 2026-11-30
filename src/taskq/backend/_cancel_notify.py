"""The cancel NOTIFY transport: the payload, the channels, and the bound.

One payload and channel pair, TWO writer shapes: the single-job cancel
(``PostgresBackend.write_cancel_request``) fires its own two-slot
``SELECT pg_notify($1, $2), pg_notify($3, $4)`` statement through
:func:`fire_cancel_notify`, while the bulk cancel
(``PostgresBackend.cancel_where``) and the workflow engine's run cancel
(``taskq.workflows.api._runner_exit._cancel_one_run``) fire the set-based
``NOTIFY_STATEMENT`` (``unnest``) through the same
:func:`fire_cancel_notify`. Every producer resolves its payload, channels
and transport bound from THIS module, so the three cannot drift.

The knock is transport, never authority: the row's first-class cancel
columns (or a workflow node's legacy ``metadata.cancel_phase``) are the
request, and the worker's heartbeat cancel poll remains the durable backstop when a NOTIFY is lost (a dropped listener, a
dead socket, a disabled transport). Callers therefore commit their row
write first and fire the NOTIFY afterwards, swallowing a transport failure
into a structured warning.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Final
from uuid import UUID

from taskq._json import dumps_str
from taskq.constants import events_channel, worker_channel
from taskq.obs import get_meter

if TYPE_CHECKING:
    from taskq.backend._protocol import ConnLike

__all__ = [
    "CANCEL_NOTIFY_TRANSPORT_TIMEOUT_S",
    "NOTIFY_STATEMENT",
    "cancel_notify_channels",
    "cancel_notify_payload",
    "fire_cancel_notify",
    "record_cancel_notify_sent",
]

_cancel_notify_sent_counter = get_meter().create_counter(
    name="taskq.cancel.notify_sent",
    description="Total pg_notify calls fired for running-job cancel requests.",
)

#: The client-side bound on the cancel paths' NOTIFY transport executes.
#: The NOTIFY rides after the owning write has committed — the row is the
#: request, the heartbeat poll remains authoritative for signal delivery,
#: and both call sites' swallow-and-warn already declare that a transport
#: failure must not surface to the caller. A transport that never answers
#: (a silently-dead socket: packets accepted, never delivered — seen in
#: the system-e2e leg) is the one failure shape that swallow never saw:
#: the execute hung forever and held the operator's own call past its every
#: budget. The bound converts that hang into the documented
#: swallow-and-warn, at-least-once (the missed knock costs one poll
#: interval, the same recovery the NOTIFY failure path already accepts).
#: One pg_notify round trip is single-digit milliseconds on any healthy
#: socket; 5s is two orders of margin.
CANCEL_NOTIFY_TRANSPORT_TIMEOUT_S: float = 5.0

#: The one multi-channel knock statement: unnest pairs each channel with
#: its payload, so a caller holding several targets (the bulk cancel, a
#: workflow run's several holding workers) wakes them all in one round
#: trip.
NOTIFY_STATEMENT: Final[str] = (
    "SELECT pg_notify(channel, payload) FROM unnest($1::text[], $2::text[]) AS t(channel, payload)"
)


def cancel_notify_payload(job_id: UUID, worker_id: UUID) -> str:
    """The fleet and per-worker cancel channels' payload: the ``type``
    discriminator the notify listener routes on, the job, and the worker
    the knock is aimed at."""
    return dumps_str({"type": "cancel", "job_id": str(job_id), "worker_id": str(worker_id)})


def cancel_notify_channels(schema: str, worker_id: UUID) -> list[str]:
    """The two channels one holding worker listens on: the fleet-wide
    events channel and that worker's own channel."""
    return [events_channel(schema), worker_channel(schema, str(worker_id))]


def record_cancel_notify_sent(schema: str, count: int = 1) -> None:
    """Count the ``pg_notify`` calls fired for running-job cancel requests
    (one per channel; a target knocks its fleet channel and its worker's
    own, so a one-target knock counts two). This is the
    ``taskq.cancel.notify_sent`` counter's one bump point."""
    _cancel_notify_sent_counter.add(count, {"schema": schema})


async def fire_cancel_notify(conn: ConnLike, sql: str, *params: object) -> None:
    """One NOTIFY transport execute under the transport bound. Raises
    ``TimeoutError`` past the bound — the caller's swallow-and-warn is
    the designed handler (the row is the truth; the NOTIFY is
    transport)."""
    async with asyncio.timeout(CANCEL_NOTIFY_TRANSPORT_TIMEOUT_S):
        await conn.execute(sql, *params)
