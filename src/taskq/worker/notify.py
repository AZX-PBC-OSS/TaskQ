"""NOTIFY listener loop, health-check, and reconnect.

Wires the dedicated ``deps.notify_conn`` into the per-instance subscriber
registry on ``PostgresBackend`` via asyncpg's ``add_listener``.  Runs an
in-process ``SELECT 1`` health-check with bounded exponential-backoff
reconnect so the listener survives connection loss without crashing the
worker.

Six channels are subscribed per worker (names from ``taskq.constants``,
each carrying the schema's fixed-width tag rather than the schema name):
  - ``wake_channel(schema)``: dispatchable-work wakeup (payload names the routing queue; empty means wake everything)
  - ``events_channel(schema)``: fleet-wide worker events with JSON payload
    ``{"type": "<event>", ...}``
  - ``worker_channel(schema, worker_id)``: per-worker targeted events,
    same payload format, no filtering needed

plus the leadership wake channel, ``leader_wake_channel(schema)``, the
resigning leader's vacancy broadcast: same JSON ``{"type": ...}`` payload
convention, kind ``"leader_resigned"``, with the resigning worker's id so
a pod drops its own echo. It wakes only the election loop's park event;
a lost, duplicate, or malformed broadcast degrades to the heartbeat tick.

The queue-control channel, ``queue_control_channel(schema)``, carries every
queue-configuration change with the queue name as its payload. It rides the
same connection and the same registry entry shape, so it costs no extra PG
connection and is re-LISTENed and unregistered by the shared reconnect /
teardown paths. Its callback empties the process's queue-state caches and
then wakes the subscribers polling that queue: a resume starts draining
immediately instead of waiting out one poll interval. It also wakes the
worker's queue-cap refresh loop (``worker.queue_caps``), so a
``max_concurrent`` change re-reads its stored cap without waiting out the
fallback poll. The claim statement reads ``queues.paused_at`` itself, so a
missed notification costs latency, never a wrongly withheld or wrongly
claimed job.

The workflow emit-capacity channel, ``wf_emit_capacity_channel(schema)``, arms
the current fenced leader's drain event; its reconnect backfill re-reads the
durable pending intents rather than trusting a notification across the gap.

The reconnect backoff carries multiplicative jitter (±25% around the
doubled delay). Without it, a large worker fleet that loses PG
simultaneously (failover, container restart) retries in lockstep: every
worker sleeps identical delays and lands identical simultaneous connect
waves, re-synchronizing on each doubling and at the 30s cap. The jitter
desynchronizes those retries the same way the deadlock backoff in
``taskq.backend._cancel_bulk`` does.
"""

import asyncio
import contextlib
import logging
import random
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import cast
from uuid import UUID

import asyncpg
import structlog
from opentelemetry.metrics import CallbackOptions, Observation

from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq._dsn import dsn_host
from taskq._forkguard import assert_own_process
from taskq._json import loads as json_loads
from taskq.auth import rollback_unpublished_lease
from taskq.backend._dispatch import (
    invalidate_queue_state_caches,  # pyright: ignore[reportPrivateUsage]  # Why: the operator seams reach the caches the same way; a listener holding no backend reference still has to empty every live one.
)
from taskq.backend.postgres import PostgresBackend
from taskq.constants import (
    LEADER_RESIGNED_EVENT,
    events_channel,
    leader_wake_channel,
    queue_control_channel,
    wake_channel,
    wf_emit_capacity_channel,
    worker_channel,
)
from taskq.exceptions import SystemExitCarrierError, unwrap_system_exit
from taskq.obs import get_logger, get_meter
from taskq.queue_capacity import QueueWakeSignal
from taskq.worker.deps import (
    WorkerDeps,
    _drain_tasks,  # pyright: ignore[reportPrivateUsage]  # Why: module-level drain-task set for fire-and-forget background close; accessed at module scope by both notify.py and deps.py.
    apply_keepalive_to_conn,
)

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_meter = get_meter()


# -- otel instruments --------------------------------------------

_notify_received_counter = _meter.create_counter(
    name="taskq.notify.received",
    description="Total NOTIFY callbacks delivered from asyncpg.",
)
_notify_reconnects_counter = _meter.create_counter(
    name="taskq.notify.reconnects",
    description="Total successful listener reconnects.",
)
_cancel_notify_received_counter = _meter.create_counter(
    name="taskq.notify.cancel_received",
    description="Total cancel NOTIFY callbacks delivered to this worker.",
)
_notify_payload_parse_failed_counter = _meter.create_counter(
    name="taskq.notify.payload_parse_failed",
    description=(
        "Total NOTIFY payloads discarded because they did not parse to the "
        "expected JSON envelope. A drop is the correct outcome for a "
        "channel TaskQ does not exclusively own, but it must be visible: "
        "without this counter a publisher that stopped emitting the "
        "envelope (a schema change, a foreign writer on the channel) is "
        "indistinguishable from a quiet channel."
    ),
    unit="1",
)

# Dead-connection, server-intervention, and socket/timeout errors a
# best-effort UNLISTEN on a dropped connection may raise and still be
# treated as "the channel is gone, carry on".
#
# asyncpg exception hierarchy:
#   - ConnectionDoesNotExistError derives from PostgresConnectionError
#   - AdminShutdownError and QueryCanceledError derive from
#     OperatorInterventionError (not PostgresConnectionError)
#   - TimeoutError derives from OSError, so OSError covers both
#
# asyncio.CancelledError is a BaseException outside this tuple, so
# cancellation still propagates. Programming errors (ValueError, TypeError,
# AttributeError) and RuntimeError (including ForkedInheritedProcessError)
# are excluded from recovery so driver/seam breakage and fail-closed fork
# refusals propagate loudly instead of hiding behind a reconnect.
_RECOVERY_UNLISTEN_ERRORS: tuple[type[BaseException], ...] = (
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,
    asyncpg.PostgresConnectionError,
    asyncpg.AdminShutdownError,
    asyncpg.QueryCanceledError,
    OSError,
)

# Shutdown teardown extends the recovery set with RuntimeError and
# AttributeError for mid-reconnect races and optional deps.notify_conn
# teardown (for example _close_notify_conn clearing deps.notify_conn to None
# while the listener unwinds).
_SHUTDOWN_UNLISTEN_ERRORS: tuple[type[BaseException], ...] = (
    *_RECOVERY_UNLISTEN_ERRORS,
    RuntimeError,
    AttributeError,
)

_active_listeners: set[PostgresBackend] = set()
_connected_lookup: dict[PostgresBackend, bool] = {}

# The OTel metric reader invokes the gauge callback on its own thread while
# the listener loop registers, updates, and removes backends on the event
# loop thread. Every mutation of the two registries runs under this lock, in
# place (never rebinding them: other modules hold the live objects), and no
# critical section awaits, logs, or does I/O.
_active_listeners_lock = threading.Lock()


def _register_listener(backend: PostgresBackend) -> None:
    """Mark *backend*'s listener loop as running but not yet connected."""
    with _active_listeners_lock:
        _active_listeners.add(backend)
        _connected_lookup[backend] = False


def _set_listener_connected(backend: PostgresBackend, connected: bool) -> None:
    """Publish *backend*'s listener health for the connected gauge."""
    with _active_listeners_lock:
        _connected_lookup[backend] = connected


def _unregister_listener(backend: PostgresBackend) -> None:
    """Forget *backend* entirely: remove it and its health record together.

    Runs in a ``finally``, so it must stay free of awaits: a teardown that
    is aborted by a second cancellation still clears both registries.
    """
    with _active_listeners_lock:
        _connected_lookup.pop(backend, None)
        _active_listeners.discard(backend)


def _observe_connected(options: CallbackOptions) -> Iterable[Observation]:
    # Snapshot under the lock, then yield outside it: an observation
    # generator the reader drains slowly must neither hold the lock nor read
    # registries the loop is mutating.
    with _active_listeners_lock:
        snapshot = [
            (backend._schema_name, _connected_lookup.get(backend, False))  # pyright: ignore[reportPrivateUsage]  # Why: otel gauge callback reads schema_name from the backend instance; the field is private by convention but accessible from module scope by design.
            for backend in _active_listeners
        ]
    for schema_name, connected in snapshot:
        yield Observation(1 if connected else 0, {"schema": schema_name})


_connected_gauge = _meter.create_observable_gauge(
    name="taskq.notify.connected",
    description="1 if the NOTIFY listener connection is healthy, 0 otherwise.",
    callbacks=[_observe_connected],
)

# -- Internal helpers ----------------------------------------------------


def _parse_notify_json_object(payload: str, channel: str) -> dict[str, object] | None:
    """Decode a NOTIFY payload into the JSON envelope's object form.

    Returns None for an empty payload without counting it as a failure.
    Malformed text and valid non-object JSON (``null``, a number, a string,
    an array) also return None after counting the drop once and logging the
    payload's head once. A reader that gets None must drop the notification:
    a foreign writer on a channel TaskQ does not exclusively own may send any bytes,
    and none of them may raise inside the sync callback asyncpg invokes
    from its protocol loop.
    """
    if not payload:
        return None
    decoded: object
    try:
        decoded = json_loads(payload)
    except Exception:  # Why: the payload comes from a channel any writer can reach; every decode failure is a drop with its counter, never a crash in asyncpg's protocol callback.
        decoded = None
    if isinstance(decoded, dict):
        return cast("dict[str, object]", decoded)
    _notify_payload_parse_failed_counter.add(1)
    logger.debug("notify-payload-parse-failed", channel=channel, payload=payload[:200])
    return None


def _make_callback(
    backend: PostgresBackend,
) -> Callable[[asyncpg.Connection, int, str, str], None]:
    """Return a sync closure invoked by asyncpg on each NOTIFY.

    The closure captures *backend*, takes a snapshot of
    ``backend._wake_subscribers``, and calls ``event.set()`` on each
    subscriber the notification can serve.

    Payload filtering: insert triggers, scheduled promotions, and the COPY
    batch fixup carry the row's routing queue as the NOTIFY payload, and
    each subscriber records the queue set it claims, so a worker wakes only
    for work it can claim (without the filter, a 50-worker fleet answers
    every event with a full claim round per worker). An EMPTY payload means
    "wake everything": it comes from lock-expiry reclaim (``_sweeps.py``)
    or admin retry (``postgres.py::_retry_job``), where re-pended rows
    follow the actor's current assignment rather than a retained queue
    label, or from an older producer or trigger in a rolling deploy, a
    manual wake, or a reconnect backfill's simulated wake, and none can be
    filtered safely. A subscriber registered with ``queues=None`` (the
    default) keeps the wake-everything contract.
    """

    def _on_notify(
        conn: asyncpg.Connection,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        _notify_received_counter.add(1)
        wake_queues = getattr(backend, "_wake_queues", None)
        if payload == "" or wake_queues is None:
            for event in list(backend._wake_subscribers):  # pyright: ignore[reportPrivateUsage]  # Why: snapshot iteration per ; safe because event.set() is idempotent
                event.set()
        else:
            for event, queues in list(wake_queues.items()):  # pyright: ignore[reportAttributeAccessUsage]  # Why: the registry rides on the same backend; the getattr guard covers backends that never grew it.
                if queues is None or payload in queues:
                    if isinstance(event, QueueWakeSignal):
                        event.notify_queue(payload)
                    else:
                        event.set()
        # Guarded: every enqueue in the schema wakes every listener, and a
        # structlog call runs the full processor chain before the stdlib
        # level check drops the record, the level check here is the only
        # per-notification cost at info.
        if logger.is_enabled_for(logging.DEBUG):
            logger.debug(
                "notify-received",
                kind="notify_received",
                channel=channel,
                pid=pid,
            )

    return _on_notify


def _make_queue_control_callback(
    backend: PostgresBackend,
) -> Callable[[asyncpg.Connection, int, str, str], None]:
    """Return a sync closure for the schema's queue-control channel.

    The payload is the queue name. Three duties, in this order:

    * Empty every live queue-state cache in this process first, so the very
      next dispatch round re-reads the queue's paused flag. A pause must stop
      claims on the next round, not after a TTL.
    * Then set every queue-configuration subscriber: a queue-config write is
      when a queue's ``max_concurrent`` can move, so the worker's queue-cap
      refresh loop re-reads the table now rather than at its fallback poll.
      Unlike the pause, a missed cap notification costs latency only: the
      leader's ``leader.queue_caps`` backstop reconciles the rows and the
      fallback poll re-reads the registry.
    * Then offer the payload to the wake filter: a resume wakes exactly the
      subscribers polling that queue, so draining starts immediately instead
      of waiting out one ``notify_poll_interval``. A pause wake is harmless,
      the woken round's claim statement finds the paused row and claims
      nothing.

    The notification is never the authority. A worker that misses it (a
    dropped listener, a disabled one) still honours the pause on its next
    round, because the claim statement reads ``queues.paused_at`` itself.
    """
    # The wake half is the wake channel's own filter, reused rather than
    # restated: same payload convention (the queue name, an empty payload
    # meaning wake everything), same subscriber registry, and it carries the
    # notify-received counter for this channel too.
    wake = _make_callback(backend)

    def _on_queue_control(
        conn: asyncpg.Connection,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        invalidate_queue_state_caches()
        # Every queue-config change can move a queue's ``max_concurrent``, so
        # the queue-cap refresh loop is woken unconditionally: its own re-read
        # of the table decides whether anything changed, and filtering here
        # would need the callback to know which queues carry a cap - the very
        # question the refresh exists to answer.
        for event in list(backend._queue_control_subscribers):  # pyright: ignore[reportPrivateUsage]  # Why: snapshot iteration, the same registry shape as the cancel subscribers; event.set() is idempotent.
            event.set()
        wake(conn, pid, channel, payload)
        # Guarded like the wake callback above it: every queue-config write
        # in the schema lands here, and structlog runs its whole processor
        # chain before the stdlib level check drops the record.
        if logger.is_enabled_for(logging.DEBUG):
            logger.debug(
                "queue_control_received",
                kind="queue_control_received",
                channel=channel,
                pid=pid,
                queue=payload,
            )

    return _on_queue_control


def _make_events_callback(
    backend: PostgresBackend,
    worker_id: UUID,
) -> Callable[[asyncpg.Connection, int, str, str], None]:
    """Return a sync closure for the fleet-wide events channel.

    Payload is a JSON object with a ``"type"`` discriminator.  Currently
    only ``"cancel"`` is handled.  The ``"worker_id"`` field is checked
    against this worker's ID; non-matching events are silently dropped -
    the heartbeat poll remains authoritative.  A payload that does not
    decode to a JSON object is dropped with one parse-failure count, and
    an empty payload is dropped uncounted.
    """
    worker_id_str = str(worker_id)

    def _on_event(
        conn: asyncpg.Connection,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        _notify_received_counter.add(1)
        msg = _parse_notify_json_object(payload, channel)
        if msg is None:
            return
        if msg.get("type") != "cancel":
            return
        if str(msg.get("worker_id", "")) != worker_id_str:
            return
        _cancel_notify_received_counter.add(1)
        for event in list(backend._cancel_subscribers):  # pyright: ignore[reportPrivateUsage]  # Why: snapshot iteration; event.set() is idempotent
            event.set()
        raw_job_id = msg.get("job_id")
        logger.debug(
            "cancel_event_received",
            kind="cancel_event_received",
            channel=channel,
            pid=pid,
            job_id=str(raw_job_id) if raw_job_id is not None else None,
        )

    return _on_event


def _make_worker_events_callback(
    backend: PostgresBackend,
) -> Callable[[asyncpg.Connection, int, str, str], None]:
    """Return a sync closure for the per-worker events channel.

    This channel is subscribed by only one worker, so no worker_id
    filtering is needed.  The ``"type"`` discriminator is still parsed so
    future event types can be routed here without a channel rename, and
    the JSON-object validation is the same drop-with-its-counter contract
    the fleet-wide callback applies.
    """

    def _on_worker_event(
        conn: asyncpg.Connection,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        _notify_received_counter.add(1)
        msg = _parse_notify_json_object(payload, channel)
        if msg is None:
            return
        if msg.get("type") != "cancel":
            return
        _cancel_notify_received_counter.add(1)
        for event in list(backend._cancel_subscribers):  # pyright: ignore[reportPrivateUsage]  # Why: snapshot iteration; event.set() is idempotent
            event.set()
        raw_job_id = msg.get("job_id")
        logger.debug(
            "worker_cancel_event_received",
            kind="worker_cancel_event_received",
            channel=channel,
            pid=pid,
            job_id=str(raw_job_id) if raw_job_id is not None else None,
        )

    return _on_worker_event


def _make_leader_wake_callback(
    backend: PostgresBackend,
    worker_id: UUID,
) -> Callable[[asyncpg.Connection, int, str, str], None]:
    """Return a sync closure for the leadership wake channel.

    Payload is a JSON object, kind ``"leader_resigned"`` (the
    ``{"type": ...}`` convention of the events channels), carrying the
    resigning worker's id. Three payloads are dropped without waking the
    election loop, the same payload-kind discipline the events callback
    applies:

    - an empty payload, dropped uncounted, or a payload that does not
      decode to a JSON object (a foreign writer's malformed text, ``null``,
      a number, a string, an array), dropped with one parse-failure count
      and one truncated log without raising into asyncpg's protocol loop,
    - a valid object of any other ``"type"`` (future events may share the
      channel without a rename), dropped uncounted,
    - this worker's own echo: the resigner hears its own broadcast and
      must not wake itself (a pod that just handed the row back must not
      immediately re-win it, and an unassumable holder that hands back
      mid-run would otherwise flap at NOTIFY speed instead of the tick).

    A wake for a term already taken is deliberately not filtered here:
    the fleet cannot cheaply know it is stale, and the woken follower's
    FENCED elect is the arbiter - it matches no row it may not take and
    no-ops, which is exactly the crash-bound behavior.

    This callback only sets the wake events registered on the backend
    (``subscribe_leader_wake``); the election loop owns everything past
    that, including the jitter. A worker whose listener is disabled (the
    poll fallback) never runs this, so its loop keeps the tick cadence.
    """
    worker_id_str = str(worker_id)

    def _on_leader_wake(
        conn: asyncpg.Connection,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        _notify_received_counter.add(1)
        msg = _parse_notify_json_object(payload, channel)
        if msg is None:
            return
        payload_kind: object = msg.get("type")
        if payload_kind != LEADER_RESIGNED_EVENT:
            return
        if str(msg.get("worker_id", "")) == worker_id_str:
            logger.debug(
                "leader_wake_own_echo_dropped",
                kind="leader_wake_own_echo_dropped",
                channel=channel,
                pid=pid,
            )
            return
        for event in list(backend._leader_wake_subscribers):  # pyright: ignore[reportPrivateUsage]  # Why: snapshot iteration, same registry shape as the cancel subscribers; event.set() is idempotent
            event.set()
        logger.debug(
            "leader_wake_received",
            kind="leader_wake_received",
            channel=channel,
            pid=pid,
            resigned_worker_id=str(msg.get("worker_id") or ""),
        )

    return _on_leader_wake


def _make_wf_emit_capacity_callback(
    backend: PostgresBackend,
) -> Callable[[asyncpg.Connection, int, str, str], None]:
    """The workflow emit-capacity channel's listener (leadership-gated): a
    committed capacity notification arms the leader's drain event. The
    callback is total with respect to local delivery — it sets its own
    events FIRST and does only non-raising bookkeeping after; a raising
    hook can never prevent the event from being set. The payload is never
    parsed (no invented capacity payload): the durable intent rows, which
    the drain re-reads, are the authority. Only the current fenced leader
    holds a subscriber, so an empty registry (a follower, or a worker
    outside the leadership) arms nothing."""

    def _on_wf_emit_capacity(
        conn: asyncpg.Connection,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        _notify_received_counter.add(1)
        for event in list(backend._wf_emit_capacity_subscribers):  # pyright: ignore[reportPrivateUsage]  # Why: snapshot iteration, the same registry shape as the leadership wake's subscribers; event.set() is idempotent
            event.set()
        logger.debug(
            "wf_emit_capacity_received",
            kind="wf_emit_capacity_received",
            channel=channel,
            pid=pid,
        )

    return _on_wf_emit_capacity


@dataclass(frozen=True, slots=True)
class _NotifyEntry:
    """One listener registry entry: its channel, its callback, and the
    explicit per-entry reconnect-backfill hook flag. The flag is the ONLY
    reconnect behavior selector: a reconnect offers one simulated wake to
    every flagged entry, using that entry's own channel and callback, after
    all LISTEN/add_listener calls succeed and before any tail processing —
    no entry is omitted, no hook reuses another entry's channel, and no
    cross-channel notification is synthesized."""

    channel: str
    callback: Callable[[asyncpg.Connection, int, str, str], None]
    reconnect_backfill: bool = False


async def reconnect_notify_conn(
    deps: WorkerDeps,
    backend: PostgresBackend,
    channels: list[_NotifyEntry],
    *,
    close_old: bool = False,
) -> None:
    """Rebuild ``deps.notify_conn``, re-issue LISTEN, and re-register callbacks.

    Uses ``deps.notify_conn_factory`` when set - the credential source (DSN
    closure or a user-supplied AAD/AWS/Vault factory) the connection was
    originally opened with - so a factory-backed deployment (which may have
    no DSN at all) reconnects through the same source rather than falling
    back to a stale ``pg_dsn_direct``. Falls back to the raw DSN only when
    ``notify_conn_factory`` is unset (caller-owned ``notify_conn`` - nothing
    TaskQ can rebuild; raises if called in that case).

    ``close_old`` additionally closes ``deps.notify_conn`` (the connection
    being replaced) in the background after the swap - used by
    :func:`~taskq.worker.deps.reload_credentials` for a SIGHUP-triggered
    hot reload, where the old connection is still live and must be drained
    rather than assumed already dead (the health-check reconnect path never
    passes this - the old connection is already closed by the time it calls
    in).

    The factory call is bounded by ``settings.reload_factory_timeout`` ,
    the same bound the SIGHUP reload path (deps.reload_credentials) and
    the bootstrap slot-pool open use, and each post-factory ``LISTEN``
    execute is bounded by ``settings.notify_listener_setup_timeout``,
    the same bound the ``add_listener`` beside it and the initial
    listener setup use, so neither a hung credential provider/TCP
    connect nor a rebuilt connection that completes the handshake and
    then black-holes on LISTEN can park the reconnect (and with it
    ``notify_reconnect_lock``). A timeout is the retry loop's ordinary
    failure path: logged as a reconnect attempt, backoff, retry.

    A SIGHUP-triggered call can race a concurrent SIGTERM/SIGINT shutdown
    (the shutdown clears ``deps.notify_reconnect_fn`` and removes listeners
    once ``notify_listener_loop`` observes the shutdown event, which may
    happen mid-reconnect). Any exception from that race is caught and
    logged by :func:`~taskq.worker.deps.reload_credentials`'s caller - it
    does not crash the worker; the reload is reported as failed for
    ``notify_conn`` on an already-terminating worker.
    """
    # Serialized on deps.notify_reconnect_lock: the health-check loop and
    # reload_credentials (via deps.notify_reconnect_fn) can both trigger a
    # reconnect - without mutual exclusion both build a new conn, last
    # writer wins, and the loser's LISTEN-registered conn leaks.
    async with deps.notify_reconnect_lock:
        old_conn = deps.notify_conn
        factory = deps.notify_conn_factory
        if factory is None:
            raise RuntimeError(
                "notify_conn has no factory to reconnect through (caller-owned "
                "connection) - TaskQ cannot rebuild it automatically."
            )
        # Why bounded: a hung credential provider or TCP connect parked the
        # health-check reconnect loop here while holding
        # notify_reconnect_lock. reload_factory_timeout is the same
        # bound the SIGHUP reload path applies to every factory call
        # (deps.reload_credentials), not a second mechanism, and its
        # exhaustion here behaves like any factory failure: the retry
        # loop logs the attempt, backs off, and retries.
        #
        # The lease the factory records stands only while this replacement is
        # published: a listener setup that fails (or is cancelled) below
        # leaves ``deps.notify_conn`` on the connection still serving, and the
        # recording must go back with it or a capped schedule would schedule
        # the live connection's renewal off a lease nothing is using.
        with rollback_unpublished_lease(factory):
            try:
                factory_coro = factory()
                new_conn = await asyncio.wait_for(
                    factory_coro,
                    timeout=float(deps.settings.reload_factory_timeout),
                )
            except SystemExit as exc:
                raise SystemExitCarrierError(exc, source="notify connection factory") from exc
            # The DSN path gets TCP keepalive via open_dedicated_conn; a conn
            # rebuilt through the factory must get the same policy - the worker
            # owns this policy, not the user's factory. Safe on fakes (returns
            # False when no socket is available).
            if deps.settings.pg_tcp_keepalive:
                apply_keepalive_to_conn(new_conn, label="notify")
            try:
                for entry in channels:
                    channel, on_notify = entry.channel, entry.callback
                    # Why bounded: a rebuilt conn can complete the factory
                    # handshake and still black-hole on the LISTEN execute ,
                    # the same black-hole shape the health-check query bound
                    # closes, parking
                    # the reconnect loop (and notify_reconnect_lock) past
                    # every other bound. The same
                    # notify_listener_setup_timeout that bounds the
                    # add_listener beside it applies here (not a second
                    # mechanism); exhaustion is the retry loop's ordinary
                    # failure path: logged as a reconnect attempt, backoff,
                    # retry.
                    await asyncio.wait_for(
                        new_conn.execute(f'LISTEN "{channel}"'),
                        timeout=float(deps.settings.notify_listener_setup_timeout),
                    )
                    await asyncio.wait_for(
                        new_conn.add_listener(channel, on_notify),  # pyright: ignore[reportArgumentType]  # Why: stubs over-narrow callback type; runtime asyncpg accepts sync callbacks per asyncpg/connection.py:_process_notification
                        timeout=float(deps.settings.notify_listener_setup_timeout),
                    )
            except BaseException:
                # BaseException: CancelledError (e.g. reload's factory_timeout
                # firing mid-LISTEN-setup) must also close the freshly-built
                # conn - otherwise it leaks until GC with a ResourceWarning.
                # Why bounded: the conn being closed here failed LISTEN setup,
                # so it may already be half-dead; an unbounded close could
                # stall the reconnect loop. The helper never raises
                # (except CancelledError, which must propagate), so the
                # original exception is always re-raised below.
                await close_conn_bounded(new_conn, "notify", CLOSE_TIMEOUT_SECS, family="mid_run")
                raise
            deps.notify_conn = new_conn
        # Reconnect correction: EVERY registered reconnect-backfill hook is
        # offered one simulated wake, using that entry's OWN channel and
        # callback, after ALL LISTEN/add_listener calls succeeded and before
        # any tail processing. No hook reuses another entry's channel (no
        # cross-channel notification is synthesized), no non-zero entry is
        # omitted, and no invented capacity payload is parsed — each hook
        # sets its own local event first (total with respect to local
        # delivery) and the durable backfill re-reads real rows.
        for entry in channels:
            if entry.reconnect_backfill:
                entry.callback(new_conn, 0, entry.channel, "")
        _notify_reconnects_counter.add(1)
        _set_listener_connected(backend, True)
        logger.info(
            "notify-listener-connect",
            kind="notify_listener_connect",
            channels=[entry.channel for entry in channels],
            host=dsn_host(str(deps.settings.pg_dsn_direct))
            if deps.settings.pg_dsn_direct
            else None,
        )
        if close_old and old_conn is not None and old_conn is not new_conn:

            async def _close_old() -> None:
                # Why bounded: this is the same dead-PG hang class as
                # deps._drain_old_conn - an unbounded close would
                # leak the background task forever (never completing,
                # never collected). The helper bounds the wait, terminates
                # on timeout, and never raises, subsuming the old
                # suppress(Exception).
                await close_conn_bounded(old_conn, "notify", CLOSE_TIMEOUT_SECS, family="mid_run")

            # Store the reference so the task is not garbage-collected before
            # completing. The set is module-level (single event loop, async-safe).
            _t = asyncio.create_task(_close_old())
            _drain_tasks.add(_t)
            _t.add_done_callback(_drain_tasks.discard)


async def _recover_notify_conn(
    deps: WorkerDeps,
    backend: PostgresBackend,
    shutdown: asyncio.Event,
    channels: list[_NotifyEntry],
    conn: asyncpg.Connection,
    exc: BaseException,
) -> asyncpg.Connection | None:
    """Shared recovery path once the notify conn is judged dead.

    Runs for both triggers of the same failure class: the health-check
    probe failing mid-run, and a connection error landing inside the
    initial LISTEN setup (a pg_terminate_backend / failover racing
    worker boot - tc5 kills with no grace, so the kill can land between
    or during the setup round trips). Tears down the dead conn
    (best-effort UNLISTEN, bounded close) and runs the bounded-backoff
    reconnect loop.

    Returns the reconnected conn, or None when the listener must
    disable itself (caller-owned notify_conn with no factory) -
    poll-based dispatch remains as the fallback in that case, and the
    caller returns cleanly instead of crashing the worker.
    """
    _set_listener_connected(backend, False)
    logger.warning(
        "notify-conn-error",
        kind="notify_conn_error",
        error=repr(exc),
        channels=[entry.channel for entry in channels],
    )
    for entry in channels:
        channel, on_notify = entry.channel, entry.callback
        # Why bounded + suppressed: the unlisten is a best-effort network
        # round trip on a conn already judged dead; unbounded, a wedged conn
        # parks the health check's reconnect path forever.
        # notify_listener_setup_timeout is the loop family's existing execute
        # bound, and _RECOVERY_UNLISTEN_ERRORS suppresses only dead-connection,
        # server-intervention, and socket/timeout errors so RuntimeError
        # (including ForkedInheritedProcessError) and AttributeError still
        # propagate loudly.
        with contextlib.suppress(*_RECOVERY_UNLISTEN_ERRORS):
            await asyncio.wait_for(
                conn.remove_listener(channel, on_notify),  # pyright: ignore[reportArgumentType]  # Why: stubs over-narrow callback type; runtime accepts sync callbacks
                timeout=float(deps.settings.notify_listener_setup_timeout),
            )
    if deps.owns_notify_conn:
        # Ownership contract (connections.py): TaskQ never closes
        # caller-owned resources - the caller owns its lifecycle even
        # on the error path. The remove_listener calls above are kept
        # unconditionally: harmless on a caller's conn, needed before
        # a rebuild.
        # Why bounded: close can raise on a half-dead socket and must
        # be swallowed to enter the reconnect loop - and a dead PG
        # can block close() indefinitely, which would stall the
        # health-check loop before reconnect even starts. The
        # helper bounds the wait, terminates on timeout, and never
        # raises, subsuming a bare suppress(Exception).
        await close_conn_bounded(conn, "notify", CLOSE_TIMEOUT_SECS, family="mid_run")

    delay = float(deps.settings.notify_reconnect_backoff_initial)
    attempt = 0
    while not shutdown.is_set():
        try:
            await reconnect_notify_conn(deps, backend, channels)
            return deps.notify_conn
        except Exception as recovery_exc:  # Why: the retry loop must survive any factory/reconnect failure - a credential provider raises non-asyncpg errors (azure ClientAuthenticationError, hvac VaultError, botocore ClientError) and a rejected fresh token raises asyncpg.InvalidPasswordError, which is a PostgresError, not a PostgresConnectionError. Catching only asyncpg connection errors here would crash the worker during exactly the IdP outage this loop exists to survive. asyncio.CancelledError is BaseException (3.8+), so shutdown cancellation still propagates.
            # Unwrap the factory-SystemExit carrier first (notify.py's
            # conversion at the factory await raises it): the log and the
            # no-factory fallback check must observe the factory's own
            # exception, never the carrier's name.
            recovery_exc = unwrap_system_exit(recovery_exc)
            if isinstance(recovery_exc, RuntimeError) and deps.notify_conn_factory is None:
                # Caller-owned notify_conn dropped and there is no
                # factory to rebuild through - retrying could never
                # succeed. Disable the listener; poll-based dispatch
                # remains as the fallback.
                logger.warning(
                    "notify-listener-disabled",
                    kind="notify_listener_disabled",
                    reason="caller-owned notify_conn dropped and no "
                    "notify_conn_factory to rebuild through; falling "
                    "back to poll-based dispatch",
                    channels=[entry.channel for entry in channels],
                )
                return None
            attempt += 1
            # Multiplicative jitter (±25%) applied after the
            # exponential doubling (the pristine base doubles below,
            # unpolluted by previous jitter) and before the sleep, so
            # the logged delay is the delay actually slept. Applied
            # on every retry including the first: without it a fleet
            # that lost PG in the same instant (failover) retries in
            # lockstep waves, identical delays re-synchronize every
            # attempt, most visibly at the 30s cap where 100 workers
            # reconnect as one, exactly the storm the deadlock
            # backoff's jitter (taskq.backend._cancel_bulk) prevents
            # for batch retries.
            slept = delay * random.uniform(0.75, 1.25)  # noqa: S311  # Why: uniform is for reconnect-timing jitter, not cryptography; same non-crypto use as _cancel_bulk's deadlock backoff.
            logger.warning(
                "notify-reconnect-attempt",
                kind="notify_reconnect_attempt",
                attempt=attempt,
                delay=slept,
                error=repr(recovery_exc),
                error_type=type(recovery_exc).__name__,
                channels=[entry.channel for entry in channels],
            )
            await asyncio.sleep(slept)
            delay = min(delay * 2, 30.0)
    return None


async def _health_check_loop(
    deps: WorkerDeps,
    backend: PostgresBackend,
    shutdown: asyncio.Event,
    channels: list[_NotifyEntry],
) -> None:
    # Deliberately does not tick LoopLiveness. This loop is exempt from
    # watchdog detector 2 (see _watchdog's module docstring), for three
    # independent reasons, a stale registration force-exits the worker:
    #   1. It returns early on legitimate paths (conn dropped, and the
    #      notify-listener-disabled poll-fallback that keeps the worker
    #      running by design), which would leave the entry to go stale.
    #   2. The reconnect retry loop backs off to 30s between attempts
    #      without ticking, so a small health-check interval would put the
    #      budget at the floor and trip during exactly the PG outage the
    #      reconnect logic exists to survive.
    #   3. Its cadence tracks IO, not progress.
    # Detectors 1, 3 and 4 cover this loop instead.
    while not shutdown.is_set():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(
                shutdown.wait(),
                timeout=float(deps.settings.notify_health_check_interval),
            )
        if shutdown.is_set():
            return

        conn = deps.notify_conn
        if conn is None:
            return

        try:
            # Why bounded: a hand-rolled factory or caller-owned conn
            # carries no command_timeout (the DSN path's
            # dispatcher_command_timeout already bounds this probe there),
            # and this loop is deliberately exempt from the watchdog's
            # stale-loop detector, an unbounded probe on a wedged conn
            # parks the health check forever with nothing to recover it.
            # notify_listener_setup_timeout is the same bound this loop
            # family already applies to every bounded execute/registration
            # (the LISTEN at setup and reconnect), not a second
            # mechanism; exhaustion is treated like any dead conn: the
            # reconnect path runs.
            await asyncio.wait_for(
                conn.execute("SELECT 1"),
                timeout=float(deps.settings.notify_listener_setup_timeout),
            )
        except (
            TimeoutError,
            asyncpg.PostgresConnectionError,
            asyncpg.InterfaceError,
            asyncpg.InternalClientError,  # Why: a container stop can leave the driver's protocol desynced (InternalClientError); must trigger reconnect, not crash the worker.
            asyncpg.AdminShutdownError,  # Why: graceful PG shutdown raises AdminShutdownError, not PostgresConnectionError; without this the listener crashes the worker.
            asyncpg.QueryCanceledError,  # Why: the server-side half of the same deadline family TimeoutError opens - a dba pg_cancel_backend, or a role-level statement_timeout firing while the probe's round trip wedges server-side (a storage stall). It is a PostgresError, not a PostgresConnectionError, so the conn-loss arms never see it; uncaught it leaves this loop task, the bootstrap TaskGroup reads a sibling crash, and the worker tears down mid-blip - the exact outcome the AdminShutdownError arm above exists to prevent.
            OSError,
        ) as exc:
            recovered = await _recover_notify_conn(deps, backend, shutdown, channels, conn, exc)
            if recovered is None:
                return


async def notify_listener_loop(
    deps: WorkerDeps,
    backend: PostgresBackend,
    shutdown: asyncio.Event,
    worker_id: UUID,
) -> None:
    # A forked child running this loop would LISTEN on the parent's socket
    # and race the parent's own listener for the same notifications; the
    # refusal is the contract, the child opens its own resources or dies.
    assert_own_process("worker-notify-listener-loop")
    schema = deps.settings.schema_name
    worker_id_str = str(worker_id)
    channels: list[_NotifyEntry] = [
        _NotifyEntry(wake_channel(schema), _make_callback(backend), reconnect_backfill=True),
        _NotifyEntry(events_channel(schema), _make_events_callback(backend, worker_id)),
        _NotifyEntry(worker_channel(schema, worker_id_str), _make_worker_events_callback(backend)),
        _NotifyEntry(leader_wake_channel(schema), _make_leader_wake_callback(backend, worker_id)),
        # The queue-control channel rides this same connection (zero extra
        # PG connections) and this same registry entry shape, so the
        # reconnect path re-LISTENs it and the teardown path unregisters it
        # on every exit. reconnect_backfill: a reconnect is exactly the
        # window in which queue-control notifications were missed, so its
        # simulated wake must also empty the queue-state cache (the callback
        # does both); the wake half is idempotent with the wake channel's own
        # backfill.
        _NotifyEntry(
            queue_control_channel(schema),
            _make_queue_control_callback(backend),
            reconnect_backfill=True,
        ),
        # The workflow emit-capacity channel: the same registry, a known NON-ZERO
        # index, its own leadership-gated callback, and its own
        # reconnect-backfill hook. Only the current fenced leader arms the
        # drain event; every listener retains its ordinary duties.
        _NotifyEntry(
            wf_emit_capacity_channel(schema),
            _make_wf_emit_capacity_callback(backend),
            reconnect_backfill=True,
        ),
    ]

    _register_listener(backend)

    # Store a reconnect closure on deps so reload_credentials can trigger
    # a callback-aware reconnect (re-registers LISTEN + callbacks on the
    # new connection) without needing access to the channels itself.
    async def _reconnect_for_reload() -> None:
        await reconnect_notify_conn(deps, backend, channels, close_old=True)

    if deps.notify_conn_factory is not None:
        # Only register when there is a factory to rebuild through - with a
        # caller-owned notify_conn the closure could only raise RuntimeError
        # if invoked. reload_credentials already skips factory-less notify.
        deps.notify_reconnect_fn = _reconnect_for_reload

    try:
        try:
            for entry in channels:
                channel, on_notify_callback = entry.channel, entry.callback
                await asyncio.wait_for(
                    deps.notify_conn.add_listener(channel, on_notify_callback),  # pyright: ignore[reportArgumentType, reportOptionalMemberAccess]  # Why: stubs over-narrow callback type; notify_conn is non-None after open_worker_deps
                    timeout=float(deps.settings.notify_listener_setup_timeout),
                )
        except TimeoutError:
            logger.warning(
                "notify-listener-setup-timeout",
                kind="notify_listener_setup_timeout",
                timeout=float(deps.settings.notify_listener_setup_timeout),
                channels=[entry.channel for entry in channels],
            )
            if deps.owns_notify_conn:
                conn = deps.notify_conn
                if conn is not None:
                    await close_conn_bounded(conn, "notify", CLOSE_TIMEOUT_SECS, family="mid_run")
            raise
        except (
            asyncpg.PostgresConnectionError,
            asyncpg.InterfaceError,
            asyncpg.InternalClientError,
            asyncpg.AdminShutdownError,
            asyncpg.QueryCanceledError,  # Why: same 57014 hole the mid-run probe closed - a pg_cancel_backend or role-level statement_timeout racing the initial LISTEN round trips is infra-retryable, and this clause is the setup window's route into _recover_notify_conn; without it the escape kills the bootstrap TaskGroup.
            OSError,
        ) as exc:
            # The chaos window this clause exists for: a connection loss
            # (pg_terminate_backend, failover, container restart) landing
            # inside the initial LISTEN setup - tc5 kills with no grace
            # after starting this task, so the kill can land before,
            # between, or during the setup round trips. The round trips
            # are the same unguarded awaits the mid-run health check
            # protects: a loss here raised ConnectionDoesNotExistError /
            # InterfaceError straight out of this task, which in
            # production is a sibling crash in the bootstrap TaskGroup
            # (_guarded counts it, sets shutdown_event, tears the worker
            # down) - the exact opposite of this module's contract
            # ("survives connection loss without crashing the worker").
            # Route into the same recovery path the health check uses:
            # bounded backoff reconnect, then fall through to the normal
            # TaskGroup; the synthetic wake in reconnect_notify_conn
            # unblocks any subscriber waiting on jobs enqueued meanwhile.
            conn = deps.notify_conn
            if conn is None:  # pragma: no cover - add_listener dereferenced it above
                raise
            recovered = await _recover_notify_conn(deps, backend, shutdown, channels, conn, exc)
            if recovered is None:
                # Caller-owned notify_conn with no factory - same contract
                # as the health check's listener-disabled return:
                # poll-based dispatch remains as the fallback.
                return
        _set_listener_connected(backend, True)

        async with asyncio.TaskGroup() as tg:
            tg.create_task(
                _health_check_loop(deps, backend, shutdown, channels),
                name="notify.health_check",
            )
            await shutdown.wait()
    finally:
        deps.notify_reconnect_fn = None
        # Publish the health record as down before the unlistens start, so the
        # registry never claims a listener is connected while its channels are
        # being unregistered. Removing the backend afterwards ends its gauge series.
        _set_listener_connected(backend, False)
        try:
            for entry in channels:
                channel, on_notify_callback = entry.channel, entry.callback
                # Why bounded + suppressed: the teardown unlisten is a
                # best-effort network round trip, unbounded, a wedged notify
                # conn stalls the listener's shutdown past every shutdown
                # budget and the ShutdownWatchdog force-exits the process for
                # it. notify_listener_setup_timeout is the loop family's
                # existing execute bound, and _SHUTDOWN_UNLISTEN_ERRORS covers
                # dead-connection, socket/timeout, and shutdown-race shapes;
                # anything outside it still propagates.
                with contextlib.suppress(*_SHUTDOWN_UNLISTEN_ERRORS):
                    await asyncio.wait_for(
                        deps.notify_conn.remove_listener(channel, on_notify_callback),  # pyright: ignore[reportArgumentType, reportOptionalMemberAccess]  # Why: stubs over-narrow callback type; notify_conn is non-None after open_worker_deps
                        timeout=float(deps.settings.notify_listener_setup_timeout),
                    )
            logger.info(
                "notify-listener-stop",
                kind="notify_listener_stop",
                channels=[entry.channel for entry in channels],
            )
        finally:
            # A forced second cancellation or an escaped unlisten failure
            # aborts the loop above; the bookkeeping still runs so a stopped
            # listener never lingers in either registry.
            _unregister_listener(backend)
