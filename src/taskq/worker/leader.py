"""Maintenance leader: election, watchdog, and recovery sweeps.
A single elected leader per cluster runs cooperative maintenance loops inside
one asyncio.TaskGroup: election, watchdog, scheduled-wake, cron, recovery
sweeps, retention, queue-cap reconciliation, and queue/rate-limit sampling.
Non-leader pods retry election periodically and park the scheduled-wake,
cron, capacity-drain, prune, and archive-expiry loops - no timer, no capacity
subscription, no missed-fire warnings - until the role arrives; the backlog
detector is the deliberate exception (every worker samples; see
``_backlog_detection_loop``).
Leadership is a row lease in ``maintenance_leader``: the holder writes an
``expires_at`` it chose from ``leader_lease`` and renews it every heartbeat
interval, and any pod may take the row over once that instant has passed.
The row alone decides the election in every state, held, lapsed, or
absent, so nothing about the role depends on the liveness of a
connection: a holder that dies without a FIN is replaced on a horizon
TaskQ controls rather than the server's connection-reaping schedule, and
the replacement needs no privilege beyond UPDATE on that row. The
schema-qualified advisory lock is still taken after winning, as a courtesy
to pods from releases that only understand the lock; it is never required,
never waited on, and its absence never gates or costs the role.

Failover SLA:
   Graceful stop      sub-second when the wake lands: the resign is the
                       first act of the shutdown (the shutdown-ordering
                       contract below: the handover happens at shutdown
                       START, not after the drain, so draining adds no
                       latency to the handover), it deletes the row and
                       then broadcasts on the leadership wake channel,
                       a HINT (the row and the fence stay the authority)
                       that makes a follower re-run the fenced elect
                       after at most leader_wake_jitter of damping. The
                       wake is never the guarantee: a lost, duplicated,
                       malformed, or disabled broadcast, and a killed
                       leader (that can notify no one), degrades to
                       the plain bound
                      ≤ heartbeat_interval + one round trip (the resign
                        deletes the row; the next election wins it - the
                        bound the hint degrades to, and the crash bound)
  Worker killed      ≤ leader_lease + heartbeat_interval + one round trip
  Silent leader      ≤ leader_lease + heartbeat_interval + one round trip
  Won, unassumable   ≤ leader_lease + heartbeat_interval + one failing
                       cycle's connection attempts (each bounded by
                       reload_factory_timeout; the trust-spent hand-back
                       deletes the row: the lapse backstop cannot fire
                       while sub-lease re-wins keep refreshing it; see
                       ``_hand_back_unassumable_lease``)
  Partition detect   ≤ watchdog_interval + heartbeat_interval + 2 s
  PG failover        ≤ heartbeat_interval
  Watchdog detect    ≤ watchdog_interval + heartbeat_interval

Shutdown ordering contract (the no-leadership-while-stopping invariant):
a worker that is shutting down never wins, holds, or renews the leader
lease, and a leader that begins shutting down hands the lease over at
shutdown START, so a rolling deploy never has a leaderless window and
never sees a dying pod win or hold leadership.

1. The stop signal this runtime obeys is ``deps.shutdown_start_event``,
   which either the shutdown orchestrator (before the DRAINING phase
   touches any row) or ``isolate_self`` (on entry, leaving the
   orchestrator's timestamps unset) arms; the worker-wide ``shutdown``
   event bound by the running election loop is observed too, because
   non-orchestrator paths (an external ``shutdown_event.set()``, a bare
   cancel of ``_main``, a sibling crash, ``isolate_self``'s finally)
   fire it without the orchestrator - a loop that raced only the start
   event would sleep out a full tick after such a set.
2. The election loop parks the moment a stop signal is observed: no
   attempts and no renewals for the rest of the shutdown, however long
   the drain runs. It drops its liveness registration when it parks
   (detector 2 must not trip on a loop that stopped by design) and
   ignores the resign-broadcast wake (:meth:`wake_election` no-ops).
3. A pod that is LEADING when the stop lands hands the lease over at
   shutdown START: demote first (the flag drops before any await), then
   the fenced resign over ``leader_conn``, which is still open - the
   orchestrator closes it only after the phases. The successor's
   election tick (or the broadcast wake) elects while THIS pod is still
   draining its jobs. The teardown resign in ``run()``'s finally
   remains as the backstop for exits that never run the orchestrator
   (a sibling crash, a bare cancel of ``_main``).
4. An elect statement that was in flight when the stop landed and WON
   anyway is handed straight back: fenced resign over the conn the
   elect just used, and the assume path never runs - the monitor/cron
   conns do not open, ``lead()`` never sets the flag, so no leader-gated
   loop, sweep or cron tick included, can begin.
5. The drain does not depend on this pod remaining leader: every phase
   of ``orchestrate_shutdown`` writes through the dispatcher pool and
   the backend with no leadership premise, and the successor covers the
   maintenance sweeps from its first tick.
6. This clause binds leadership, not row lifetime: the heartbeat loop is
   deliberately NOT gated on the stop signal and keeps re-stamping - and,
   from a zero-row liveness write, re-inserting - the worker's row for the
   whole drain. The drain's terminal writes resolve
   ``job_attempts.worker_id`` through the holder ``FOR KEY SHARE`` CTE,
   which records NULL once the row is gone, so a beat that stopped
   restoring would strip the attribution from every attempt a draining,
   reaped worker hands back. The row it restores lives only until
   ``_bootstrap._main``'s ``finally`` runs ``deregister_worker``.
"""

import asyncio
import contextlib
import random
import threading
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Final, Literal, cast
from uuid import UUID

import asyncpg
import structlog
from opentelemetry.metrics import CallbackOptions, Observation

from taskq._close import (
    CLOSE_TIMEOUT_SECS,
    CloseEventFamily,
    close_conn_bounded,
    log_conn_timeout_terminating,
)
from taskq._fire_policy import ActorFirePolicyLike
from taskq._json import dumps_str
from taskq.auth import (
    credential_provider_of,
    promote_lease_slot,
    release_active_lease,
    rollback_unpublished_lease,
    with_lease_slot,
)
from taskq.backend._pg_capabilities import probe_pg_capabilities, require_supported_pg
from taskq.backend._protocol import Backend
from taskq.backend._sql import WAKE_NOTIFY_SQL
from taskq.backend.clock import Clock
from taskq.connections import role_reaches_pooler
from taskq.constants import (
    LEADER_RESIGNED_EVENT,
    leader_wake_channel,
    require_schema,
    schema_lock_name,
    wake_channel,
)
from taskq.cron import CronScheduleSpec
from taskq.obs import (  # pyright: ignore[reportPrivateUsage]  # Why: the sweep-health caches are module-level singletons owned by the obs layer; the demotion path clears them directly (see health.py for the same seam).
    _otel,
    clear_queue_partition_cache,
    clear_run_reservations_cache,
    get_logger,
    get_meter,
    record_election_attempt,
    record_leader_lease_expires_in_seconds,
    record_lock_contention,
    record_sweep_success,
    record_sweep_timeout,
    safe_str,
    update_cancel_pending_cache,
    update_dead_letter_cache,
    update_dead_letter_prune_backlog_cache,
    update_queue_depth_by_status_cache,
    update_queue_depth_cache,
    update_queue_live_workers_cache,
    update_queue_paused_age_cache,
    update_queue_paused_cache,
    update_queue_utilization_cache,
    update_ratelimit_bucket_tokens_cache,
    update_reservation_slots_cache,
    update_stranded_jobs_cache,
    update_wf_progress_cache,
)
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.settings import WorkerSettings
from taskq.types import ArchiveExpiryResult, PruneResult
from taskq.worker._cron_recovery import revert_stale_auto_disables
from taskq.worker._leader_shared import (
    _EK1,
    SweepContext,
    _build_retention_per_status,
    _dbg,
    _err,
    _load_actor_retention_overrides,
    _metric_duration,
    _metric_rows,
    _park_while_not_leading,
    _schedule_utc_to_cron,
    _wait_for_any,
    archive_expiry_sweep,
    cleanup_orphan_archive_attempts,
    cleanup_stale_workers,
    complete_stale_batches,
    prune_terminal_jobs,
)
from taskq.worker._leader_sweeps import (
    _archive_expiry_loop,
    _backlog_detection_loop,
    _is_deadline_family,  # pyright: ignore[reportPrivateUsage]  # Why: the one deadline-family classifier, shared by every leader loop's timeout accounting instead of each site re-deriving it.
    _prune_loop,
    _queue_caps_loop,
    _queue_depth_loop,
    _queue_partition_gauges_loop,
    _ratelimit_buckets_loop,
    _reservation_slots_loop,
    _sleep_interruptible,
    _stranded_jobs_loop,
    _sweep_loop,
)
from taskq.worker._registration import reregister_worker
from taskq.worker._transient import (
    PERMANENT_PG_REFUSALS,
    TRANSIENT_PG_ERRORS,
    UnexpectedLoopErrorGuard,
)
from taskq.worker.cron_loop import tick_cron
from taskq.worker.deps import (
    LeaderReloadFn,
    LeaderTerm,
    ReloadGate,
    WorkerDeps,
    _close_drained_conn,  # pyright: ignore[reportPrivateUsage]  # Why: the single gated drain shared with deps.reload_credentials so the inline and background leader drains cannot drift.
    _drain_old_conn,  # pyright: ignore[reportPrivateUsage]  # Why: the background dedicated-connection drain that reload_credentials uses for notify_conn.
    apply_keepalive_to_conn,
    open_dedicated_conn,
)

__all__ = [
    "ArchiveExpiryResult",
    "MaintenanceLeader",
    "PruneResult",
    "_build_retention_per_status",
    "_load_actor_retention_overrides",
    "_schedule_utc_to_cron",
    "archive_expiry_sweep",
    "cleanup_orphan_archive_attempts",
    "cleanup_stale_workers",
    "complete_stale_batches",
    "prune_terminal_jobs",
]

log: structlog.stdlib.BoundLogger = get_logger(__name__)
_WATCHDOG_INTERVAL_SECS: float = 5.0

#: How long a detached leader connection may stay in flight on a wire query
#: before retirement stops waiting and terminates it synchronously. The
#: grace is bounded by the episode's close timeout when that is shorter.
_DEMOTION_DRAIN_GRACE_SECS: float = 0.5

type _LeaderConnSlot = Literal["leader", "cron_conn", "leader_monitor_conn"]
type _DetachedLeaderConn = tuple[asyncpg.Connection, _LeaderConnSlot]

#: How much earlier than the server's ``expires_at`` this process stops
#: trusting its own term. The local window opens at the instant the renewal
#: attempt starts while the server's expiry is written after the round trip,
#: so this margin plus that round trip is the gap in which no process acts as
#: leader, the gap that makes the two windows unable to overlap. The effective
#: margin is capped at half the lease (see :func:`_leader_trusted_until`) so a
#: lease at the allowed 1.0 s minimum keeps a positive trust window.
_LEADER_TRUST_MARGIN_SECS: Final[float] = 1.0


def _leader_trusted_until(attempt_started: float, lease: float) -> float:
    """Monotonic instant at which a term won at *attempt_started* stops being trusted.

    The server's ``expires_at`` is stamped after the election round trip while
    this local window opens when the attempt started, leaving the margin plus
    that round trip as the gap in which neither the old nor a successor process
    acts as leader. At the allowed minimum lease (1.0 s) a flat 1.0 s margin
    would close the window the instant the attempt started and make a validly
    configured leader resign in a tight loop, so the margin is capped at half
    the lease. Any allowed lease therefore gets a positive window, while leases
    of 2.0 s and above keep the full 1.0 s margin unchanged (40 s default lease
    -> 39 s window; 1.0 s lease -> 0.5 s window).
    """
    margin = min(_LEADER_TRUST_MARGIN_SECS, lease * 0.5)
    return attempt_started + lease - margin


#: How many heartbeat intervals the recorded holder's ``last_seen_at`` ping may
#: be silent before its row is takeable. This is the horizon for a holder from
#: a release that does not lease, whose ping is the only liveness signal it
#: writes; a holder that does lease is additionally held by its own expiry,
#: which is never shorter (``resolved_leader_lease``), so this slack never
#: decides a leasing holder's fate. Four missed beats is the same slack the
#: jobs' lock leases carry (the ``lock_lease`` failed-beat-cascade
#: invariant,.
_PRE_LEASE_STALE_HEARTBEATS: Final[int] = 4

#: Share of the cron iteration's deadline added for the tick's UNWIND.
#: The managed transaction's ``__aexit__`` runs its ROLLBACK after the tick
#: body's own scope has expired, where that scope will never cancel again
#: - and against a stalled transport the ROLLBACK parks on asyncpg's pending
#: statement cancellation, whose reply is exactly what the stall is
#: holding, so the loop would park inside its own unwind with no timer at
#: all, and the session (transaction, cron locks) outlives the stall. The
#: share is ADDED to the iteration bound rather than carved out of the
#: tick body's, because the body's deadline is the pot the factory-grant
#: arithmetic inside tick_cron is sized from (its own write reserve,
#: ``_TICK_WRITE_RESERVE_FRACTION``, lives inside that pot); carving the
#: unwind out of it would starve a full-budget tick into the livelock that
#: reserve exists to prevent. Whatever of the share the iteration actually
#: spends is repaid from the loop's period at the bottom of the iteration,
#: so the stamp-to-stamp gap stays inside the ``timeout + period``
#: arithmetic the settings validator enforces at load time. The same
#: fraction-of-the-tick-budget idiom cron_loop.py uses for its reserves.
#: A healthy unwind needs a round trip or two; a slower one is cut, the
#: state is recorded unknown, and the next iteration's repair converges it.
#: The share is CAPPED at the loop's period, because the repayment below can
#: buy back at most one period: a share wider than the period (any deadline
#: above 10s at this fraction) widens the stamp-to-stamp gap past the
#: ``timeout + period`` model the validator enforces, and detector 2 force-exits
#: the worker mid-degradation - the failure the model exists to prevent. A
#: round trip or two fits far inside a second at every deadline, so the cap
#: costs the unwind nothing it needs.
_CRON_TICK_UNWIND_FRACTION: Final[float] = 0.1

#: The cron loop's 1.0s period - the most of an iteration the repayment at the
#: bottom of the loop can buy back, and so the cap on the unwind share.
_CRON_TICK_PERIOD_SECS: Final[float] = 1.0

#: How many consecutive deferred repairs of the cron conn may fail before the
#: loop gives up on the conn and hands leadership over. One failure class is a
#: cut while the transport cannot answer: the first buys one retry for the
#: transport to recover (the held reply clears asyncpg's pending-cancellation
#: state and the very next repair converges), and a second consecutive one
#: means no round trip can reach the conn at all - asyncpg parks every wire
#: operation on the pending statement cancellation whose reply the stall is
#: holding, and a cut of that park leaves a cancelled future that the next
#: operation raises as a spurious CancelledError rather than parking again -
#: so the only action left is terminate(), which needs no server reply. The
#: other class is any other repair error (a closed conn, a conn without
#: reset, a driver-side failure): the state is equally unknown, and a tick
#: that appears to succeed on that conn can be a nested SAVEPOINT of the
#: leaked transaction, so it counts too rather than being retried forever.
#: At the shipped defaults (5s deadline, 1s period) two failures bound the
#: leaked transaction's life to seconds instead of the process lifetime the
#: production incident showed.
_CRON_REPAIR_GIVE_UP_AFTER: Final[int] = 2

#: Claim or take over the lease. Zero rows returned means the role is not
#: this pod's to take, which is the ordinary follower state and not an error.
#: Concurrent takers serialise on the singleton row, so the loser re-evaluates
#: the conflict predicate against the winner's fresh expiry and gets zero rows.
#:
#: The insert side is deliberately unguarded: an absent row is the unclaimed
#: role, and claiming it must never consult anything a session can hold,
#: so the claim is a bare INSERT with no lock gate. A candidate
#: that dies between the courtesy lock attempt and this write, or a leader
#: whose resign lands while its session outlives the delete, leaves the lock
#: held with no row behind it; gating the insert on the lock would leave the
#: whole fleet unelectable until the server reaps that session. The conflict
#: predicate below is the only gate, and it alone protects a live holder.
#:
#: The recorded holder is displaced only once both of the liveness signals it
#: could have written have lapsed: the lease it chose (``$2``-derived
#: ``expires_at``) and its heartbeat ping (``last_seen_at``, within the
#: ``$3`` pre-lease slack). Either alone is insufficient, because the row can
#: be written by two protocols at once during a roll. A pod from a release
#: that does not lease names only four columns in its upsert, so its takeover
#: leaves the previous holder's ``expires_at`` in place: judging that row on
#: the expiry alone would declare a pod that is actively pinging the row
#: lapsed, and two processes would lead. Requiring the ping to have stopped
#: too costs nothing against the failover bound, the lease is never shorter
#: than the slack (``resolved_leader_lease``), so the expiry is always the
#: later of the two horizons for a pod that leases.
#:
#: The first arm lets the recorded holder refresh its own row (a new term,
#: not a renewal, the renewal fence is narrower). While the row names this
#: worker with a live lease no peer could legally have taken it, so the arm
#: cannot put a second leader on the row; what it buys is a cheap route back
#: for a holder that stepped down without its row lapsing (for example after
#: a dropped leader connection and reconnect, or a transient renewal failure
#: that spent the trust window), which would otherwise pay a whole lease's
#: lapse per occurrence. Scheduled and SIGHUP credential reloads on a running
#: leader rotate connections in place without stepping down.
_LEADER_ELECT_SQL_TEMPLATE: Final[str] = (
    'INSERT INTO "{schema}".maintenance_leader '
    "(singleton, worker_id, elected_at, last_seen_at, expires_at) "
    "VALUES (true, $1, clock_timestamp(), clock_timestamp(), "
    "clock_timestamp() + make_interval(secs => $2)) "
    "ON CONFLICT (singleton) DO UPDATE SET "
    "worker_id = EXCLUDED.worker_id, elected_at = EXCLUDED.elected_at, "
    "last_seen_at = EXCLUDED.last_seen_at, expires_at = EXCLUDED.expires_at "
    "WHERE maintenance_leader.worker_id = $1 "
    "OR ("
    "(maintenance_leader.expires_at IS NULL "
    "OR maintenance_leader.expires_at < clock_timestamp()) "
    "AND maintenance_leader.last_seen_at < clock_timestamp() - make_interval(secs => $3)"
    ") "
    "RETURNING elected_at, OLD.worker_id AS prev_worker_id"
)

#: How the row changed hands to the winner, read off the elect's own
#: ``RETURNING`` (PG 18 projects the pre-update row as ``OLD``):
#: ``elected`` a row that did not exist, ``refreshed`` this pod re-winning
#: its own row, ``took_over`` another pod's row. One statement answers it,
#: so a takeover is never misreported as a fresh election when a peer's
#: boot lands between the caller's read and its write.
type LeaderTransition = Literal["elected", "refreshed", "took_over"]

#: What the fenced resign DELETE actually did, read off its command tag:
#: ``deleted`` the row was handed back, ``confirmed_noop`` the database
#: answered ``DELETE 0`` (the row is not ours - a successor took it over,
#: or a prior attempt already resigned it), ``failed`` no trustworthy
#: confirmation arrived (no term to fence on, no wire to ride, the write
#: raised, or the command tag was unrecognized). :meth:`MaintenanceLeader.resign` reports only ``deleted`` as
#: ``True``; the stop-handover paths clear the resign fence on either
#: confirmed shape - both confirm nothing of ours is left on the row -
#: and keep it for the heartbeat-cadence retry on ``failed``.
type _ResignOutcome = Literal["deleted", "confirmed_noop", "failed"]


def _emits_scheduled_wake(backend: object) -> bool:
    """Whether *backend*'s ``scheduled_to_pending`` already emitted the wake.

    The shipped backends promote rows and NOTIFY (PG, inside the batch's own
    transaction) or set its in-process subscribers (the in-memory twin) as
    part of the sweep, so the leader must not repeat it. A third-party
    backend that only flips statuses keeps the leader's fallback NOTIFY: the
    attribute is opt-in, and its absence is read as "no wake emitted", the
    pre-existing behaviour.
    """
    # ``is True``: a test double's auto-created attribute is a Mock, which is
    # truthy but is not a declaration. Only an explicit True opts out of the
    # fallback NOTIFY.
    return getattr(backend, "scheduled_to_pending_emits_wake", False) is True


@dataclass(frozen=True, slots=True)
class LeaderElection:
    """A won election: the new term's fence and how the row changed hands."""

    elected_at: datetime
    transition: LeaderTransition
    previous_worker_id: UUID | None

    @classmethod
    def from_row(cls, row: "asyncpg.Record", worker_id: UUID) -> "LeaderElection":
        """Classify a `_LEADER_ELECT_SQL_TEMPLATE` row for *worker_id*."""
        previous = cast("UUID | None", row["prev_worker_id"])
        if previous is None:
            transition: LeaderTransition = "elected"
        elif previous == worker_id:
            transition = "refreshed"
        else:
            transition = "took_over"
        return cls(
            elected_at=cast(datetime, row["elected_at"]),
            transition=transition,
            previous_worker_id=previous,
        )


#: Renew, fenced on the term. Zero rows means the term is gone, taken over,
#: or lapsed at the server. A lapsed-but-untaken lease is deliberately not
#: renewable: the holder must re-elect through the same statement every peer
#: runs, so being the previous holder confers no advantage.
_LEADER_RENEW_SQL_TEMPLATE: Final[str] = (
    'UPDATE "{schema}".maintenance_leader '
    "SET last_seen_at = clock_timestamp(), "
    "expires_at = clock_timestamp() + make_interval(secs => $3) "
    "WHERE singleton = true AND worker_id = $1 AND elected_at = $2 "
    "AND expires_at >= clock_timestamp() "
    "RETURNING expires_at"
)

#: Step-down reasons that mean this pod's link to PG is what failed, mapped to
#: the default description of that failure. They carry the ``leader_conn_died``
#: kind alongside ``leadership_lost`` so a network or pool fault stays
#: distinguishable from an ordinary handover to a peer.
_LEADER_CONN_DEATH_REASONS: Final[Mapping[str, str]] = {
    "conn_lost": "leader_conn is unavailable while is_leader is set",
    "renew_failed": "the lease could not be renewed before the term lapsed",
    "probe_failed": "the leader monitor probe could not reach PG",
}

#: Hand the lease back at shutdown, fenced so a resign issued late (after a
#: takeover) cannot delete the successor's row.
_LEADER_RESIGN_SQL_TEMPLATE: Final[str] = (
    'DELETE FROM "{schema}".maintenance_leader '
    "WHERE singleton = true AND worker_id = $1 AND elected_at = $2"
)


def build_leader_lease_sql(schema: str) -> tuple[str, str, str]:
    """Render the elect / renew / resign statements for *schema*.

    Validates *schema* against the canonical identifier regex before
    formatting; asyncpg cannot bind identifiers as parameters.
    """
    require_schema(schema)
    return (
        _LEADER_ELECT_SQL_TEMPLATE.format(schema=schema),
        _LEADER_RENEW_SQL_TEMPLATE.format(schema=schema),
        _LEADER_RESIGN_SQL_TEMPLATE.format(schema=schema),
    )


_meter = get_meter()

# Guards _active_leaders against concurrent access: the OTel SDK reader
# thread invokes _observe_is_leader while the event-loop thread mutates the
# set via run() add/discard. Unsynchronized iteration raises RuntimeError:
# Set changed size during iteration. Same failure class as the _tick_age_cache
# race fixed in _watchdog.py.
_active_leaders_lock = threading.Lock()


def _observe_is_leader(options: CallbackOptions) -> Iterable[Observation]:
    with _active_leaders_lock:
        snapshot = list(_active_leaders)
    for leader in snapshot:
        yield Observation(
            1 if leader._deps.is_leader.is_set() else 0,  # pyright: ignore[reportPrivateUsage]  # Why: OTel gauge callback reads the authoritative is_leader state from WorkerDeps; the callback is at module scope to close over the gauge registry.
            {"worker_id": str(leader._worker_id)},  # pyright: ignore[reportPrivateUsage]  # Why: gauge callback needs worker_id for the observation label; the field is private by convention but accessible from module scope by design.
        )


_is_leader_gauge = _meter.create_observable_gauge(
    name="taskq.maintenance_leader.is_leader",
    description="1 on the elected leader pod, 0 elsewhere.",
    callbacks=[_observe_is_leader],
)


def _terminate_unpublished_conn(conn: asyncpg.Connection) -> None:
    """Best-effort synchronous close of a connection that was never published."""
    with contextlib.suppress(Exception):
        if not conn.is_closed():
            conn.terminate()


class _UnsetType:
    """Sentinel distinguishing an omitted optional argument from ``None``."""


_UNSET: Final = _UnsetType()


class _FactoryCallTimeoutError(TimeoutError):
    """The reload factory bound expired while building a leader connection."""


class _DiscardUnpublishedError(Exception):
    """Abort publication after a replacement was built without publishing it."""

    def __init__(self, *, existing: asyncpg.Connection | None = None) -> None:
        super().__init__()
        self.existing = existing


@dataclass(slots=True)
class _SlotRotation:
    """A published connection rotation and the generation it was published in."""

    old_conn: asyncpg.Connection
    new_conn: asyncpg.Connection
    demotion_count: int


class MaintenanceLeader:
    """Elected leader that runs watchdog, sweeps, cron, and prune loops."""

    def __init__(
        self,
        deps: WorkerDeps,
        worker_id: UUID,
        backend: Backend,
        *,
        clock: Clock,
        rate_limit_registry: RateLimitRegistry | None = None,
        actor_policies: Mapping[str, ActorFirePolicyLike] | None = None,
        cron_specs: Sequence[CronScheduleSpec] | None = None,
    ) -> None:
        self._deps = deps
        self._worker_id = worker_id
        self._backend = backend
        self._clock = clock
        # Declared fire defaults the cron tick stamps and enforces on its
        # fires (parity with the client enqueue path); None keeps the tick's
        # no-stamping behavior.
        self._actor_policies = actor_policies
        # The code's declared cron specs, for the takeover recovery. At
        # every leadership assumption the leader re-runs the stale
        # auto-disable recovery over these (the same predicates the boot
        # registration pass applies): during a mixed-version rolling
        # deploy the old leader's cron tick can auto-disable a schedule
        # after every new pod has booted, an unmarked (disabled_by=NULL)
        # write the boot pass has already finished matching, so the next
        # leadership change is the last moment the new code can revert it
        # without a full restart. None (tests, spec-less deployments) runs
        # no takeover pass.
        self._cron_specs = list(cron_specs) if cron_specs else []
        self._wf_emit_drain_lock = asyncio.Lock()
        # Tracks active wire operations on the leader-owned connections by
        # connection identity so a reload drain waits for them (bounded)
        # before closing a retired connection.
        self._conn_gate = ReloadGate()
        # Serializes individual wire calls on the current deps.leader_conn.
        # Strict leaf: nothing holding it acquires leader_conn_lock or
        # reload_lock, or awaits the connection gate.
        self._leader_conn_io_lock = asyncio.Lock()
        self._sweep_ctx = SweepContext(
            deps=deps,
            backend=backend,
            clock=clock,
            worker_id=worker_id,
            rate_limit_registry=rate_limit_registry,
            wf_emit_drain_lock=self._wf_emit_drain_lock,
        )
        self._leader_monitor_conn: asyncpg.Connection | None = None
        self._cron_conn: asyncpg.Connection | None = None
        # The (worker_id, elected_at) term this pod last found holding the
        # role while it lost an election, so contention distinguishes a
        # transition from the steady state of following one live peer.
        self._observed_holder: tuple[UUID, datetime] | None = None
        # The last election this pod won, kept past every demotion for
        # resign()'s fence.  ``stop_leading`` nulls ``deps.leader_term`` on
        # every mid-run step-down, so without this copy a leader that
        # demoted itself (the cron/monitor conn-death paths) and is then
        # torn down cannot fence its resign: the row it left behind lapses
        # only after a whole ``leader_lease``, stalling every successor by
        # exactly the wait resign exists to remove.  The fence stays sound
        # because the resign DELETE matches ``(worker_id, elected_at)``
        # exactly, a successor's takeover rewrites both, so a stale fence
        # deletes nothing.
        self._resign_fence: LeaderTerm | None = None
        # The first term of this pod's current won-but-unassumable episode:
        # a run of election wins whose dedicated-conn opens keep failing
        # Its ``trusted_until`` is the episode's whole trust
        # budget (the same window ``_renew_failed`` gives a renewing
        # leader to recover a transient failure before standing down),
        # because every re-win mints a fresh full window, so nothing
        # else bounds how long the pod can keep a row it cannot use.
        # Cleared by a successful assume (the pod can lead again) and by
        # an observed election loss (a peer holds the row now, the
        # episode is over, and a later win starts a fresh one with a
        # fresh budget); deliberately not cleared by the trust-spent
        # resign itself, so a pod that re-wins while still broken, with
        # no peer having taken the row in between, hands the row
        # straight back instead of buying another window.
        self._unassumable_anchor: LeaderTerm | None = None
        # Log-once latch for a refused courtesy advisory-lock probe: a
        # managed Postgres refusing ``pg_try_advisory_lock`` refuses it on
        # every election win for the life of the grants, so the warn is
        # emitted on the first refusal and re-armed only when a probe
        # succeeds again (the grant appearing is a new operational fact).
        self._advisory_lock_refused = False
        # The election-wake seam, one handler shape for both callers that
        # arm it: ``wake_election`` (this pod's own resign-broadcast seam)
        # sets it directly, and a peer's broadcast reaches the same object
        # through run()'s subscription, which re-points this field at the
        # backend registry's event for the run's life (see
        # ``_leader_wake_subscription``). Consumed by the loop's tick wait
        # and damped by ``_follower_park``; a stopping worker ignores it
        # (see ``wake_election``) - the shutdown-ordering contract in this
        # module's doc header.
        self._wake_event = asyncio.Event()
        # The worker-wide shutdown event the runtime exits on, bound for the
        # lifetime of one ``run(shutdown)`` or direct ``_election_loop(shutdown)``
        # call (None before either binds). Read alongside ``deps.shutdown_start_event`` so a
        # non-orchestrator ``shutdown.set()`` (an external set, a bare
        # cancel of ``_main``, a sibling crash, ``isolate_self``) also
        # moves this runtime into its stopping contract instead of
        # sleeping out a full tick - the shutdown-ordering contract in
        # this module's doc header.
        self._shutdown: asyncio.Event | None = None
        # Set for run()'s final resign/retirement on every exit, including an
        # exception with the shutdown event still unset. The reload hook stays
        # registered to block the standalone fallback, but must not rotate.
        self._tearing_down = False
        # Tracks the exact leader connection active inside an in-flight
        # _assume_leadership call so the election loop's exception handlers
        # classify staleness and fence cleanup against the connection that
        # actually failed (including after a same-generation rotation).
        self._assume_conn: asyncpg.Connection | None = None

    def _stop_events(self) -> tuple[asyncio.Event, ...]:
        """The distinct stop signals this runtime obeys, deduplicated.

        ``deps.shutdown_start_event`` is the early, narrow signal (the
        orchestrator or ``isolate_self`` arms it before any row is
        touched); the bound ``shutdown`` is the worker-wide exit event,
        which non-orchestrator paths fire without the orchestrator. A
        loop that raced only the first would sleep out a whole tick
        after the second. The bound event is skipped when it is absent
        (zero-arg direct callers) or the very object as the start event
        (tests alias them).
        """
        stop = self._deps.shutdown_start_event
        shutdown = self._shutdown
        if shutdown is None or shutdown is stop:
            return (stop,)
        return (stop, shutdown)

    def _stopping(self) -> bool:
        """Whether this worker's shutdown has begun.

        The stop signal is ``deps.shutdown_start_event`` - set by the
        shutdown orchestrator before its first phase touches a row, and
        by ``isolate_self`` on entry - OR the worker-wide ``shutdown``
        event bound by the running leader runtime, which non-orchestrator
        paths (an external ``shutdown_event.set()``, a bare cancel of
        ``_main``, a sibling crash, ``isolate_self``'s finally) fire
        without the orchestrator. Everything the
        no-leadership-while-stopping invariant needs hangs off this one
        predicate: the election park, the mid-elect hand-back, the wake
        refusal.
        """
        if self._deps.shutdown_start_event.is_set():
            return True
        shutdown = self._shutdown
        return shutdown is not None and shutdown.is_set()

    @contextlib.asynccontextmanager
    async def _use_leader_conn(
        self, conn: asyncpg.Connection
    ) -> AsyncGenerator[asyncpg.Connection, None]:
        """Guard one wire operation on *conn* against a concurrent rotation.

        The gate hold is entered synchronously before waiting for the IO lock
        so a reload draining *conn* cannot close it while this caller is
        queued behind another wire operation.
        """
        with self._conn_gate.hold(conn):
            async with self._leader_conn_io_lock:
                yield conn

    def _demotion_count(self) -> int:
        """The leadership generation; a plain-event deps stand-in has no ledger."""
        return int(getattr(self._deps.is_leader, "demotion_count", 0))

    def _conn_or_generation_changed(
        self,
        conn: asyncpg.Connection | None,
        demotion_count: int | None,
    ) -> bool:
        if demotion_count is not None and self._demotion_count() != demotion_count:
            return True
        return conn is not None and self._deps.leader_conn is not conn

    def _is_stale_internal_client_error(self, exc: BaseException, *, stale: bool) -> bool:
        """Whether *exc* is expected protocol teardown on a stale slot/generation.

        ``InternalClientError`` is deliberately not in ``TRANSIENT_PG_ERRORS``:
        on a live connection it is a canary for a ``_conn_gate`` bypass and
        must stay loud. On a slot or generation already retired, however, it
        is the ordinary asyncpg report of a wire result arriving after close
        began and must stay quiet.
        """
        return stale and isinstance(exc, asyncpg.InternalClientError)

    def wake_election(self) -> None:
        """Request an immediate election attempt (the resign-broadcast seam).

        A hint, never a command: the loop still runs every gate it runs
        on its ordinary cadence. A worker whose shutdown has begun
        IGNORES the wake - no attempt, no win, no lease - the shutdown
        ordering contract in this module's doc header. Safe to call from
        any task on this loop; the wake is consumed by the election
        loop's park wait (``_follower_park``), which damps it by
        ``leader_wake_jitter`` - and refuses it outright while stopping,
        the same refusal this arm-time gate makes.
        """
        if self._stopping():
            log.debug(
                "election-wake-ignored-stopping",
                kind="election_wake_ignored_stopping",
                worker_id=str(self._worker_id),
            )
            return
        self._wake_event.set()

    async def _wait_next_tick(self, seconds: float) -> bool:
        """Wait out one election tick, cut short by a stop signal or a wake.

        Why the waits race at all: the stop handover is due at shutdown
        START (before the job drain), and a follower woken by the resign
        broadcast must attempt now, not a heartbeat later - a plain
        ``asyncio.sleep`` would charge both to the tick cadence. The
        wait tasks are always reaped (the ``_watchdog_loop`` idiom), so
        a wake racing a stop leaks nothing. The wake is consumed even
        when a stop wins the race: a stale wake must not outlive the
        tick it interrupted.

        Returns whether a WAKE (not a stop signal, not the ordinary tick)
        ended the wait - ``_follower_park`` damps only a woken park, and
        a wake that raced a stop to a tie is refused there, never
        damped into a fast re-elect.
        """
        wake = self._wake_event
        if self._stopping():
            return False
        if wake.is_set():
            wake.clear()
            return True
        try:
            # The tick's own cadence is the wait's timeout, not a competing
            # sleep task: one cancel-all-then-reap implementation serves
            # every bounded wait in this class.
            await self._wait_for_any(*self._stop_events(), wake, timeout=seconds)
        finally:
            # The clear survives even the cancel path (a wake consumed by
            # nobody is a lost signal; the event's state belongs to the
            # loop, not the task).
            woken = wake.is_set()
            wake.clear()
        return woken

    async def _wait_for_any(
        self,
        *events: asyncio.Event,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: a bounded wait is the point - the tick cadence and wake jitter are per-call deadlines, not an enclosing asyncio.timeout scope; the repo's established wait-helper shape.
    ) -> None:
        """Delegate to the shared bounded waiter (see ``_leader_shared``)."""
        await _wait_for_any(*events, timeout=timeout)

    async def _park_while_not_leading(
        self, shutdown: asyncio.Event, *, liveness_name: str | None = None
    ) -> None:
        """Delegate to the shared follower park (see ``_leader_shared``)."""
        await _park_while_not_leading(self._deps, shutdown, liveness_name=liveness_name)

    async def _follower_park(self) -> None:
        """Park one election cycle: a heartbeat tick, or a peer's resign wake.

        The heartbeat tick is the cadence every bound in this module's
        header table is written against. The resign broadcast is a HINT
        layered on top, never the authority: when a peer's graceful
        hand-back NOTIFY lands, the park returns early and the next cycle
        re-runs the same fenced elect immediately, damped by a small
        uniform jitter (``leader_wake_jitter``) so a waking fleet does not
        land on the row in the same millisecond. Every way the hint can
        fail - the listener disabled (the poll fallback never sets the
        event), a dropped or malformed broadcast, this pod mid-bootstrap
        with no subscriber registered yet - just sleeps the full tick,
        which is the pre-wake behavior and the bound that holds for a
        killed leader.

        Why the single wake event (one handler shape for both callers):
        the peer broadcast reaches ``_wake_event`` through run()'s
        subscription (the backend registry's event, see
        ``_leader_wake_subscription``) and this pod's own seam
        (``wake_election``) arms the same object - so the stopping
        refusal cannot be routed around by choosing a door. It is
        enforced at both doors anyway: the arm (``wake_election`` refuses
        while stopping) and the consume (a woken park REFUSED below while
        stopping - no damping sleep, no fast re-elect; the loop's
        top-of-loop gate stays the one authority on the
        shutdown-ordering contract, and the next iteration parks
        attempt-free).

        A wake that lands while this pod is mid-cycle stays set and wakes
        the next park immediately: at most one extra fenced elect per
        broadcast, which against a row already taken matches nothing and
        parks again - there is no spin, the event is cleared once per wake.
        """
        woken = await self._wait_next_tick(self._deps.settings.heartbeat_interval)
        if not woken or self._stopping():
            return
        jitter = float(self._deps.settings.leader_wake_jitter)
        if jitter > 0.0:
            # Why uniform: non-crypto timing jitter, the same use as the
            # notify reconnect backoff's multiplicative jitter (notify.py),
            # not a secret.
            delay = random.uniform(0.0, jitter)  # noqa: S311
            # Bounded on the stop signals, not a bare sleep: a shutdown
            # landing mid-damping exits the park immediately (either stop
            # signal, or the tick bound if none is set - the pre-wake
            # behavior for a loop with no bound signals).
            await self._wait_for_any(*self._stop_events(), timeout=delay)

    def _demote(self) -> None:
        """Stop being the leader, synchronously and before anything can await.

        Every path that gives up the role calls this before retiring its
        connections. It must remain synchronous: whole-role retirement calls
        it in the same ``leader_conn_lock`` critical section that detaches the
        courtesy-lock and dedicated connections, with no await between those
        state changes. Their bounded retirement (which can park on a dead PG)
        runs outside the lock, and a peer that wins the row during that
        suspension may take the row legitimately. Anything still reading
        ``leading()`` as true meanwhile would be a second leader.
        """
        # The flag backs the leader gauge, /metrics, and the health report;
        # the term is what every leader-gated loop consults per iteration.
        self._deps.stop_leading()
        # Why here, and why empty rather than zero: queue depth, reservation
        # slots and stranded jobs are sampled only by the leader's sweep
        # loops, so a demoted process that keeps its last sample keeps
        # exporting numbers it no longer has any authority over - during a
        # failover, which is exactly when those dashboards are being read.
        # An observable gauge whose callback yields nothing produces no data
        # point, so the series goes stale and the new leader's is the only
        # one answering; exporting a 0 would instead be an active claim that
        # the queue is empty, silencing depth alerts and corrupting any
        # cross-pod sum/min. Cleared with the flag rather than after the
        # bounded closes that follow demotion, which can park for seconds on
        # a dead PG; if the election loop re-elects during that suspension
        # the sweep loops repopulate on their next tick.
        # The backlog gauges (jobs-by-status, oldest due age) are deliberately
        # not in this list: _backlog_detection_loop samples them on every
        # worker, so a demoted process keeps full authority over its own
        # series and clearing them would mute the detectors under the exact
        # leadership failure they exist to expose.
        update_queue_depth_cache({})
        update_queue_depth_by_status_cache({})
        update_queue_live_workers_cache({})
        update_queue_utilization_cache({})
        update_queue_paused_cache({})
        update_queue_paused_age_cache({})
        update_reservation_slots_cache({})
        # The queue-only partition gauges are the same leader-sample
        # authority: a demoted process that kept them would export a frozen
        # tenant-partition count under a leader that no longer reads the slot
        # table, so they clear to ABSENT with the other reservation samples.
        clear_queue_partition_cache()
        # The run-coupled hold split is the same leader-sample authority, and it
        # clears to ABSENT rather than zero: a demoted process exporting zeros
        # would assert that no run holds any seat, under a leader that no longer
        # samples them.
        clear_run_reservations_cache()
        update_stranded_jobs_cache({})
        # The cancel-pending gauge is the same leader-sample authority
        # (the queue-depth loop's read): a demoted process that kept its
        # last level would claim cancels were in flight under a leader
        # that no longer samples them. None, not zero — an empty gauge
        # yields no data point, the empty-not-zero discipline the
        # lease-TTL gauge follows at this same demotion site.
        update_cancel_pending_cache(None)
        # Same authority loss for the dead-letter gauges: depth and
        # oldest-episode age are the leader's own reads of the episode
        # table, so a demoted process that kept them would export a frozen
        # triage backlog (and a frozen age) under a leader that no longer
        # samples it. None, not zero — an empty gauge yields no data point,
        # the same empty-not-zero discipline as the cancel gauge above.
        update_dead_letter_cache(None, None)
        # The prune-backlog pair is the same leader-read authority: a demoted
        # process exporting a frozen backlog would claim the prune still owed
        # exactly that work under a leader that no longer samples it.
        update_dead_letter_prune_backlog_cache(None, None)
        # Same authority loss for the bucket-tokens gauge: the peek is
        # the leader's own read of the stores, and a frozen level would
        # outlive the demotion that ended its sampling.
        update_ratelimit_bucket_tokens_cache({})
        # The sweep-health stamps (last success, batch size) are leader-loop
        # samples and lose authority with the rest: a demoted process
        # exporting frozen stamps reports a degraded maintenance view forever
        # after an ordinary failover, and its frozen sweep_last_success
        # series pages promotion-stalled while the new leader promotes fine.
        _otel.clear_sweep_health_caches()
        # Same authority loss for the lease-TTL gauge: the stamp claims a
        # lease this process no longer holds, and a frozen one masks the
        # failover the gauge exists to make visible.
        _otel.clear_leader_lease_expires_in_seconds()
        # Clear both leader-sampled disabled-schedule gauges to absent (None)
        # so a demoted pod stops exporting stale cron counts rather than
        # claiming 0 over a table it no longer samples.
        _otel.clear_disabled_schedules_count()
        # The skip-depth gauge is likewise sampled only by the leader's cron
        # tick; its own contract makes the series absent on a non-leader.
        _otel.clear_cron_slots_behind_cache()
        # Clear the leader-sampled wf-progress rollup to absent so a demoted
        # pod never keeps serving a frozen state="blocked" count after recovery
        # on the new leader.
        update_wf_progress_cache({})

    def _detach_leader_conns(
        self,
        slots: Iterable[_LeaderConnSlot],
        *,
        reason: str | None = None,
    ) -> list[_DetachedLeaderConn]:
        """Synchronously detach leader-owned connection slots under the lock.

        Callers hold ``leader_conn_lock`` and perform no I/O here. Each
        requested slot is captured, nulled and its active lease released
        before any drain or close runs outside the lock, so a concurrent
        reopen can publish a replacement immediately while the detached
        connections retire. Caller-owned ``leader_conn`` is abandoned without
        closing or terminating it, per the ownership contract.
        """
        detached: list[_DetachedLeaderConn] = []
        for slot in slots:
            if slot == "leader":
                conn = self._deps.leader_conn
                if conn is None:
                    continue
                self._deps.leader_conn = None
                self._release_conn_lease("leader")
                if self._deps.owns_leader_conn:
                    if not conn.is_closed():
                        detached.append((conn, "leader"))
                else:
                    log.warning(
                        "leader-conn-abandoned-caller-owned",
                        kind="leader_conn_abandoned_caller_owned",
                        worker_id=str(self._worker_id),
                        reason=reason,
                    )
                continue
            if slot == "cron_conn":
                conn = self._cron_conn
                self._cron_conn = None
            else:
                conn = self._leader_monitor_conn
                self._leader_monitor_conn = None
            if conn is None:
                continue
            self._release_conn_lease(slot)
            if not conn.is_closed():
                detached.append((conn, slot))
        return detached

    async def _retire_detached_conns(
        self,
        detached: Sequence[_DetachedLeaderConn],
        *,
        mid_run: bool,
        close_timeout: float,
    ) -> None:
        """Drain or terminate detached leader connections outside the lock.

        Called only after :meth:`_detach_leader_conns` released the slots and
        leases under ``leader_conn_lock``. Every connection shares one
        monotonic episode deadline and is drained concurrently through
        ``self._conn_gate`` up to a bounded grace period: an idle connection
        closes gracefully within the remaining episode budget, while one still
        held after the grace is terminated synchronously rather than closed
        under an in-flight wire query. Cancellation terminates every still-open
        detached connection before propagating.
        """
        if not detached:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + close_timeout
        grace = min(close_timeout, _DEMOTION_DRAIN_GRACE_SECS)
        family: CloseEventFamily = "mid_run" if mid_run else "teardown"

        def terminate_open(conn: asyncpg.Connection) -> None:
            with contextlib.suppress(Exception):
                if not conn.is_closed():
                    conn.terminate()

        async def retire_one(conn: asyncpg.Connection, label: _LeaderConnSlot) -> None:
            try:
                if conn.is_closed():
                    return
                drain_budget = min(grace, max(0.0, deadline - loop.time()))
                quiet = await self._conn_gate.await_quiet(conn, drain_timeout=drain_budget)
                if conn.is_closed():
                    return
                if not quiet:
                    log_conn_timeout_terminating(label, drain_budget, family=family, phase="drain")
                    terminate_open(conn)
                    return
                remaining = deadline - loop.time()
                if remaining <= 0:
                    log_conn_timeout_terminating(label, close_timeout, family=family, phase="close")
                    terminate_open(conn)
                    return
                await close_conn_bounded(conn, label, remaining, family=family)
            except asyncio.CancelledError:
                terminate_open(conn)
                raise

        try:
            if len(detached) == 1:
                await retire_one(*detached[0])
            else:
                await asyncio.gather(*(retire_one(conn, label) for conn, label in detached))
        except asyncio.CancelledError:
            for conn, _label in detached:
                terminate_open(conn)
            raise

    async def _close_leader_owned_conns(
        self,
        *,
        mid_run: bool = True,
        expected_cron_conn: asyncpg.Connection | None = None,
        expected_demotion_count: int | None = None,
    ) -> None:
        """Demote, detach the dedicated conns, then retire them bounded.

        Two call contexts: mid-run demotion (watchdog/election/cron
        conn-died paths - the default ``mid_run=True``, the ``conn-close-*``
        alert family) and ``run()``'s finally (final teardown - passes
        ``mid_run=False`` for the ``conn-teardown-close-*`` family), so an
        ordinary shutdown never pages as an unexpected mid-run close
        timeout. Demotion and slot/lease detachment happen atomically under
        ``leader_conn_lock``; the drain and close run outside it.

        The optional fences reject a stale caller: when a reload already
        rotated ``cron_conn`` or leadership already turned over, the call is
        a no-op so the replacement generation stays untouched.
        """
        async with self._deps.leader_conn_lock:
            if expected_cron_conn is not None and self._cron_conn is not expected_cron_conn:
                return
            if expected_demotion_count is not None and (
                self._demotion_count() != expected_demotion_count
            ):
                return
            self._demote()
            detached = self._detach_leader_conns(("cron_conn", "leader_monitor_conn"))
        await self._retire_detached_conns(
            detached,
            mid_run=mid_run,
            close_timeout=CLOSE_TIMEOUT_SECS,
        )

    def _release_conn_lease(self, slot: str) -> None:
        """Stop a closed leader-owned connection from capping the cadence."""
        factory = self._deps.leader_conn_factory
        if factory is not None:
            release_active_lease(factory, slot)

    async def _build_unpublished_conn(
        self,
        factory: Callable[[], Awaitable[asyncpg.Connection]] | None,
        *,
        label: str,
        validate_postgres: bool,
        factory_timeout: float | None = None,
    ) -> asyncpg.Connection:
        """Build and validate a leader-owned connection without publishing it.

        Callers run this outside ``leader_conn_lock`` inside
        ``rollback_unpublished_lease`` on a staged slotted *factory*, then
        acquire ``leader_conn_lock`` only for synchronous state recheck,
        publication and lease promotion.
        """
        if factory is not None:
            conn: asyncpg.Connection | None = None
            timeout = (
                float(self._deps.settings.reload_factory_timeout)
                if factory_timeout is None
                else float(factory_timeout)
            )
            deadline = asyncio.timeout(timeout)
            try:
                async with deadline:
                    conn = await factory()
            except TimeoutError as exc:
                if conn is not None:
                    conn.terminate()
                if deadline.expired():
                    raise _FactoryCallTimeoutError(str(exc)) from exc
                raise
            except BaseException:
                if conn is not None:
                    conn.terminate()
                raise
            assert conn is not None
            # Why: the factory path bypasses open_dedicated_conn, so the
            # worker's keepalive policy must be applied here - the factory
            # owns the credential, TaskQ owns the socket policy.
            if self._deps.settings.pg_tcp_keepalive:
                apply_keepalive_to_conn(conn, label=label)
        else:
            dsn = self._deps.settings.pg_dsn_direct
            if dsn is None:
                # Why: open_worker_deps validates this at startup, so None here
                # means deps were built by hand - fail fast instead of letting
                # asyncpg.connect(str(None)) dns-retry the host "None" forever.
                if label == "leader":
                    raise RuntimeError(
                        "no leader_conn_factory and pg_dsn_direct is None - "
                        "cannot rebuild leader connection"
                    )
                raise RuntimeError(
                    f"no leader_conn_factory and pg_dsn_direct is None - cannot rebuild {label}"
                )
            conn = await open_dedicated_conn(
                str(dsn),
                label=label,
                apply_keepalive=self._deps.settings.pg_tcp_keepalive,
                command_timeout=self._deps.settings.dispatcher_command_timeout,
                connect_timeout=self._deps.settings.pg_connect_timeout,
                direct_tls=self._deps.settings.pg_direct_tls,
            )
        if validate_postgres:
            try:
                async with asyncio.timeout(self._deps.settings.pg_connect_timeout):
                    require_supported_pg(
                        await probe_pg_capabilities(
                            conn,
                            prefer_sql=role_reaches_pooler(self._deps.settings, direct_role=True),
                        ),
                        context="during leader connection open",
                    )
            except asyncio.CancelledError:
                conn.terminate()
                raise
            except BaseException:
                await close_conn_bounded(conn, "leader-rejected", CLOSE_TIMEOUT_SECS)
                raise
        return conn

    @contextlib.asynccontextmanager
    async def _lock_for_publish(self, conn: asyncpg.Connection) -> AsyncGenerator[None, None]:
        """Acquire ``leader_conn_lock`` for synchronous publication of *conn*.

        Terminates *conn* and propagates ``CancelledError`` if the task is
        cancelled while waiting for the lock or before publication so the
        enclosing ``rollback_unpublished_lease`` always unwinds cleanly.
        """
        try:
            await self._deps.leader_conn_lock.acquire()
        except BaseException:
            _terminate_unpublished_conn(conn)
            raise
        current_task = asyncio.current_task()
        if current_task is not None and current_task.cancelling():
            self._deps.leader_conn_lock.release()
            _terminate_unpublished_conn(conn)
            raise asyncio.CancelledError
        try:
            yield
        finally:
            self._deps.leader_conn_lock.release()

    def _get_dedicated_conn(self, label: str) -> asyncpg.Connection | None:
        if label == "leader_monitor_conn":
            return self._leader_monitor_conn
        if label == "cron_conn":
            return self._cron_conn
        return None

    def _set_dedicated_conn(self, label: str, conn: asyncpg.Connection) -> None:
        if label == "leader_monitor_conn":
            self._leader_monitor_conn = conn
        elif label == "cron_conn":
            self._cron_conn = conn

    async def _open_leader_conn(
        self,
        *,
        expected_prior: asyncpg.Connection | _UnsetType | None = _UNSET,
    ) -> asyncpg.Connection:
        """Open, validate and publish the leader advisory-lock connection.

        Uses ``deps.leader_conn_factory`` when set (credential-provider-backed
        deployments - AAD/AWS/Vault), so reconnection after a drop re-fetches a
        fresh credential rather than falling back to a stale/absent DSN. Falls
        back to ``open_dedicated_conn`` with the DSN only when no factory is
        available.

        The factory call and capability probe run outside ``leader_conn_lock``
        under a staged lease slot so a slow token endpoint or database probe
        cannot stall demotion or teardown. ``leader_conn_lock`` is held only
        for synchronous state recheck, publication and lease promotion; if a
        concurrent reload already published a live connection, the duplicate
        build is terminated, its staged lease is rolled back, and the live
        connection is returned.
        """
        async with self._deps.leader_conn_lock:
            current = self._deps.leader_conn
            if (
                not isinstance(expected_prior, _UnsetType)
                and current is not expected_prior
                and current is not None
                and not current.is_closed()
            ):
                return current
            prior = current
            declared = self._deps.leader_conn_factory
        staging_slot = object()
        factory = None if declared is None else with_lease_slot(declared, staging_slot)
        conn: asyncpg.Connection | None = None
        try:
            with rollback_unpublished_lease(factory):
                conn = await self._build_unpublished_conn(
                    factory,
                    label="leader",
                    validate_postgres=True,
                )
                async with self._lock_for_publish(conn):
                    current = self._deps.leader_conn
                    if current is not None and not current.is_closed() and current is not prior:
                        raise _DiscardUnpublishedError(existing=current)
                    self._deps.leader_conn = conn
                    if factory is not None:
                        promote_lease_slot(factory, "leader")
                    return conn
        except _DiscardUnpublishedError as discard:
            assert discard.existing is not None
            assert conn is not None
            _terminate_unpublished_conn(conn)
            return discard.existing

    async def _open_dedicated_conn(self, label: str) -> asyncpg.Connection:
        """Open and publish a leader-owned dedicated connection (monitor / cron).

        Uses ``deps.leader_conn_factory`` when set so the same credential
        source is used for all leader connections. Falls back to
        ``open_dedicated_conn`` with the DSN otherwise.

        Builds outside ``leader_conn_lock`` on a staged lease slot and holds
        the lock only for synchronous state recheck, publication and lease
        promotion.
        """
        async with self._deps.leader_conn_lock:
            prior = self._get_dedicated_conn(label)
            declared = self._deps.leader_conn_factory
        staging_slot = object()
        factory = None if declared is None else with_lease_slot(declared, staging_slot)
        conn: asyncpg.Connection | None = None
        try:
            with rollback_unpublished_lease(factory):
                conn = await self._build_unpublished_conn(
                    factory,
                    label=label,
                    validate_postgres=False,
                )
                async with self._lock_for_publish(conn):
                    current = self._get_dedicated_conn(label)
                    if current is not None and not current.is_closed() and current is not prior:
                        raise _DiscardUnpublishedError(existing=current)
                    self._set_dedicated_conn(label, conn)
                    if factory is not None:
                        promote_lease_slot(factory, label)
                    return conn
        except _DiscardUnpublishedError as discard:
            assert discard.existing is not None
            assert conn is not None
            _terminate_unpublished_conn(conn)
            return discard.existing

    def _make_reload_hook(self) -> LeaderReloadFn:
        async def reload_connections(
            *, drain_timeout: float, factory_timeout: float
        ) -> tuple[list[str], list[str]]:
            return await self._reload_connections(
                expected_hook=reload_connections,
                drain_timeout=drain_timeout,
                factory_timeout=factory_timeout,
            )

        return reload_connections

    async def _reload_connections(
        self,
        *,
        expected_hook: LeaderReloadFn,
        drain_timeout: float,
        factory_timeout: float,
    ) -> tuple[list[str], list[str]]:
        """Rotate the leader-owned connections in place for a credential reload.

        Each slot builds and probes outside ``leader_conn_lock``, acquires the
        lock only to recheck state, publish the replacement and promote its
        lease, then drains the retired connection outside the lock. A per-slot
        failure leaves that slot's live connection and leadership untouched,
        logs once, and lets the remaining slots rotate.
        """
        reloaded: list[str] = []
        failed: list[str] = []

        def get_leader() -> asyncpg.Connection | None:
            return self._deps.leader_conn

        def publish_leader(conn: asyncpg.Connection) -> None:
            self._deps.leader_conn = conn

        def get_monitor() -> asyncpg.Connection | None:
            return self._leader_monitor_conn

        def publish_monitor(conn: asyncpg.Connection) -> None:
            self._leader_monitor_conn = conn

        def get_cron() -> asyncpg.Connection | None:
            return self._cron_conn

        def publish_cron(conn: asyncpg.Connection) -> None:
            self._cron_conn = conn

        leader_rotation = await self._rotate_slot_and_record(
            lease_slot="leader",
            resource_label="leader_conn",
            current=get_leader,
            publish=publish_leader,
            require_leading=False,
            expected_hook=expected_hook,
            factory_timeout=factory_timeout,
            reloaded=reloaded,
            failed=failed,
        )
        if leader_rotation is not None:
            await _close_drained_conn(
                leader_rotation.old_conn,
                "leader",
                drain_timeout,
                gate=self._conn_gate,
            )
            await self._restore_courtesy_lock_after_rotation(
                leader_rotation.new_conn, leader_rotation.demotion_count
            )

        monitor_rotation = await self._rotate_slot_and_record(
            lease_slot="leader_monitor_conn",
            resource_label="leader_monitor_conn",
            current=get_monitor,
            publish=publish_monitor,
            require_leading=True,
            expected_hook=expected_hook,
            factory_timeout=factory_timeout,
            reloaded=reloaded,
            failed=failed,
        )
        if monitor_rotation is not None:
            _drain_old_conn(
                monitor_rotation.old_conn,
                "leader_monitor_conn",
                drain_timeout,
                gate=self._conn_gate,
            )

        cron_rotation = await self._rotate_slot_and_record(
            lease_slot="cron_conn",
            resource_label="cron_conn",
            current=get_cron,
            publish=publish_cron,
            require_leading=True,
            expected_hook=expected_hook,
            factory_timeout=factory_timeout,
            reloaded=reloaded,
            failed=failed,
        )
        if cron_rotation is not None:
            _drain_old_conn(
                cron_rotation.old_conn,
                "cron_conn",
                drain_timeout,
                gate=self._conn_gate,
            )

        return reloaded, failed

    async def _rotate_slot_and_record(
        self,
        *,
        lease_slot: str,
        resource_label: str,
        current: Callable[[], asyncpg.Connection | None],
        publish: Callable[[asyncpg.Connection], None],
        require_leading: bool,
        expected_hook: LeaderReloadFn,
        factory_timeout: float,
        reloaded: list[str],
        failed: list[str],
    ) -> _SlotRotation | None:
        try:
            rotation = await self._rotate_conn_slot(
                lease_slot=lease_slot,
                current=current,
                publish=publish,
                require_leading=require_leading,
                expected_hook=expected_hook,
                factory_timeout=factory_timeout,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._log_slot_reload_failure(resource_label, exc, factory_timeout)
            failed.append(resource_label)
            return None
        if rotation is not None:
            reloaded.append(resource_label)
        return rotation

    def _log_slot_reload_failure(
        self,
        resource_label: str,
        exc: Exception,
        factory_timeout: float,
    ) -> None:
        declared = self._deps.leader_conn_factory
        provider = credential_provider_of(declared) if declared is not None else None
        provider_name = type(provider).__name__ if provider is not None else None
        if isinstance(exc, _FactoryCallTimeoutError):
            source = f" ({provider_name})" if provider_name is not None else ""
            log.warning(
                "credential-reload-resource-failed",
                kind="credential_reload_resource_failed",
                resource=resource_label,
                timeout_s=factory_timeout,
                provider=provider_name,
                error=(
                    f"leader connection factory{source} did not return within {factory_timeout}s"
                ),
            )
            return
        log.warning(
            "credential-reload-resource-failed",
            kind="credential_reload_resource_failed",
            resource=resource_label,
            provider=provider_name,
            error=repr(exc),
        )

    async def _rotate_conn_slot(
        self,
        *,
        lease_slot: str,
        current: Callable[[], asyncpg.Connection | None],
        publish: Callable[[asyncpg.Connection], None],
        require_leading: bool,
        expected_hook: LeaderReloadFn,
        factory_timeout: float,
    ) -> _SlotRotation | None:
        async with self._deps.leader_conn_lock:
            if self._stopping() or self._tearing_down:
                return None
            if not self._deps.owns_leader_conn:
                return None
            if self._deps.leader_reload_fn is not expected_hook:
                return None
            if require_leading and not self._deps.is_leader.is_set():
                return None
            old_conn = current()
            if old_conn is None:
                return None
            declared_factory = self._deps.leader_conn_factory
            if declared_factory is None:
                return None
            start_gen = self._demotion_count()
        staging_slot = object()
        factory = with_lease_slot(declared_factory, staging_slot)
        new_conn: asyncpg.Connection | None = None
        try:
            with rollback_unpublished_lease(factory):
                new_conn = await self._build_unpublished_conn(
                    factory,
                    label=lease_slot,
                    validate_postgres=lease_slot == "leader",
                    factory_timeout=factory_timeout,
                )
                async with self._lock_for_publish(new_conn):
                    still_valid = (
                        not self._stopping()
                        and not self._tearing_down
                        and self._deps.owns_leader_conn
                        and self._deps.leader_reload_fn is expected_hook
                        and current() is old_conn
                        and self._demotion_count() == start_gen
                        and (not require_leading or self._deps.is_leader.is_set())
                    )
                    if not still_valid:
                        raise _DiscardUnpublishedError
                    publish(new_conn)
                    promote_lease_slot(factory, lease_slot)
                    return _SlotRotation(
                        old_conn=old_conn,
                        new_conn=new_conn,
                        demotion_count=start_gen,
                    )
        except _DiscardUnpublishedError:
            assert new_conn is not None
            _terminate_unpublished_conn(new_conn)
            return None

    def _still_leading_on(self, conn: asyncpg.Connection, demotion_count: int) -> bool:
        return (
            self._deps.is_leader.is_set()
            and self._deps.leader_conn is conn
            and self._demotion_count() == demotion_count
            and not self._stopping()
        )

    async def _restore_courtesy_lock_after_rotation(
        self, new_leader: asyncpg.Connection, demotion_count: int
    ) -> None:
        if not self._still_leading_on(new_leader, demotion_count):
            return
        try:
            async with asyncio.timeout(self._deps.settings.dispatcher_command_timeout):
                async with self._use_leader_conn(new_leader):
                    if not self._still_leading_on(new_leader, demotion_count):
                        return
                    got = await self._try_election_lock(conn=new_leader)
        except TimeoutError:
            got = False
        if not got:
            log.info(
                "leader-advisory-lock-unavailable",
                kind="leader_advisory_lock_unavailable",
                worker_id=str(self._worker_id),
            )

    async def run(self, shutdown: asyncio.Event) -> None:
        with _active_leaders_lock:
            _active_leaders.add(self)
        reload_fn: LeaderReloadFn | None = None
        prior_shutdown = self._shutdown
        self._shutdown = shutdown
        try:
            workflows_enabled = self._deps.settings.workflows_enabled
            if not self._deps.settings.leader_enabled:
                log.info(
                    "leader-election-disabled",
                    kind="leader_election_disabled",
                    worker_id=str(self._worker_id),
                    workflows_enabled=workflows_enabled,
                )
                async with asyncio.TaskGroup() as tg:
                    tg.create_task(self._sweep_loop(shutdown), name="leader.sweep")
                    tg.create_task(
                        self._backlog_detection_loop(shutdown), name="leader.backlog_detection"
                    )
                    await shutdown.wait()
            else:
                if not workflows_enabled:
                    log.info(
                        "workflows-disabled",
                        kind="workflows_disabled",
                        worker_id=str(self._worker_id),
                    )
                if self._deps.owns_leader_conn and self._deps.leader_conn_factory is not None:
                    reload_fn = self._make_reload_hook()
                    self._deps.leader_reload_fn = reload_fn
                async with self._leader_wake_subscription(), asyncio.TaskGroup() as tg:
                    tg.create_task(self._election_loop(shutdown), name="leader.election")
                    tg.create_task(self._watchdog_loop(shutdown), name="leader.watchdog")
                    tg.create_task(
                        self._scheduled_wake_loop(shutdown), name="leader.scheduled_wake"
                    )
                    tg.create_task(self._cron_loop(shutdown), name="leader.cron")
                    tg.create_task(self._sweep_loop(shutdown), name="leader.sweep")
                    if workflows_enabled:
                        tg.create_task(
                            self._wf_emit_capacity_drain_loop(shutdown),
                            name="leader.wf_emit_capacity",
                        )
                    tg.create_task(self._prune_loop(shutdown), name="leader.prune")
                    tg.create_task(
                        self._archive_expiry_loop(shutdown), name="leader.archive_expiry"
                    )
                    tg.create_task(self._queue_depth_loop(shutdown), name="leader.queue_depth")
                    tg.create_task(
                        self._backlog_detection_loop(shutdown), name="leader.backlog_detection"
                    )
                    tg.create_task(
                        self._reservation_slots_loop(shutdown), name="leader.reservation_slots"
                    )
                    tg.create_task(self._stranded_jobs_loop(shutdown), name="leader.stranded_jobs")
                    tg.create_task(self._queue_caps_loop(shutdown), name="leader.queue_caps")
                    tg.create_task(
                        self._queue_partition_gauges_loop(shutdown),
                        name="leader.queue_partitions",
                    )
                    tg.create_task(
                        self._ratelimit_buckets_loop(shutdown), name="leader.ratelimit_buckets"
                    )
                    await shutdown.wait()
        finally:
            self._tearing_down = True
            try:
                # Hand the lease back before the conns go: a replacement pod then
                # elects on its next cycle instead of waiting out the lease this
                # one would otherwise leave behind. Best-effort, the lease lapses
                # on its own, so a resign that cannot reach the database costs at
                # most that wait.
                await self.resign()
                # Final teardown, not a mid-run demotion: close with the
                # conn-teardown-close-* family so an ordinary shutdown never
                # pages as an unexpected mid-run close timeout.
                await self._close_leader_owned_conns(mid_run=False)
            finally:
                # Keep the hook registered through the gated teardown wire work.
                # Clearing it earlier lets an in-flight reload take the standalone
                # fallback and close leader_conn under the resign above.
                if reload_fn is not None and self._deps.leader_reload_fn is reload_fn:
                    self._deps.leader_reload_fn = None
                self._tearing_down = False
                self._shutdown = prior_shutdown
                with _active_leaders_lock:
                    _active_leaders.discard(self)

    @contextlib.asynccontextmanager
    async def _leader_wake_subscription(self) -> AsyncGenerator[None, None]:
        """Hold this pod's leadership wake subscription for the run's life.

        The backend owns the registry the notify callback fans out to (the
        cancel-wake pattern); run() enters the subscription and points the
        election loop's one wake event (``_wake_event``, the object
        ``wake_election`` arms) at the backend's event for the run's life.
        Why re-binding rather than a pump task forwarding the backend
        event to a private one: a pump is a second scheduling hop and a
        second task to reap for a handoff the event object already
        carries, and one shared event is what makes the stopping refusal
        airtight - both doors that arm the wake (the peer broadcast and
        ``wake_election``) open onto the same object the park consumes
        (see ``_follower_park``). getattr-guarded, exactly as the
        bootstrap guards ``subscribe_cancel_wake``: a backend without the
        leadership wake leaves ``_wake_event`` the private event nothing
        external sets, the park sleeps the plain tick, and nothing about
        the election changes.

        Entered before the TaskGroup and exited before the teardown
        resign: the resigner emits its broadcast over pg_notify, never
        through this event, so losing the subscription early cannot cost
        a handover.
        """
        subscribe = getattr(self._backend, "subscribe_leader_wake", None)
        if not callable(subscribe):
            yield None
            return
        cm = cast("contextlib.AbstractAsyncContextManager[asyncio.Event]", subscribe())
        async with cm as event:
            self._wake_event = event
            try:
                yield None
            finally:
                # A fresh, cleared private event: a wake that landed in the
                # subscription's last instants must not outlive it, and the
                # post-run teardown resign must never wake a parked loop.
                self._wake_event = asyncio.Event()

    async def _probe_election_lock(self, conn: asyncpg.Connection | None) -> bool:
        """Probe the courtesy lock on *conn* under the connection gate."""
        if conn is None or conn.is_closed():
            return False
        async with self._use_leader_conn(conn):
            return await self._try_election_lock(conn=conn)

    async def _try_election_lock(self, *, conn: asyncpg.Connection | None = None) -> bool:
        """Try the schema's advisory lock as a courtesy; report whether held.

        The lease row is what confers the role; this lock is taken by the
        winner only so a pod from a release that knows only the lock cannot
        lead beside a lease holder during a roll. It is never required and
        never waited on: a miss, or a transient failure asking, or a
        refused privilege, is logged and leadership proceeds, because a
        lock that outlives the row behind it (a candidate dead between the
        lock attempt and the election write, a departed leader's lingering
        session) must never gate the election the row decides.

        *conn* defaults to ``deps.leader_conn`` for direct callers; callers
        that already hold ``_use_leader_conn`` pass their held connection so
        the strict leaf IO lock is not re-acquired.
        """
        target = self._deps.leader_conn if conn is None else conn
        if target is None or target.is_closed():
            return False
        conn = target
        lock_name = schema_lock_name("maintenance_leader", self._deps.settings.schema_name)
        try:
            got = await conn.fetchval(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", lock_name
            )
        except TRANSIENT_PG_ERRORS:
            # The probe rides the conn the win just arrived on; if that conn
            # is dying, the next renewal's own failure path stands the pod
            # down. A courtesy probe must not cost a lease the row already
            # granted.
            return False
        except PERMANENT_PG_REFUSALS as exc:
            # A managed Postgres restricting advisory-lock functions to
            # admin/superuser roles refuses this probe on every win, for as
            # long as the grants stand, permanent, not transient (see
            # PERMANENT_PG_REFUSALS). Degrade to a lock miss exactly as a
            # False return would: the lease row is the authority, and a
            # courtesy probe must never cost the leadership the row already
            # granted. Logged once per refusal streak so a refused
            # deployment does not warn-spam on every re-election.
            if not self._advisory_lock_refused:
                self._advisory_lock_refused = True
                log.warning(
                    "leader-advisory-lock-refused",
                    kind="leader_advisory_lock_refused",
                    worker_id=str(self._worker_id),
                    function="pg_try_advisory_lock",
                    error=repr(exc),
                    error_type=type(exc).__name__,
                )
            return False
        self._advisory_lock_refused = False
        return got is True

    async def _step_down(
        self,
        reason: str,
        *,
        error: str | None = None,
        expected_conn: asyncpg.Connection | None = None,
        expected_demotion_count: int | None = None,
        expected_monitor_conn: asyncpg.Connection | None = None,
    ) -> None:
        """Give up leadership and stop acting on it, for *reason*.

        Once the strictly synchronous state lock is acquired, demotion and
        detachment land before any retirement I/O: releasing the courtesy
        lock is what lets a peer elect, so this process must already have
        stopped reading ``leading()`` as true by the time the lock can go.

        Dropping ``leader_conn`` rather than unlocking explicitly releases
        the courtesy lock with the session: an explicit unlock would have to
        succeed on a connection that may be exactly what failed, while a
        close is certain and bounded. The next cycle rebuilds the conn and
        re-enters the election as an ordinary candidate.

        ``expected_conn`` / ``expected_monitor_conn`` and
        ``expected_demotion_count`` fence a stale error report synchronously
        before :meth:`_demote`: when a concurrent reload retired the failing
        connection or leadership already turned over, this call is a no-op so
        the live connection and role stay untouched.
        """
        # A leadership loss the connection caused keeps its own kind: an
        # operator triaging a failover needs to tell "this pod's link to PG
        # went away" from "a peer holds the row now", because only the first
        # is a network or pool fault to chase.
        died = _LEADER_CONN_DEATH_REASONS.get(reason)
        async with self._deps.leader_conn_lock:
            if self._conn_or_generation_changed(expected_conn, expected_demotion_count):
                return
            if (
                expected_monitor_conn is not None
                and self._leader_monitor_conn is not expected_monitor_conn
            ):
                return
            self._demote()
            detached = self._detach_leader_conns(
                ("leader", "cron_conn", "leader_monitor_conn"),
                reason=reason,
            )
        await self._retire_detached_conns(
            detached,
            mid_run=True,
            close_timeout=CLOSE_TIMEOUT_SECS,
        )
        if died is not None:
            log.warning(
                "leader-conn-died",
                kind="leader_conn_died",
                worker_id=str(self._worker_id),
                reason=reason,
                error=error if error is not None else died,
            )
        log.warning(
            "leadership-lost",
            kind="leadership_lost",
            worker_id=str(self._worker_id),
            reason=reason,
        )

    async def _renew_lease(
        self, conn: asyncpg.Connection, term: LeaderTerm, renew_sql: str
    ) -> LeaderTerm | None:
        """Renew *term* on *conn*, returning the new term or ``None`` if gone.

        Raises on a connection failure so the caller can decide whether the
        remaining trust allows another attempt; a returned ``None`` is the
        settled answer that some other pod now holds the row.
        """
        if conn.is_closed():
            raise ConnectionError("leader_conn is unavailable for lease renewal")
        attempt_started = asyncio.get_running_loop().time()
        # Never outlive the trust window: a renewal still in flight when this
        # process stops trusting its term is a renewal whose answer can no
        # longer be acted on, and the statement's own deadline must not push
        # the decision past the instant a peer may take over.
        budget = min(
            max(term.trusted_until - attempt_started, 0.0),
            float(self._deps.settings.dispatcher_command_timeout),
        )
        lease = self._deps.settings.resolved_leader_lease
        async with asyncio.timeout(budget):
            expires_at = await conn.fetchval(
                renew_sql,
                self._worker_id,
                term.elected_at,
                lease,
            )
        if expires_at is None:
            return None
        return LeaderTerm(
            elected_at=term.elected_at,
            trusted_until=_leader_trusted_until(attempt_started, lease),
            takeover_recovery_secs=term.takeover_recovery_secs,
        )

    async def resign(self) -> bool:
        """Hand the lease back so a peer elects on its next cycle.

        Fenced on the term, so a resign issued after a takeover cannot delete
        the successor's row. Best-effort by design: the lease lapses on its
        own, so a resign that cannot reach the database costs a replacement
        pod at most one lease rather than correctness.

        Runs at ``run()`` teardown, after the shutdown orchestrator has
        already closed and nulled a TaskQ-owned ``leader_conn``, so the
        write rides the leader-owned monitor conn when the primary is gone.
        Both conns are idle by then (the loops that used them have exited),
        and the monitor conn is never the orchestrator's to close.

        The fence prefers the live term and falls back to the last election
        this pod won: a mid-run demotion clears ``deps.leader_term`` long
        before teardown, and without the fallback this pod's own row, never
        taken over, or the DELETE would fence it out, would sit until the
        lease lapses while a replacement pod waits on it.

        The other caller is ``_hand_back_unassumable_lease``, mid-run and
        on a pod that never led (``leader_term`` is None, so the fallback
        fence is the one that applies): it rides the leader conn the
        winning elect just used, before that conn is dropped.

        A resign that DELETED the row then broadcasts the vacancy on the
        leadership wake channel (``_emit_leader_wake``), so a successor
        assumes sub-second instead of on its next tick. The broadcast is
        best-effort on top of a best-effort resign: it is a HINT, the
        tick is the guarantee, and a broadcast that never lands costs
        exactly what the pre-wake design cost.

        Returns whether the resign actually DELETED the row. ``False`` is
        the ordinary fenced no-op (a successor's row, or none left) and
        every best-effort shape (no term to resign, no live conn to ride,
        the write raising): the no-op and no-term/no-conn shapes are
        silent by design (at teardown they are normal), while a raised
        write carries its own ``leader-resign-failed`` WARN. A caller
        whose policy REPORTS a hand-back must not do so on a ``False``
        here, which is why the trust-spent hand-back WARNs only on
        a ``True``. The stop-handover paths need more than this bool -
        a confirmed ``DELETE 0`` no-op is the database confirming the row
        is not ours, which clears the fence, while an unconfirmed failure
        keeps it for the retry - so they read
        :meth:`_resign_outcome` through :meth:`_resign_at_stop`.
        """
        return await self._resign_outcome() == "deleted"

    async def _resign_outcome(self) -> _ResignOutcome:
        """Run the fenced resign DELETE and classify its outcome.

        The classification is the command tag: "DELETE n" with n > 0 is a
        row handed back ("deleted"), "DELETE 0" is the fence correctly
        matching nothing ("confirmed_noop" - a successor's row, or the
        row already resigned), and everything short of an answered
        delete (no term to fence on, no live conn to ride, the write
        raising, an unrecognized tag) is "failed": nothing was confirmed
        either way. The wake broadcast and the ``leader-resigned`` INFO
        ride only the ``deleted`` arm - a no-op must not send the fleet
        to re-elect a row that is not vacant.
        """
        term = self._deps.leader_term or self._resign_fence
        if term is None:
            return "failed"
        conn = self._deps.leader_conn
        if conn is None or conn.is_closed():
            conn = self._leader_monitor_conn
        if conn is None or conn.is_closed():
            return "failed"
        _elect, _renew, resign_sql = build_leader_lease_sql(self._deps.settings.schema_name)
        try:
            async with asyncio.timeout(CLOSE_TIMEOUT_SECS):
                if conn is self._deps.leader_conn:
                    async with self._use_leader_conn(conn):
                        tag = await conn.execute(resign_sql, self._worker_id, term.elected_at)
                else:
                    with self._conn_gate.hold(conn):
                        tag = await conn.execute(resign_sql, self._worker_id, term.elected_at)
        except Exception as exc:
            log.warning(
                "leader-resign-failed",
                kind="leader_resign_failed",
                worker_id=str(self._worker_id),
                error=repr(exc),
            )
            return "failed"
        # The command tag is the truthful delete count: "DELETE 1" is a
        # row handed back, "DELETE 0" is the fence correctly matching
        # nothing (a successor's row, or the row already resigned). A
        # caller reporting the hand-back must read this, not the absence
        # of an error: a fenced no-op is a success-shaped failure.
        parts = tag.split()
        if len(parts) == 2 and parts[0].upper() == "DELETE" and parts[1].isdigit():
            if parts[1] != "0":
                # The broadcast after the delete commits: the DELETE is a
                # single autocommit statement, so this separate statement
                # is sent only once the delete's round trip returned - the
                # commit-gate discipline (never notify inside the tx whose
                # fact the payload claims), without needing the cron
                # tick's self-addressed gate, because there is no
                # surrounding transaction to roll back a committed row out
                # from under the payload.
                await self._emit_leader_wake(term)
                log.info(
                    "leader-resigned",
                    kind="leader_resigned",
                    worker_id=str(self._worker_id),
                )
                return "deleted"
            log.info(
                "leader-resign-noop",
                kind="leader_resign_noop",
                worker_id=str(self._worker_id),
                tag=tag,
            )
            return "confirmed_noop"
        # An unrecognized command tag confirms nothing either way: the
        # fence stays and the next tick retries, the same as a failed
        # write. Logged with the raw tag for diagnosis.
        log.warning(
            "leader-resign-failed",
            kind="leader_resign_failed",
            worker_id=str(self._worker_id),
            error=f"unrecognized resign command tag: {tag!r}",
        )
        return "failed"

    async def _emit_leader_wake(self, term: LeaderTerm) -> None:
        """Broadcast the vacancy on the leadership wake channel, best-effort.

        Followers subscribed through ``subscribe_leader_wake`` re-run the
        fenced elect immediately (damped by ``leader_wake_jitter``); every
        other pod, and every pod this fails to reach, keeps the heartbeat
        tick. The payload names the kind, the resigning worker, and the
        term handed back, the same ``{"type": ...}`` JSON convention the
        events channels carry: receivers drop other kinds, their own
        echo, and anything unparseable, and a wake for a term already
        taken is answered by the receiver's fenced elect no-op - the row,
        not the broadcast, decides.

        Rides the same conn the resign DELETE used when it is still open;
        any failure (a conn that died between delete and notify - the
        shape at most one tick covers) is logged and swallowed: a missed
        broadcast must never fail the resign that already committed.
        """
        conn = self._deps.leader_conn
        if conn is None or conn.is_closed():
            conn = self._leader_monitor_conn
        if conn is None or conn.is_closed():
            # No wire to broadcast on: the tick bound covers the vacancy,
            # exactly as it did before this channel existed.
            return
        payload = dumps_str(
            {
                "type": LEADER_RESIGNED_EVENT,
                "worker_id": str(self._worker_id),
                "elected_at": term.elected_at.isoformat(),
            }
        )
        try:
            if conn is self._deps.leader_conn:
                async with self._use_leader_conn(conn):
                    await conn.execute(
                        "SELECT pg_notify($1, $2)",
                        leader_wake_channel(self._deps.settings.schema_name),
                        payload,
                    )
            else:
                with self._conn_gate.hold(conn):
                    await conn.execute(
                        "SELECT pg_notify($1, $2)",
                        leader_wake_channel(self._deps.settings.schema_name),
                        payload,
                    )
        except Exception as exc:
            # Best-effort by design: the wake is a hint, the tick is the
            # guarantee, and this must never fail the resign that already
            # committed. Logged so a deployment whose wakes never land
            # (a proxy that drops NOTIFY) is diagnosable from its logs.
            log.warning(
                "leader-wake-emit-failed",
                kind="leader_wake_emit_failed",
                worker_id=str(self._worker_id),
                error=repr(exc),
            )

    async def _hand_over_at_stop(self) -> None:
        """The early handover: resign at shutdown START, before the job drain.

        The shutdown-ordering contract's leading branch (this module's
        doc header): a leader that begins shutting down does not carry
        the lease through the drain - today's shape resigned in
        ``run()``'s teardown, after every phase, so a rolling deploy's
        successor waited out the whole drain window. Demote comes first
        (the ``_demote`` rule: the flag drops before anything can
        await), then the fenced resign over ``leader_conn``, which is
        still open here: the orchestrator closes it only after the
        phases, so the write rides a conn that survives the close.

        Idempotent across the park's retries: once the hand-back is
        confirmed - the row DELETED, or the no-op's own ``DELETE 0``
        answer, which is the database confirming the row is not ours to
        hand back (a successor already took it over) - the fence is
        cleared and the stopping gate parks write-free. Only an
        unconfirmed resign keeps the fence for the next tick's retry.
        No retry can ever touch a successor's term: the fence is
        ``(worker_id, elected_at)``.
        """
        if not (
            self._deps.leading()
            or self._deps.leader_term is not None
            or self._resign_fence is not None
        ):
            return
        self._demote()
        await self._resign_at_stop()

    async def _resign_at_stop(self) -> None:
        """Fenced stop hand-back: clear the fence once the delete confirms.

        A landed ``DELETE 1`` and a confirmed ``DELETE 0`` no-op both mean
        nothing of ours is left on the lease row - the no-op's zero-row
        answer IS that confirmation - so either clears
        ``_resign_fence`` and the stopping gate parks write-free. Only an
        unconfirmed resign (a transport failure, no wire) keeps the fence
        for the heartbeat-cadence retry: a fence left set on a
        confirmed-noop row would re-demote and re-issue the fenced DELETE
        every heartbeat for the rest of the drain. The retry arm is
        pinned in tests/test_leader.py, beside these no-op pins.
        """
        if await self._resign_outcome() != "failed":
            self._resign_fence = None

    async def _resign_won_lease(self, elected_at: datetime, attempt_started: float) -> None:
        """Hand back a lease this pod won but must not hold: the stop race.

        The elect statement was in flight when the stop signal landed
        and won anyway - the row now carries this pod's name, and every
        peer's lapse predicate is re-falsified by it until it is handed
        back (the same shape ``_hand_back_unassumable_lease`` exists
        for). The resign rides ``deps.leader_conn``, the conn the
        winning elect just used, before the loop parks and the
        orchestrator's later close takes the conn down. The assume path
        never starts: no monitor/cron conns, no ``lead()``, no
        leader-gated sweep, the lease is never held across the drain.
        """
        self._resign_fence = LeaderTerm(
            elected_at=elected_at,
            trusted_until=_leader_trusted_until(
                attempt_started, self._deps.settings.resolved_leader_lease
            ),
        )
        await self._resign_at_stop()

    async def _hand_back_unassumable_lease(self, *, reason: str) -> None:
        """Give back a lease this pod won but could not assume.

        A won row whose dedicated conns will not open is the worst state
        an election can end in: this pod's name is on the row, so every
        peer's lapse predicate is re-falsified on each own-row re-win,
        and ``deps.lead()`` never runs, so no maintenance loop,
        including the reclaim sweep, runs anywhere in the fleet. Before
        the row lease, dropping ``leader_conn`` released the advisory
        lock and a peer took over; the row outlives the connection now,
        so this pod must hand the row back itself.

        The budget is the episode's first won term's trust window, set
        in ``_unassumable_anchor``: one failed conn open is a blip, and
        the own-row arm's cheap route back (a transient connection drop, a
        momentary ``TooManyConnections``) must keep working: resigning
        on the first failure would hand the lease to a peer per blip and
        thrash leadership. Past the window this pod no longer trusts the
        term it keeps refreshing (the split-brain rule ``_renew_term``
        already enforces as the ``trust_expired`` stand-down), so the
        row goes back through the fenced ``resign()`` (its fence is the
        CURRENT win's term, re-captured at the top of every
        ``_assume_leadership``), which rides ``deps.leader_conn``: the
        same connection the winning elect just used, still open here
        because every caller runs this before dropping it. Best-effort
        like every resign: a failure costs at most the wait the lapse
        would have charged, and the next cycle re-attempts while the
        episode persists.

        An episode ends two ways: a successful assume (this pod proved
        it can lead) or an observed election loss (a peer holds the row;
        the election loop clears the anchor there). The resign itself
        does not end it: a pod that re-wins while still broken, with no
        peer having taken the row in between, must hand the row straight
        back, not buy a fresh window per cycle.
        """
        anchor = self._unassumable_anchor
        if anchor is None:
            # First failure of the episode: this win's own trust window
            # is the budget, and _resign_fence holds the same term.
            self._unassumable_anchor = self._resign_fence
            return
        if asyncio.get_running_loop().time() < anchor.trusted_until:
            # Still inside the budget a renewing leader would get; a peer
            # could not legally hold the row yet, so keeping it costs the
            # fleet nothing a live leader's transient failure would not.
            return
        deleted = await self.resign()
        if not deleted:
            # The warn below is the policy record ("this pod handed the
            # lease back because it cannot assume it") and must not
            # claim a hand-back that did not land: a resign with no live
            # conn returns silently and a fenced no-op succeeds at
            # nothing, and reporting either as a hand-back sends the
            # runbook's "the fleet is leading from elsewhere" advice to
            # an operator staring at a row nobody resigned. The shapes
            # that tried and failed carry ``leader-resign-failed``; the
            # episode persists either way, so the next won cycle retries.
            return
        log.warning(
            "leader-resigned-unassumable",
            kind="leader_resigned_unassumable",
            worker_id=str(self._worker_id),
            reason=reason,
            episode_elected_at=str(anchor.elected_at),
        )

    async def _election_loop(self, shutdown: asyncio.Event) -> None:
        """Bind the run's worker-wide ``shutdown`` for the loop's lifetime.

        The stop predicates (``_stopping``, ``_stop_events``, hence every
        cadence wait and stop-race guard) read ``self._shutdown``; the
        binding lives exactly one loop run, saved and restored so a fresh run
        never observes a stale exit event. ``run()`` binds the event across the
        full runtime, including teardown; binding here too gives direct callers
        (the tests drive ``_election_loop(shutdown)`` without ``run()``) the
        same stop-signal coverage.
        """
        prior_shutdown = self._shutdown
        self._shutdown = shutdown
        try:
            await self._election_loop_body(shutdown)
        finally:
            self._shutdown = prior_shutdown

    async def _election_loop_body(self, shutdown: asyncio.Event) -> None:
        guard = UnexpectedLoopErrorGuard("leader.election")
        elect_sql, renew_sql, _ = build_leader_lease_sql(self._deps.settings.schema_name)
        pre_lease_slack = _PRE_LEASE_STALE_HEARTBEATS * self._deps.settings.heartbeat_interval
        while not shutdown.is_set():
            # The shutdown-ordering contract, checked before anything
            # else this loop can do: once the stop signal is observed
            # this loop never attempts the election again - no elect, no
            # renew, however long the drain runs. The handover (below)
            # is the loop's last act of leadership; the liveness
            # registration is dropped first so detector 2 does not trip
            # on a loop that stopped by design mid-shutdown.
            if self._stopping():
                self._deps.liveness.forget("leader.election")
                await self._hand_over_at_stop()
                if self._resign_fence is None:
                    # The handover landed (or there was never a term of
                    # ours): park attempt-free for the rest of the
                    # shutdown. A wake from the resign broadcast finds
                    # nothing here to wake into - no attempt can run.
                    await shutdown.wait()
                else:
                    # The resign was not confirmed by the database;
                    # retry it on the tick cadence, still fenced, still
                    # attempt-free. A plain sleep would not observe
                    # final shutdown: ``shutdown_start_event`` is already
                    # set here (it selected this branch), so the wait
                    # must be woken by the worker-wide ``shutdown``
                    # event - set by the orchestrator before it closes
                    # the leader conn - so the loop can re-check its
                    # condition and exit instead of sleeping out the
                    # full interval mid-shutdown.
                    await _sleep_interruptible(shutdown, self._deps.settings.heartbeat_interval)
                continue
            self._deps.liveness.tick(
                "leader.election", period=self._deps.settings.heartbeat_interval
            )
            term = self._deps.leader_term
            if self._deps.is_leader.is_set() and term is not None:
                if await self._renew_term(term, renew_sql, guard):
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                continue
            if self._deps.is_leader.is_set():
                # The flag without a term is not a state this loop can renew
                # from; stand down and re-enter as an ordinary candidate.
                await self._step_down("term_missing")
            observed_conn = self._deps.leader_conn
            if observed_conn is None or observed_conn.is_closed():
                try:
                    await self._open_leader_conn(expected_prior=observed_conn)
                except Exception as exc:
                    # Why: ``except Exception`` is deliberate at this retry
                    # point - credential-provider factories raise
                    # azure/hvac/botocore exceptions, and a rejected fresh
                    # token raises asyncpg.InvalidPasswordError (an
                    # InvalidAuthorizationSpecificationError, not a
                    # PostgresConnectionError). All are transient at this
                    # boundary and must retry, not crash the worker
                    # TaskGroup. CancelledError is BaseException (3.8+), so
                    # shutdown still propagates.
                    async with self._deps.leader_conn_lock:
                        if self._deps.leader_conn is observed_conn:
                            self._deps.leader_conn = None
                    log.warning(
                        "leader-conn-open-failed",
                        kind="leader_conn_open_failed",
                        worker_id=str(self._worker_id),
                        error=repr(exc),
                        error_type=type(exc).__name__,
                    )
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                    continue
            # The stand-down or connection open above can span a stop signal.
            # A connection opened across that boundary must not feed a fresh
            # election; the top-of-loop gate owns the hand-back and park.
            if self._stopping():
                continue
            attempt_started = asyncio.get_running_loop().time()
            attempt_gen = self._demotion_count()
            active_conn = self._deps.leader_conn
            if active_conn is None:
                continue
            try:
                async with self._use_leader_conn(active_conn):
                    election = await self._elect(active_conn, elect_sql, pre_lease_slack)
            except asyncpg.ForeignKeyViolationError as exc:
                # The elect stamps this worker's id into
                # maintenance_leader.worker_id, an FK to workers(id): the
                # violation means the workers row is gone. That is usually
                # NOT a never-registered deploy fault - the stale sweep can
                # reap a live worker's row (the reap's ON DELETE CASCADE
                # also removes a term this pod held, the deposed-leader
                # shape) - so the arm restores the registration once and
                # retries the elect, and only a persistent refusal is the
                # permanent fault the fail-closed arm exists for.
                if self._stopping():
                    # The shutdown-ordering contract, scoped to this loop
                    # (clause 6 in the module header): a stopping worker's
                    # election never re-inserts a workers row while draining.
                    # The heartbeat deliberately still does - it owns
                    # attempt attribution through the drain - but this row
                    # would be deleted by ``_bootstrap._main``'s ``finally``
                    # without ever backing a campaign.
                    continue
                # Connection-ownership rule across awaits: another lifecycle
                # step can drop or rotate deps.leader_conn while an await here
                # is in flight. Re-read the attribute into a local before
                # EVERY await below; a None or closed conn is not a permanent
                # fault - the loop top's open block rebuilds it (via
                # leader_conn_factory, with rotated credentials) and retries
                # there. The local is annotated back to the field's declared
                # union: pyright narrows the attribute from the loop top's
                # open block, but the attribute can be nulled at ANY await -
                # the None check is real runtime state, not an unreachable
                # comparison.
                conn: asyncpg.Connection | None = self._deps.leader_conn
                if conn is None or conn.is_closed():  # pyright: ignore[reportUnnecessaryComparison]  # Why: pyright narrows the local from the loop top's open block, but another lifecycle step can null deps.leader_conn at ANY await - the None check is real runtime state the type model cannot see.
                    continue
                try:
                    async with self._use_leader_conn(conn):
                        await reregister_worker(
                            conn,
                            self._worker_id,
                            self._deps.settings,
                            workflow_execution=self._deps.workflow_execution_capable,
                        )
                except TRANSIENT_PG_ERRORS as repair_exc:
                    if self._conn_or_generation_changed(conn, attempt_gen):
                        continue
                    await self._election_attempt_failed(
                        repair_exc,
                        expected_conn=conn,
                        expected_demotion_count=attempt_gen,
                    )
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                    continue
                except Exception as repair_exc:
                    # A non-transient restore refusal (revoked INSERT
                    # privilege, broken schema, a constraint that refuses
                    # the row) is permanent rather than a reaped row: the
                    # same fail-closed arm, with the restore's own cause
                    # attached beside the FK that routed us here.
                    log.error(
                        "leader-upsert-fk-violation",
                        kind="leader_upsert_fk_violation",
                        worker_id=str(self._worker_id),
                        error=repr(exc),
                        cause=repr(repair_exc),
                    )
                    shutdown.set()
                    return
                if self._stopping():
                    continue
                retry_conn: asyncpg.Connection | None = self._deps.leader_conn
                if retry_conn is None or retry_conn.is_closed():  # pyright: ignore[reportUnnecessaryComparison]  # Why: same cross-coroutine nulling as above - a reload or drop can land between the restore and this re-read.
                    continue
                try:
                    async with self._use_leader_conn(retry_conn):
                        election = await self._elect(retry_conn, elect_sql, pre_lease_slack)
                except asyncpg.ForeignKeyViolationError:
                    # The retry is the authoritative check, not the restore's
                    # tag: an INSERT 0 0 from ON CONFLICT only means the row
                    # already existed (the heartbeat may have restored it
                    # first). FK on the retry itself means the row cannot
                    # persist - the permanent fault, fail closed.
                    log.error(
                        "leader-upsert-fk-violation",
                        kind="leader_upsert_fk_violation",
                        worker_id=str(self._worker_id),
                        error=repr(exc),
                    )
                    shutdown.set()
                    return
                except TRANSIENT_PG_ERRORS as retry_exc:
                    if self._conn_or_generation_changed(retry_conn, attempt_gen):
                        continue
                    await self._election_attempt_failed(
                        retry_exc,
                        expected_conn=retry_conn,
                        expected_demotion_count=attempt_gen,
                    )
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                    continue
                except Exception as retry_exc:
                    # Backstop (see _transient.py): tolerated + logged a few
                    # times, then deliberately fatal; cleanup mirrors the
                    # transient path since conn state is unknown.
                    if self._is_stale_internal_client_error(
                        retry_exc,
                        stale=self._conn_or_generation_changed(retry_conn, attempt_gen),
                    ):
                        continue
                    await self._election_attempt_failed(
                        retry_exc,
                        expected_conn=retry_conn,
                        expected_demotion_count=attempt_gen,
                    )
                    guard.unexpected(retry_exc)
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                    continue
                # The retry completed (win or loss), which is the proof the
                # restored row survived and this worker's identity is usable
                # again - the durability point the recovery warning reports
                # from. A retry that still hit the FK never restored anything
                # durable and reaches no warning here.
                log.warning(
                    "worker-registration-restored",
                    kind="worker_registration_restored",
                    worker_id=str(self._worker_id),
                    source="leader_election",
                )
                active_conn = retry_conn
                # A successful retry falls through to the post-elect path
                # below: the same win/loss accounting, stop-race resign, and
                # assume boundary the primary elect takes, never a bypass.
            except TRANSIENT_PG_ERRORS as exc:
                if self._conn_or_generation_changed(active_conn, attempt_gen):
                    continue
                await self._election_attempt_failed(
                    exc,
                    expected_conn=active_conn,
                    expected_demotion_count=attempt_gen,
                )
                await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                continue
            except Exception as exc:
                # Backstop (see _transient.py): tolerated + logged a few
                # times, then deliberately fatal; cleanup mirrors the
                # transient path since conn state is unknown.
                if self._is_stale_internal_client_error(
                    exc,
                    stale=self._conn_or_generation_changed(active_conn, attempt_gen),
                ):
                    continue
                await self._election_attempt_failed(
                    exc,
                    expected_conn=active_conn,
                    expected_demotion_count=attempt_gen,
                )
                guard.unexpected(exc)
                await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                continue
            if election is not None:
                # The stop race: this elect was in flight when the stop
                # signal landed and won anyway. The lease is never held
                # across the drain - hand the row straight back, fenced,
                # over the conn the elect just used, and never run the
                # assume path below (no monitor/cron conns, no lead(),
                # no leader-gated sweep can begin).
                if self._stopping():
                    await self._resign_won_lease(election.elected_at, attempt_started)
                    # Not break: the top-of-loop gate is the one park,
                    # and it drops the liveness registration and retries
                    # the resign if this one could not reach the
                    # database.
                    continue
                # The assume path (courtesy lock probe, dedicated-conn
                # opens) runs inside the same error boundary as the
                # election statement: nothing it raises may escape into
                # the TaskGroup, one election cycle's failure is a retry
                # next tick, never a cancelled maintenance plane.
                self._assume_conn = active_conn
                try:
                    assumed = await self._assume_leadership(election, attempt_started)
                except TRANSIENT_PG_ERRORS as exc:
                    assume_conn = self._assume_conn
                    await self._election_attempt_failed(
                        exc,
                        won_row=True,
                        expected_conn=assume_conn,
                        expected_demotion_count=attempt_gen,
                    )
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                    continue
                except Exception as exc:
                    assume_conn = self._assume_conn
                    if self._is_stale_internal_client_error(
                        exc,
                        stale=self._conn_or_generation_changed(assume_conn, attempt_gen),
                    ):
                        continue
                    await self._election_attempt_failed(
                        exc,
                        won_row=True,
                        expected_conn=assume_conn,
                        expected_demotion_count=attempt_gen,
                    )
                    guard.unexpected(exc)
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                    continue
                finally:
                    self._assume_conn = None
                if not assumed:
                    await self._wait_next_tick(self._deps.settings.heartbeat_interval)
                    continue
            else:
                # A lost election is the observable end of any
                # won-but-unassumable episode: the row a live peer now
                # holds is not this pod's to hand back, so a later win of
                # this pod starts a fresh episode with a fresh trust
                # budget. Without this, an anchor left spent by an old
                # episode resigned the first conn-open blip of every
                # later term (the per-blip thrash the budget exists to
                # reject, arriving for exactly the pods that once had an
                # episode). The anti-fresh-window rule is untouched: a
                # re-win while still broken never passes through here
                # (the own-row arm or a free-row INSERT wins instead), so
                # the anchor still survives the resign itself.
                self._unassumable_anchor = None
                record_election_attempt(str(self._worker_id), won=False)
                await self._record_lost_election()
            # Reaching here means a full election cycle completed (won, lost,
            # or not attempted) without an unexpected error, so the backstop
            # streak resets. (The failure paths above continue earlier,
            # deliberately without resetting.)
            guard.ok()
            # The follower's park: a heartbeat tick, a peer's resign
            # broadcast, or the stop signal. Waking a pod that just won is
            # harmless - the next cycle's renewal is fenced and merely
            # refreshes early - and a pod that just lost gets exactly the
            # proactive re-elect the broadcast exists for. The park refuses
            # the wake while stopping (see ``_follower_park``): this
            # top-of-loop gate stays the one authority on the
            # shutdown-ordering contract, so a broadcast arriving at a
            # draining pod wakes nothing.
            await self._follower_park()

    async def _election_attempt_failed(
        self,
        exc: BaseException,
        *,
        won_row: bool = False,
        expected_conn: asyncpg.Connection | None = None,
        expected_demotion_count: int | None = None,
    ) -> None:
        """Shared cleanup for one failed election cycle.

        Applies to the election statement and the assume-leadership path
        alike: the leader conn's state is unknown after either failure, so
        it (and every leader-owned conn) is dropped and the lost attempt
        recorded. The caller decides what the error class buys the loop ,
        a transient failure retries on the next tick; an unexpected one is
        budgeted by the :class:`UnexpectedLoopErrorGuard` first.

        ``won_row`` marks the cycles whose election statement had already
        WON the lease before failing (an exception escaping
        :meth:`_assume_leadership`): those leave this pod's name on a row
        it may never manage to assume, so the trust-spent hand-back runs first,
        before the leader conn it rides is dropped.

        ``expected_demotion_count`` fences only connection cleanup. Failure
        accounting and logging still report a permanent error from an older
        generation without letting its cleanup demote the replacement role.
        """
        if won_row:
            await self._hand_back_unassumable_lease(reason="assume_failed")

        detached: list[_DetachedLeaderConn] = []
        async with self._deps.leader_conn_lock:
            if not self._conn_or_generation_changed(expected_conn, expected_demotion_count):
                self._demote()
                detached = self._detach_leader_conns(
                    ("leader", "cron_conn", "leader_monitor_conn"),
                    reason="election_attempt_failed",
                )
        await self._retire_detached_conns(
            detached,
            mid_run=True,
            close_timeout=CLOSE_TIMEOUT_SECS,
        )
        record_election_attempt(str(self._worker_id), won=False)
        log.warning(
            "election-attempt-failed",
            kind="election_attempt_failed",
            worker_id=str(self._worker_id),
            error=repr(exc),
        )

    async def _record_lost_election(self) -> None:
        """Account for a lost election, recording contention only when it is real.

        Contention is a signal about transitions, and the runbook reads it as
        one: brief and intermittent during a handover, sustained only when
        the observed holder keeps changing hands or the row cannot be read
        at all. Losing to the same live holder every heartbeat is neither ,
        it is what every pod in a fleet larger than one does for its whole
        life, and recording it made the sustained-rate alert fire
        permanently wherever the fleet was doing exactly what it should.

        So this records once per *distinct* holder this pod finds in its
        way: the term it observes changing is the transition, and a term
        that keeps answering is the steady state. A lost election with no
        row to observe at all, the holder resigned between this pod's
        attempt and this probe, is a handover in flight, a transition too,
        and is recorded once the same way.
        """
        conn = self._deps.leader_conn
        schema_name = self._deps.settings.schema_name
        require_schema(schema_name)
        holder: asyncpg.Record | None = None
        if conn is not None and not conn.is_closed():
            with contextlib.suppress(Exception):
                async with self._use_leader_conn(conn):
                    holder = await conn.fetchrow(
                        f'SELECT worker_id, elected_at FROM "{schema_name}".maintenance_leader '  # noqa: S608  # Why: schema_name validated against _IDENT_RE above; asyncpg cannot bind identifiers as parameters.
                        "WHERE singleton = true"
                    )
        observed = None if holder is None else (holder["worker_id"], holder["elected_at"])
        if observed is None or observed != self._observed_holder:
            record_lock_contention(schema_lock_name("maintenance_leader", schema_name))
        self._observed_holder = observed
        log.debug(
            "leader-retry",
            kind="leader_retry",
            worker_id=str(self._worker_id),
            holder_worker_id=None if holder is None else str(holder["worker_id"]),
            next_retry_secs=self._deps.settings.heartbeat_interval,
        )

    async def _elect(
        self,
        conn: asyncpg.Connection,
        elect_sql: str,
        pre_lease_slack: float,
    ) -> "LeaderElection | None":
        """Run the fenced elect; ``None`` when the row stayed a peer's.

        The one place that turns the statement's ``RETURNING`` into the term
        fence and the transition, so the primary elect and the FK repair's
        retry report the same way.
        """
        row = await conn.fetchrow(
            elect_sql,
            self._worker_id,
            self._deps.settings.resolved_leader_lease,
            pre_lease_slack,
        )
        return None if row is None else LeaderElection.from_row(row, self._worker_id)

    async def _assume_leadership(self, election: LeaderElection, attempt_started: float) -> bool:
        """Finish a won election, or give the row back if the conns will not open.

        "Give the row back" is budgeted, not immediate: the first failed
        open keeps the row for its own trust window (the own-row arm's
        cheap route back must survive), and a failure past that window
        hands it back fenced (see :meth:`_hand_back_unassumable_lease`).
        """
        term = LeaderTerm(
            elected_at=election.elected_at,
            trusted_until=_leader_trusted_until(
                attempt_started, self._deps.settings.resolved_leader_lease
            ),
        )
        # Captured the moment the row is won, before the conn opens that
        # complete the assume: even a won-then-unassumable election leaves
        # this pod's name on the row, and the resigns that hand exactly
        # that row back, the trust-spent hand-back and the
        # teardown resign, fence on it.  Renewals never change
        # ``elected_at``, so the fence stays valid for the life of the
        # term.
        self._resign_fence = term
        # Courtesy only, and only ever attempted by the winner: an
        # old-release pod understands the lock and not the lease, so the
        # lease holder takes it to keep such a pod from electing itself
        # beside this one during a roll. A miss changes nothing about this
        # pod's leadership, the lease is the authority, but the miss must
        # be visible, because during a roll it is the difference between
        # "old pods are excluded" and "they are not".
        lock_conn = self._deps.leader_conn
        if lock_conn is not None:
            self._assume_conn = lock_conn
        if not await self._probe_election_lock(lock_conn):
            log.info(
                "leader-advisory-lock-unavailable",
                kind="leader_advisory_lock_unavailable",
                worker_id=str(self._worker_id),
            )
        try:
            opened_monitor = await self._open_dedicated_conn("leader_monitor_conn")
            opened_cron = await self._open_dedicated_conn("cron_conn")
        except Exception as exc:
            # Why: ``except Exception`` is deliberate here for the same reason
            # as the leader_conn reopen path above, factory-built conns
            # surface provider (azure/hvac/botocore) and
            # asyncpg.InvalidPasswordError failures, which are transient and
            # must retry, not escape into the worker TaskGroup. CancelledError
            # (BaseException) is unaffected.
            await self._hand_back_unassumable_lease(reason="dedicated_conn_open_failed")
            async with self._deps.leader_conn_lock:
                if self._conn_or_generation_changed(lock_conn, None):
                    # A rotation published a replacement leader conn while the
                    # dedicated opens ran: keep that replacement and still
                    # retire the dedicated conns this failed assume opened.
                    detached = self._detach_leader_conns(("cron_conn", "leader_monitor_conn"))
                else:
                    self._demote()
                    detached = self._detach_leader_conns(
                        ("leader", "cron_conn", "leader_monitor_conn"),
                        reason="dedicated_conn_open_failed",
                    )
            await self._retire_detached_conns(
                detached,
                mid_run=True,
                close_timeout=CLOSE_TIMEOUT_SECS,
            )
            log.warning(
                "leader-dedicated-conn-failed",
                kind="leader_dedicated_conn_failed",
                worker_id=str(self._worker_id),
                error=repr(exc),
                error_type=type(exc).__name__,
            )
            return False
        if self._stopping():
            # The stop signal landed during the assume's conn opens:
            # this pod never acts on the won row. Hand it straight back
            # over the conn the elect just used (the fence was captured
            # at the top), before ``lead()`` can set the flag - the
            # lease is never held across the drain. The conns opened
            # here are idle and are closed by run()'s teardown. Clearing
            # the fence on a confirmed DELETE mirrors the sibling
            # hand-backs (``_hand_over_at_stop``, ``_resign_won_lease``):
            # a landed delete and a confirmed no-op (``DELETE 0``,
            # ``leader-resign-noop``) both confirm the row is not ours, so
            # either way the fence clears; a fence left set would re-arm
            # the stopping gate's ``_hand_over_at_stop`` retries - a
            # duplicate ``DELETE`` every ``heartbeat_interval`` instead of
            # the write-free park.
            await self._resign_at_stop()
            return False
        # The takeover half of stale-auto-disable recovery during a rolling
        # deploy: an old leader's unmarked auto-disable can land after every
        # new pod has booted, so the boot pass has already run when it
        # appears. The new leader inherits the cron table and re-applies the
        # boot pass's ownership predicates, the last moment the new release
        # can revert the disable without a restart.
        #
        # It runs BEFORE promotion, ahead of the replacement lock probe, so
        # the loops ``lead()`` wakes and the watchdog are never active during
        # the pass: a stop, a watchdog demotion, or a lease trust expiry that
        # lands mid-recovery aborts the remaining specs (the ``should_stop``
        # predicate covers all three) and the assume itself hands the row
        # back at the pre-promotion gate below, instead of leaving an active
        # leader that keeps writing - or a spent term that keeps writing
        # beside whichever peer legally took the row over. A credential
        # rotation that publishes during the pass is picked up by the
        # replacement lock probe that follows. Best-effort by contract (the
        # helper never raises for a per-spec failure), and this call site
        # additionally isolates the pass from the assume: a recovery that
        # cannot reach the pool must cost the term nothing, the next
        # assumption retries.
        assume_demotion_count = self._demotion_count()

        def assumption_aborted() -> bool:
            """Whether the won term is still safe to promote or keep writing.

            The three invalidations the rest of the lease machinery honours:
            this worker's shutdown, a watchdog demotion turnover, and the
            term's trust window expiring on the loop's monotonic clock (the
            split-brain rule ``_renew_term`` and ``WorkerDeps.leading``
            already enforce: past that instant a peer may legally hold the
            row, so one more maintenance write is one too many).
            """
            return (
                self._stopping()
                or self._demotion_count() != assume_demotion_count
                or asyncio.get_running_loop().time() >= term.trusted_until
            )

        async def retire_opened_dedicated_conns(
            detach_only_if: Callable[[], bool] | None = None,
        ) -> None:
            """Retire the dedicated conns this assume opened, fenced to them.

            The same cleanup the conn-open error path performs: identity
            fenced so a concurrent rotation's replacement survives, detached
            under ``leader_conn_lock``, drained and closed outside it.
            *detach_only_if* is evaluated under the lock - the
            replacement-lock-probe error path detaches only when no
            promotion happened and a further rotation superseded the probed
            conn, the pre-promotion abort unconditionally (its own conns).
            """
            detached_dedicated: list[_DetachedLeaderConn] = []
            async with self._deps.leader_conn_lock:
                if detach_only_if is None or detach_only_if():
                    slots_to_detach: list[_LeaderConnSlot] = []
                    if self._cron_conn is opened_cron:
                        slots_to_detach.append("cron_conn")
                    if self._leader_monitor_conn is opened_monitor:
                        slots_to_detach.append("leader_monitor_conn")
                    if slots_to_detach:
                        detached_dedicated = self._detach_leader_conns(slots_to_detach)
            if detached_dedicated:
                await self._retire_detached_conns(
                    detached_dedicated,
                    mid_run=True,
                    close_timeout=CLOSE_TIMEOUT_SECS,
                )

        takeover_recovery_secs = 0.0
        if self._cron_specs and not assumption_aborted():
            recovery_started = time.monotonic()
            try:
                await revert_stale_auto_disables(
                    self._deps,
                    self._deps.settings,
                    self._cron_specs,
                    should_stop=assumption_aborted,
                )
            except Exception as exc:  # Why: the assume path's own error boundary above treats an exception as assume-failure and hands the lease back; a recovery that cannot run is a degraded maintenance plane, not a lost election.
                log.warning(
                    "cron-takeover-recovery-failed",
                    kind="cron_takeover_recovery_failed",
                    worker_id=str(self._worker_id),
                    error=repr(exc),
                    error_type=type(exc).__name__,
                )
            finally:
                takeover_recovery_secs = time.monotonic() - recovery_started
        current_lock_conn = self._deps.leader_conn
        if current_lock_conn is not lock_conn:
            if current_lock_conn is not None:
                self._assume_conn = current_lock_conn
            if not assumption_aborted():
                # A term already aborted (stop, demotion, or spent trust)
                # never promotes: the courtesy probe's up-to-
                # dispatcher_command_timeout wait would be paid on a row the
                # pre-promotion gate below hands straight back, so skip it.
                try:
                    async with asyncio.timeout(self._deps.settings.dispatcher_command_timeout):
                        got_lock = await self._probe_election_lock(current_lock_conn)
                except TimeoutError:
                    got_lock = False
                except Exception:
                    # If a further rotation superseded current_lock_conn
                    # before promotion, the caller's fenced cleanup skips
                    # leader_conn (or suppresses a stale
                    # InternalClientError). Retire only the dedicated conns
                    # this assume opened so they do not leak.
                    await retire_opened_dedicated_conns(
                        detach_only_if=lambda: (
                            not self._deps.is_leader.is_set()
                            and self._deps.leader_conn is not current_lock_conn
                        )
                    )
                    raise
                if not got_lock:
                    log.info(
                        "leader-advisory-lock-unavailable",
                        kind="leader_advisory_lock_unavailable",
                        worker_id=str(self._worker_id),
                    )
        # The replacement lock probe can span a stop signal, a watchdog
        # demotion, or the lease trust window's end too. This is the
        # pre-promotion gate: a stopping worker never takes the role, a
        # demoted one hands the row back instead of promoting into a term
        # the watchdog already ended, and a trust-expired one refuses a
        # term a peer may already legally hold. No await sits between
        # this check and ``lead()`` through the gauge and the elected
        # log, so nothing can change state in between.
        if assumption_aborted():
            await self._resign_at_stop()
            if not self._stopping():
                # Demoted or trust-expired while not stopping: this pod
                # continues as a follower, so retire the dedicated conns
                # this failed assume opened before they leak on it - the
                # same cleanup the conn-open error path performs, fenced to
                # the exact conns this attempt opened so a concurrent
                # rotation's replacement survives. A stopping worker leaves
                # them to run()'s teardown.
                await retire_opened_dedicated_conns()
            return False
        # Publish the observed recovery cost with the term it delayed. The
        # retention loops add this actual elapsed time to their catch-up
        # window; no schedule-count ceiling can inflate it on a fast pass.
        self._deps.lead(replace(term, takeover_recovery_secs=takeover_recovery_secs))
        # A completed assume ends any won-but-unassumable episode: this
        # pod has just proven it can lead, so the next failure, whenever
        # it comes, starts a fresh episode with a fresh trust budget.
        self._unassumable_anchor = None
        # Whatever this pod was following is gone; the next peer it finds in
        # its way is a fresh transition, not a continuation.
        self._observed_holder = None
        record_election_attempt(str(self._worker_id), won=True)
        # The lease gauge's elect arm: the server just stamped
        # expires_at = now + leader_lease, so the TTL as of this win is the
        # full lease. Mirror-armed on every successful renewal below. The
        # leading() check is defence-in-depth for the gauge only (the
        # pre-promotion gate above is the authority): a term whose trust
        # window closed between the gate and here must not publish a
        # full-TTL expiry for a lease this pod no longer trusts.
        if self._deps.leading():
            record_leader_lease_expires_in_seconds(
                str(self._worker_id), self._deps.settings.resolved_leader_lease
            )
        log.info(
            "leader-elected",
            kind="leader_elected",
            worker_id=str(self._worker_id),
            elected_at=str(election.elected_at),
            leader_lease=self._deps.settings.resolved_leader_lease,
            transition=election.transition,
            previous_worker_id=(
                None if election.previous_worker_id is None else str(election.previous_worker_id)
            ),
        )
        return True

    async def _renew_term(
        self, term: LeaderTerm, renew_sql: str, guard: UnexpectedLoopErrorGuard
    ) -> bool:
        """Hold leadership for another lease, or stand down.

        Returns whether the caller should sleep a full heartbeat interval; a
        false return means the loop should re-enter immediately, either
        because a retry still fits inside the remaining trust or because the
        pod has just become a candidate again.
        """
        if asyncio.get_running_loop().time() >= term.trusted_until:
            # Stepping down on this process's own clock, without asking the
            # database: past this instant the server may already have let a
            # peer take the row, and acting further would be the split-brain
            # the trust window exists to prevent.
            await self._step_down("trust_expired")
            return False
        gen = self._demotion_count()
        conn = self._deps.leader_conn
        if conn is None or conn.is_closed():
            # Nothing to renew on. Standing down now rather than waiting out
            # the trust window lets this cycle rebuild the conn and re-enter
            # the election, which is the fastest route back to leading.
            await self._step_down(
                "conn_lost",
                expected_conn=conn,
                expected_demotion_count=gen,
            )
            return False
        try:
            async with self._use_leader_conn(conn):
                renewed = await self._renew_lease(conn, term, renew_sql)
        except TRANSIENT_PG_ERRORS as exc:
            return await self._renew_failed(
                term,
                exc,
                guard=guard,
                unexpected=False,
                expected_conn=conn,
                expected_demotion_count=gen,
            )
        except Exception as exc:
            # Backstop (see _transient.py): tolerated + logged a few times,
            # then deliberately fatal; the conn state is unknown either way.
            return await self._renew_failed(
                term,
                exc,
                guard=guard,
                unexpected=True,
                expected_conn=conn,
                expected_demotion_count=gen,
            )
        if renewed is None:
            # The fence did not match or the server had already let the lease
            # lapse: a successor holds the row. Fence only on the demotion
            # generation so a concurrent connection rotation can never mask a
            # genuine term loss.
            await self._step_down("term_lost", expected_demotion_count=gen)
            return False
        if self._demotion_count() != gen:
            # A concurrent demotion cleared the term while this renewal was in
            # flight. Its late success must not restore stale leadership state.
            return False
        if self._stopping():
            # Stop can land while the renew write is in flight. Its late success
            # must not refresh the term or lease gauge before the handover.
            return False
        self._deps.leader_term = renewed
        guard.ok()
        # The renewal re-stamped expires_at = now + leader_lease on the
        # server; the gauge's renew arm keeps the series moving so a
        # leader that stops renewing is visible as a stale/absent series.
        record_leader_lease_expires_in_seconds(
            str(self._worker_id), self._deps.settings.resolved_leader_lease
        )
        log.debug(
            "leader-lease-renewed",
            kind="leader_lease_renewed",
            worker_id=str(self._worker_id),
        )
        return True

    async def _renew_failed(
        self,
        term: LeaderTerm,
        exc: BaseException,
        *,
        guard: UnexpectedLoopErrorGuard,
        unexpected: bool,
        expected_conn: asyncpg.Connection | None = None,
        expected_demotion_count: int | None = None,
    ) -> bool:
        """Back off inside the remaining trust, or stand down once it is spent."""
        stale = self._conn_or_generation_changed(expected_conn, expected_demotion_count)
        if not unexpected and stale:
            return False
        if self._is_stale_internal_client_error(exc, stale=stale):
            return False
        log.warning(
            "leader-lease-renew-failed",
            kind="leader_lease_renew_failed",
            worker_id=str(self._worker_id),
            error=repr(exc),
        )
        live_internal_client_error = unexpected and isinstance(exc, asyncpg.InternalClientError)
        if live_internal_client_error:
            # A live protocol desync makes this generation's conn state
            # unknown. Retire it before a fatal guard can skip cleanup.
            await self._step_down(
                "renew_failed",
                error=repr(exc),
                expected_conn=expected_conn,
                expected_demotion_count=expected_demotion_count,
            )
        if unexpected:
            guard.unexpected(exc)
        if live_internal_client_error:
            return False
        remaining = term.trusted_until - asyncio.get_running_loop().time()
        if remaining <= 0:
            if unexpected:
                # Keep the permanent error visible above, but do not let its
                # stale cleanup demote a newer leadership generation. A mere
                # connection rotation in the same generation does not fence it.
                await self._step_down(
                    "renew_failed",
                    error=repr(exc),
                    expected_demotion_count=expected_demotion_count,
                )
            else:
                await self._step_down(
                    "renew_failed",
                    error=repr(exc),
                    expected_conn=expected_conn,
                    expected_demotion_count=expected_demotion_count,
                )
            return False
        # Retry sooner than the heartbeat cadence while trust remains: the
        # renewal is what keeps this pod leading, and the window to recover a
        # transient failure is only as long as the trust left.
        await asyncio.sleep(min(1.0, remaining))
        return False

    async def _watchdog_loop(self, shutdown: asyncio.Event) -> None:
        guard = UnexpectedLoopErrorGuard("leader.watchdog")
        while not shutdown.is_set():
            # Parking on is_leader.wait() alone can never wake when PG is
            # unreachable: the election loop cannot re-elect, so nothing
            # sets is_leader again, MaintenanceLeader.run's TaskGroup
            # (and with it the whole worker) would hang on exit after
            # isolate_self. Race the park against shutdown.
            await self._wait_for_any(self._deps.is_leader, shutdown)
            if shutdown.is_set():
                return
            while not shutdown.is_set() and self._deps.is_leader.is_set():
                self._deps.liveness.tick("leader.watchdog", period=_WATCHDOG_INTERVAL_SECS)
                conn = self._leader_monitor_conn
                if conn is None:
                    break
                gen = self._demotion_count()
                try:
                    with self._conn_gate.hold(conn):
                        async with asyncio.timeout(self._deps.settings.dispatcher_command_timeout):
                            await conn.fetchval("SELECT 1")
                    guard.ok()
                except TRANSIENT_PG_ERRORS as exc:
                    if self._leader_monitor_conn is not conn or self._demotion_count() != gen:
                        continue
                    await self._step_down(
                        "probe_failed",
                        error=repr(exc),
                        expected_demotion_count=gen,
                        expected_monitor_conn=conn,
                    )
                    break
                except Exception as exc:
                    # Backstop (see _transient.py): tolerated + logged a few
                    # times, then deliberately fatal. Rotation fences only the
                    # cleanup; a permanent failure must still reach the guard.
                    stale = self._leader_monitor_conn is not conn or self._demotion_count() != gen
                    if self._is_stale_internal_client_error(exc, stale=stale):
                        continue
                    if not stale:
                        await self._step_down(
                            "probe_failed",
                            error=repr(exc),
                            expected_demotion_count=gen,
                            expected_monitor_conn=conn,
                        )
                    guard.unexpected(exc)
                    if not stale:
                        break
                    continue
                if not self._deps.is_leader.is_set() or self._demotion_count() != gen:
                    # A fast re-election is a new generation, not an in-place
                    # rotation: skip the old probe's cadence sleep for it.
                    break
                await _sleep_interruptible(shutdown, _WATCHDOG_INTERVAL_SECS)
            # Leaving the inner loop means the gate closed: demotion (the
            # probe-failure break above, which clears is_leader), a dropped
            # monitor conn, or shutdown. Drop the registration here, before
            # re-parking on is_leader.wait(), this loop stops ticking through
            # no fault of its own, and a lingering registration goes stale
            # while parked, so detector 2 would force-exit a healthy
            # non-leader worker ~grace seconds after every ordinary
            # leadership change. Placing this after the park is too late: the
            # park only returns once is_leader is set again.
            self._deps.liveness.forget("leader.watchdog")

    async def _scheduled_wake_loop(self, shutdown: asyncio.Event) -> None:
        warned = False
        guard = UnexpectedLoopErrorGuard("leader.scheduled_wake")
        while not shutdown.is_set():
            if self._stopping() or shutdown.is_set() or not self._deps.leading():
                # The stop gate runs before the park too: once shutdown has
                # begun this pod will never lead again, so the loop parks
                # rather than starting one more leader iteration in the
                # window before the election loop's demotion lands.
                await self._park_while_not_leading(shutdown, liveness_name="leader.scheduled_wake")
                continue
            self._deps.liveness.tick("leader.scheduled_wake", period=1.0)
            demotion_count = self._demotion_count()
            start = time.monotonic()
            tick_deadline = self._deps.settings.dispatcher_command_timeout
            unwind_bound = WorkerSettings.cancellation_unwind_bound(
                self._deps.settings,
                deadline=tick_deadline,
                period=1.0,
            )
            rows: int | None = None
            try:
                # Why one deadline for the whole iteration: a backend
                # without the emits-wake declaration can await PG twice
                # (scheduled_to_pending, then the fallback acquire +
                # pg_notify), and per-statement timeouts alone
                # admit a tick gap of k * timeout + 1.0s, over the
                # staleness budget for k > 1: a false detector-2 trip of
                # a healthy leader. asyncio.timeout raises TimeoutError,
                # which the transient-PG branch below already handles.
                # The outer scope bounds the awaited checkout-release unwind
                # after the inner iteration deadline, using the same
                # staleness-budget arithmetic as the sweep and stranded loops.
                async with (
                    asyncio.timeout(tick_deadline + unwind_bound),
                    asyncio.timeout(tick_deadline),
                ):
                    # No `now` argument, the sweep's server-side
                    # predicate (scheduled_at <= statement_timestamp(),
                    # the stable bound the partial index serves) is
                    # the single arbiter.
                    rows = await self._backend.scheduled_to_pending()
                    if rows > 0 and not _emits_scheduled_wake(self._backend):
                        # A backend that promotes rows without emitting the
                        # wake itself still needs one here; the shipped
                        # backends do emit it inside the promotion's own
                        # transaction, and paying a second dispatcher
                        # checkout to repeat it would wake the fleet twice
                        # per tick.
                        channel = wake_channel(self._deps.settings.schema_name)
                        async with self._deps.dispatcher_pool.acquire(
                            timeout=self._deps.settings.dispatcher_command_timeout
                        ) as conn:
                            await conn.execute(WAKE_NOTIFY_SQL, channel)
                if (
                    not shutdown.is_set()
                    and not self._deps.shutdown_start_event.is_set()
                    and self._deps.leading()
                    and self._demotion_count() == demotion_count
                ):
                    guard.ok()
            except NotImplementedError as exc:
                if not warned:
                    _err("scheduled_wake_backend_unimplemented", _EK1, self._worker_id, exc)
                    warned = True
            except TRANSIENT_PG_ERRORS as exc:
                # PG loss is transient: the next tick retries, and a
                # missed wake NOTIFY is covered by the producer's poll
                # interval. Unguarded it escapes into the worker's
                # TaskGroup and wedges shutdown (see _leader_sweeps).
                # rows is None means the awaited sweep call itself was
                # cut short, a sweep-timeouts increment. rows bound
                # means the sweep completed and the deadline casualty
                # was the wake NOTIFY: a different failure (pool
                # exhaustion / notify timeout), already logged below,
                # and counting the completed call as aborted would page
                # the sweep-timeouts alert for a healthy sweep.
                if rows is None and _is_deadline_family(exc):
                    record_sweep_timeout("scheduled_to_pending")
                log.warning(
                    "scheduled-wake-failed",
                    kind="scheduled_wake_failed",
                    worker_id=str(self._worker_id),
                    error=repr(exc),
                )
            except Exception as exc:
                # Backstop for anything outside the transient set (see
                # _transient.py): tolerated and logged a few times, then
                # deliberately fatal rather than an infinite silent retry.
                guard.unexpected(exc)
            finally:
                # rows is bound only by the awaited call above; the
                # deadline that aborts it also aborts the binding, so
                # the failure path records duration without a row sample
                # (a 0-row sample would be indistinguishable from a
                # healthy empty sweep).
                _metric_duration("scheduled_to_pending", start)
                if rows is not None:
                    _metric_rows("scheduled_to_pending", rows)
                    if (
                        not shutdown.is_set()
                        and not self._deps.shutdown_start_event.is_set()
                        and self._deps.leading()
                        and self._demotion_count() == demotion_count
                    ):
                        record_sweep_success("scheduled_to_pending")
                    _dbg("scheduled_wake_tick", "scheduled_wake_tick", rows, start)
            # Start the trailing sleep at liveness age zero only when the
            # configured deadline fits the detector's own budget. An already
            # over-budget configuration must still trip the watchdog rather
            # than being hidden by a refresh after every timed-out iteration.
            watchdog_enabled = getattr(self._deps.settings, "watchdog_enabled", True)
            staleness_budget = max(
                self._deps.liveness.grace_factor,
                self._deps.liveness.stale_floor,
            )
            if not watchdog_enabled or tick_deadline + 1.0 < staleness_budget:
                self._deps.liveness.tick("leader.scheduled_wake", period=1.0)
            await _sleep_interruptible(shutdown, 1.0)

    def _terminate_unrepairable_cron_conn(
        self, conn: asyncpg.Connection, *, consecutive: int
    ) -> None:
        """End a cron conn no round trip can repair, without awaiting.

        Called only after the deferred repair failed twice consecutively. Two
        classes reach it: a repair cut while the transport cannot answer (asyncpg
        parks every wire operation on the pending statement cancellation whose
        reply the stall is holding, so neither ``reset()`` nor a graceful close
        can reach the conn), and any other repair error, where the transaction
        state is equally unknown and a tick that appears to succeed on the conn
        can be a nested SAVEPOINT of the leaked transaction. ``terminate()`` is
        the one action that needs no server reply - Postgres rolls the
        transaction back on disconnect, releasing whatever it holds, and asyncpg
        fires the commit-gate termination listeners, so no armed commit-gate
        entry outlives the session. Synchronous by necessity: one caller sits in
        the deadline branch, outside the iteration's deadline scope, where an
        await would have no timer at all and the just-expired scope will not
        cancel again.

        The DROP is deliberately not done here. ``_close_leader_owned_conns``
        demotes and detaches both attributes before retiring the monitor conn
        through the connection gate, and the loop reaches it through its own
        conn-state branch: the next ``conn.transaction()`` on the terminated conn
        raises ``InterfaceError`` synchronously. Keeping the demotion on
        that path is what makes giving up recoverable - a demoted leader
        can be re-elected, and the cron loop stays alive.
        """
        if not conn.is_closed():
            conn.terminate()
        log.warning(
            "cron-conn-repair-escalated",
            kind="cron_conn_repair_escalated",
            worker_id=str(self._worker_id),
            consecutive=consecutive,
        )

    @contextlib.asynccontextmanager
    async def _cron_tick_scope(
        self, conn: asyncpg.Connection, iteration_end: float
    ) -> AsyncGenerator[None, None]:
        """Hold *conn*'s gate entry across one cron iteration's deadline scope."""
        with self._conn_gate.hold(conn):
            async with asyncio.timeout_at(iteration_end):
                yield

    async def _cron_loop(self, shutdown: asyncio.Event) -> None:
        """Tick cron schedules every second when this worker is the leader.

        Separate asyncio.Task from _sweep_loop.
        Each tick opens a transaction on ``_cron_conn`` (a dedicated
        connection owned exclusively by this loop) and delegates to
        :func:`~taskq.worker.cron_loop.tick_cron`.
        ``CancelledError`` (a ``BaseException``) is not caught by
        ``except Exception``; the handler below ends the conn when the
        tick's transaction never entered, then re-raises so the
        cancellation still unwinds the loop into the ``TaskGroup`` for
        clean shutdown.
        """
        guard = UnexpectedLoopErrorGuard("leader.cron")
        # The conn whose transaction state a failure left unknown. A
        # deadline or cancellation landing inside asyncpg's
        # Transaction.start() records the top-level transaction on the conn
        # BEFORE executing BEGIN and never clears it on failure, so the conn
        # is left holding a server-side transaction nobody will end and a
        # FAILED top-level transaction object every later tick would nest
        # inside as a savepoint - nothing a tick writes could ever commit.
        # Keyed to the connection object, not a bare flag: the election loop
        # or a credential reload can replace ``_cron_conn``, and a flag would
        # survive the replacement and reset a fresh, clean conn - dropping its
        # LISTEN and RESET ALL-ing session GUCs a ``leader_conn_factory``
        # setup hook may have set. The record dies with the conn it
        # describes.
        dirty_conn: asyncpg.Connection | None = None
        # Consecutive deferred repairs that failed while the transport could
        # not answer. Without this bound, a sustained stall holds the leaked
        # transaction - and whatever it locked - for the process lifetime:
        # every repair parks on the same pending cancellation and is cut by
        # the same deadline (see _CRON_REPAIR_GIVE_UP_AFTER).
        failed_repairs = 0
        while not shutdown.is_set():
            if self._stopping() or shutdown.is_set() or not self._deps.leading():
                # The stop gate runs before the park too: once shutdown has
                # begun this pod will never lead again, so the loop parks
                # rather than opening one more tick transaction in the
                # window before the election loop's demotion lands.
                await self._park_while_not_leading(shutdown, liveness_name="leader.cron")
                continue
            self._deps.liveness.tick("leader.cron", period=1.0)
            conn = self._cron_conn
            if conn is None:
                await _sleep_interruptible(shutdown, 1.0)
                continue
            gen = self._demotion_count()
            if dirty_conn is not None and conn is not dirty_conn:
                # A rebuilt conn is a different situation: the record and
                # its count describe the old one.
                dirty_conn = None
                failed_repairs = 0
            start = time.monotonic()
            tick_deadline = self._deps.settings.dispatcher_command_timeout
            unwind_bound = min(tick_deadline * _CRON_TICK_UNWIND_FRACTION, _CRON_TICK_PERIOD_SECS)
            # The iteration's bounds are ABSOLUTE loop times, taken once at
            # the top: the tick's scope must expire at the iteration's
            # nominal tick deadline no matter how long the deferred repair
            # before it consumed, and always with the unwind share still
            # left before the outer bound. Arming the tick scope with a
            # fresh RELATIVE deadline after a slow repair would push its
            # expiry past the outer bound, and the outer would cut the body
            # with no live timer left for the unwind - the park the share
            # exists to prevent, reachable without any help from the
            # transport.
            iteration_end = asyncio.get_running_loop().time() + tick_deadline + unwind_bound
            # The instant the tick's own scope below expires, on the loop
            # clock just read: the factory-grant arithmetic inside tick_cron
            # is sized from THIS instant, not from the tick's entry, so time
            # this iteration already spent (the deferred repair) shrinks the
            # grant instead of letting an inner factory deadline outlive the
            # scope that is counting it down.
            tick_deadline_at = iteration_end - unwind_bound
            fired: int | None = None
            # Whether the managed transaction's body was reached: entered
            # means ``__aexit__`` runs on unwind and sends ROLLBACK, so the
            # conn's state is known; not entered means unknown (see the
            # CancelledError handler below).
            tx_entered = False
            # Whether the deferred repair was still in flight when this
            # iteration's failure was classified. Only a failed REPAIR
            # counts toward giving up: a cut tick after a completed or
            # skipped repair is an ordinary timeout, which must never cost
            # leadership on its own.
            repair_in_flight = False
            try:
                # Why one deadline for the whole tick: a tick is begin + N
                # statements (one per due schedule, plus catch-up bursts) +
                # COMMIT, each separately bounded by the conn's
                # command_timeout, so per-statement timeouts alone let a
                # degraded PG stretch one tick past the detector-2 budget
                # and force-exit a healthy leader. asyncio.timeout raises
                # the exact builtin TimeoutError, which the deadline-family
                # branch below treats as retry-next-tick.
                #
                # Why TWO nested scopes: the managed transaction's __aexit__
                # runs its ROLLBACK while this block unwinds - AFTER the
                # tick's own scope expires, where no timer will cancel
                # again - and a stalled transport parks that ROLLBACK on
                # asyncpg's pending cancellation forever. The inner scope
                # ends at the iteration's nominal tick deadline (the
                # factory-grant arithmetic inside tick_cron is sized from
                # it, and its own write reserve lives inside that pot), and
                # the outer scope adds the unwind share beyond it, so a
                # parked ROLLBACK is cut too. Whatever the iteration spends
                # past the tick's deadline is repaid from the loop's period
                # at the bottom of the iteration, so the stamp-to-stamp gap
                # stays inside the timeout + period arithmetic the settings
                # validator enforces at load time.
                async with self._cron_tick_scope(conn, iteration_end):
                    if dirty_conn is not None:
                        # Deferred repair: the previous failure left this
                        # conn's transaction state unknown, so clear it
                        # BEFORE the tick's transaction opens - never in the
                        # failure handler itself, where an await has no
                        # timer of its own. reset() is the only public
                        # operation that clears both halves of the leaked
                        # state: the FAILED top-level transaction object and
                        # the server-side transaction (its reset query is
                        # the same one the pool runs on every release; the
                        # next tick's commit gate re-arms its LISTEN). One
                        # residue worth naming: a ``leader_conn_factory``
                        # setup hook that sets session GUCs has them reset
                        # and not replayed - TaskQ itself sets none, and the
                        # repair runs only after a failed tick, never on the
                        # healthy path. Riding this scope adds nothing to
                        # the worst-case iteration cost the settings
                        # validator models. Unconditional, not gated on
                        # is_in_transaction(): that signal reads only the
                        # protocol state, so the case where BEGIN never
                        # reached the server - only the client-side
                        # transaction object is dirt - would skip the
                        # repair and kill the next tick with
                        # NoActiveSQLTransactionError.
                        repair_in_flight = True
                        try:
                            await conn.reset()
                        except asyncio.CancelledError:
                            task = asyncio.current_task()
                            if task is None or task.cancelling() > 0:
                                # A real cancellation request - shutdown, or
                                # this scope's own cut on its way to becoming
                                # TimeoutError at the context manager's
                                # exit. It must stay a cancellation.
                                raise
                            # A spurious CancelledError from asyncpg, not a
                            # cancellation of this task: the previous
                            # repair was cut while parked on the very reply
                            # the stall is still holding, and asyncpg raises
                            # that cancelled future at the next wire
                            # operation instead of parking again. No round
                            # trip can reach this conn - not even a graceful
                            # close - until the held reply arrives, so this
                            # is the second consecutive failed repair: end
                            # the conn now, and let the tick's own
                            # transaction() below surface the closed conn to
                            # the conn-state branch, which drops it, demotes,
                            # and hands leadership over through the loop's
                            # own path. This iteration's deadline is still
                            # fresh - the spurious cancel is raised
                            # immediately - so that path costs it almost
                            # nothing.
                            self._terminate_unrepairable_cron_conn(
                                conn, consecutive=failed_repairs + 1
                            )
                            dirty_conn = None
                            failed_repairs = 0
                        except Exception as exc:
                            if type(exc) is TimeoutError or isinstance(
                                exc, asyncpg.QueryCanceledError
                            ):
                                # Deadline family cut the repair itself (this
                                # scope's timer, or the conn's own command
                                # timeout): re-raise so the deadline branch
                                # below records the cut and counts it.
                                raise
                            # Anything else (a closed conn, a conn without
                            # reset, a driver-side error the deadline family
                            # does not cover): report it and KEEP the record.
                            # A tick that appears to succeed is not proof the
                            # state is clean: with the leaked top-level
                            # transaction still on the conn, the next
                            # transaction() is a nested SAVEPOINT whose
                            # RELEASE returns while nothing commits - the
                            # incident itself, invisible to the tick's own
                            # success. A dead conn still takes the conn-state
                            # branch below on its InterfaceError. Count this
                            # failure toward the same give-up bound as a cut:
                            # at the limit the conn is terminated and the
                            # next iteration's conn-state branch drops and
                            # demotes, bounding the unknown state instead of
                            # retrying it for the process's life.
                            failed_repairs += 1
                            log.warning(
                                "cron-conn-repair-failed",
                                kind="cron_conn_repair_failed",
                                worker_id=str(self._worker_id),
                                error=repr(exc),
                                consecutive=failed_repairs,
                            )
                            if failed_repairs >= _CRON_REPAIR_GIVE_UP_AFTER:
                                self._terminate_unrepairable_cron_conn(
                                    conn, consecutive=failed_repairs
                                )
                                dirty_conn = None
                                failed_repairs = 0
                        else:
                            log.info(
                                "cron-conn-repaired",
                                kind="cron_conn_repaired",
                                worker_id=str(self._worker_id),
                                consecutive=failed_repairs,
                            )
                            dirty_conn = None
                            failed_repairs = 0
                        repair_in_flight = False
                    if (
                        self._stopping()
                        or shutdown.is_set()
                        or not self._deps.leading()
                        or self._demotion_count() != gen
                    ):
                        # The deferred repair is an await a stop signal or a
                        # watchdog demotion can span. The transaction below
                        # commits schedule fires, so it must not open under a
                        # worker that stopped or a term the iteration no
                        # longer holds; skip straight to the entry gate,
                        # which parks. The scope unwinds cleanly - the
                        # repair completed or the conn was terminated above.
                        continue
                    # The tick's own scope, ending at the iteration's nominal
                    # tick deadline: the transaction's __aexit__ (the COMMIT
                    # on success, the ROLLBACK on unwind) runs inside it, and
                    # only a ROLLBACK outliving it falls to the outer scope's
                    # unwind share - so a parked unwind is cut rather than
                    # parking the loop with no timer left.
                    tick_elected_at = (
                        self._deps.leader_term.elected_at
                        if self._deps.leader_term is not None
                        else None
                    )
                    async with asyncio.timeout_at(tick_deadline_at):
                        async with conn.transaction():
                            tx_entered = True
                            fired = await tick_cron(
                                conn,
                                self._deps.settings,
                                self._backend,
                                self._deps.settings.schema_name,
                                self._worker_id,
                                limit=self._deps.settings.cron_tick_limit,
                                actor_policies=self._actor_policies,
                                # The same instant this scope expires, so a
                                # factory wait can never be granted past it.
                                tick_deadline_at=tick_deadline_at,
                                is_leader=lambda elected_at=tick_elected_at, generation=gen: (
                                    not shutdown.is_set()
                                    and not self._deps.shutdown_start_event.is_set()
                                    and self._deps.leading()
                                    and self._demotion_count() == generation
                                    and (
                                        self._deps.leader_term.elected_at
                                        if self._deps.leader_term is not None
                                        else None
                                    )
                                    == elected_at
                                ),
                            )
                if (
                    not shutdown.is_set()
                    and not self._deps.shutdown_start_event.is_set()
                    and self._deps.leading()
                    and self._demotion_count() == gen
                ):
                    guard.ok()
            except TRANSIENT_PG_ERRORS as exc:
                # Why TRANSIENT_PG_ERRORS first: a hand-rolled isinstance
                # classification misses 7 of the 12 transient shapes
                # (DeadlockDetectedError, SerializationError,
                # AdminShutdownError, etc.). Deadlock and serialization
                # inside a transaction are routine, not surprises, and 5
                # consecutive ones kill the worker via the backstop guard.
                if type(exc) is TimeoutError or isinstance(exc, asyncpg.QueryCanceledError):
                    # Deadline family (iteration deadline or server-side
                    # cancel). Keep the conn and retry: dropping it (and
                    # demoting) on every slow tick would churn leadership
                    # during catch-up bursts. But a responsive socket is not
                    # a known-clean transaction state: a cut landing inside
                    # asyncpg's Transaction.start() leaves the conn holding
                    # a server-side transaction nobody will end (the cancel
                    # reaches an idle backend and is ignored) and a FAILED
                    # top-level transaction object every later tick would
                    # nest inside as a savepoint, so nothing a tick writes
                    # could ever commit. Record the state as unknown against
                    # this conn; the next iteration repairs it inside its
                    # own fresh deadline, before the tick's transaction
                    # opens.
                    #
                    # Why type(exc) is, not isinstance: TimeoutError is an
                    # OSError subclass, isinstance would also match raw
                    # OSError here, but the deadline family (asyncio.timeout /
                    # command_timeout) must keep the conn, while a raw OSError
                    # (socket death) must drop it.
                    record_sweep_timeout("cron")
                    if repair_in_flight:
                        # The deadline cut the REPAIR, not the tick: the conn
                        # is known-dirty and, while the transport stalls,
                        # cannot be cleaned - asyncpg parks every wire
                        # operation on the pending cancellation whose reply
                        # is missing. Count it, and at the limit stop
                        # waiting: terminate synchronously (no server reply
                        # needed; Postgres rolls the transaction back on
                        # disconnect, releasing whatever it holds) and leave
                        # the drop to the next iteration, whose fresh budget
                        # pays for the helper's bounded close of the monitor
                        # conn. An await HERE would have no timer at all:
                        # this handler sits outside the iteration scope, and
                        # the just-expired one will not cancel again.
                        failed_repairs += 1
                        log.warning(
                            "cron-conn-repair-cut",
                            kind="cron_conn_repair_cut",
                            worker_id=str(self._worker_id),
                            error=repr(exc),
                            consecutive=failed_repairs,
                        )
                        if failed_repairs >= _CRON_REPAIR_GIVE_UP_AFTER:
                            self._terminate_unrepairable_cron_conn(conn, consecutive=failed_repairs)
                            dirty_conn = None
                            failed_repairs = 0
                    else:
                        dirty_conn = conn
                        log.warning(
                            "cron-tick-timeout",
                            kind="cron_tick_timeout",
                            worker_id=str(self._worker_id),
                            error=repr(exc),
                        )
                elif isinstance(
                    exc, (asyncpg.PostgresConnectionError, asyncpg.InterfaceError, OSError)
                ):
                    # Conn-state family: the conn is dead or unusable. Drop
                    # it and rebuild on a later tick. A failure on a conn a
                    # reload already retired must not demote or close the
                    # replacement.
                    if self._cron_conn is conn and self._demotion_count() == gen:
                        await self._close_leader_owned_conns(
                            expected_cron_conn=conn,
                            expected_demotion_count=gen,
                        )
                        log.warning(
                            "cron-conn-lost",
                            kind="cron_conn_lost",
                            worker_id=str(self._worker_id),
                            error=repr(exc),
                        )
                else:
                    # Other transient (deadlock, serialization, admin
                    # shutdown, cannot-connect-now, too-many-connections,
                    # idle-session timeouts): retry next tick. The conn may
                    # or may not be dead, the next tick's transaction()
                    # will surface a conn-state error if it is, and the
                    # transaction rolls back for deadlock/serialization
                    # leaving the conn usable. The transaction state is not
                    # known either way - the failure may have landed inside
                    # Transaction.start() exactly as the deadline family
                    # can - so record it and let the next iteration's
                    # repair verify the conn is clean before reuse.
                    dirty_conn = conn
                    log.warning(
                        "cron-tick-transient",
                        kind="cron_tick_transient",
                        worker_id=str(self._worker_id),
                        error=repr(exc),
                    )
            except Exception as exc:
                # Backstop for anything outside the transient set (see
                # _transient.py): tolerated and logged a few times (this
                # loop's historical blanket catch), then deliberately fatal
                # rather than retrying a real bug forever. Cleanup and log
                # before guard.unexpected so the fatal iteration still drops
                # the conn and the cron-specific log survives. A stale
                # InternalClientError is old-generation protocol teardown and
                # stays quiet; every other failure still logs and reaches the
                # guard while its cleanup is fenced on the rotation generation.
                stale = self._cron_conn is not conn or self._demotion_count() != gen
                if not self._is_stale_internal_client_error(exc, stale=stale):
                    if not stale:
                        await self._close_leader_owned_conns(
                            expected_cron_conn=conn,
                            expected_demotion_count=gen,
                        )
                    log.warning(
                        "cron-tick-failed",
                        kind="cron_tick_unexpected",
                        worker_id=str(self._worker_id),
                        error=repr(exc),
                    )
                    guard.unexpected(exc)
            except asyncio.CancelledError:
                # A cancellation ends this loop (run()'s TaskGroup is
                # unwinding); the classification branches above never see
                # a BaseException. Whether the managed transaction was
                # entered decides what is safe.
                if not tx_entered:
                    # The transaction never entered, so its state is
                    # unknown, and no repair round trip can complete now:
                    # every asyncpg wire operation - close() and the
                    # ROLLBACK a reset would send alike - first awaits the
                    # pending statement cancellation, and the reply that
                    # resolves it is exactly what the cancellation left
                    # outstanding. End the conn with the bounded helper
                    # instead: the graceful attempt is expected to exhaust
                    # its bound here (close parks on that same pending
                    # cancellation) and terminate, and Postgres rolls the
                    # transaction back on disconnect. teardown family: a
                    # cancelled cron loop happens only while run()'s
                    # TaskGroup unwinds, so an ordinary shutdown must not
                    # page as a mid-run close.
                    async with self._deps.leader_conn_lock:
                        detached = (
                            self._detach_leader_conns(("cron_conn",))
                            if self._cron_conn is conn
                            else []
                        )
                    await self._retire_detached_conns(
                        detached,
                        mid_run=False,
                        close_timeout=CLOSE_TIMEOUT_SECS,
                    )
                raise
            finally:
                # fired is bound only when tick_cron returned; a timed-out
                # tick records duration without a row sample (a 0-row sample
                # would be indistinguishable from a healthy empty tick).
                _metric_duration("cron", start)
                if fired is not None:
                    _metric_rows("cron", fired)
                    if (
                        not shutdown.is_set()
                        and not self._deps.shutdown_start_event.is_set()
                        and self._deps.leading()
                        and self._demotion_count() == gen
                    ):
                        record_sweep_success("cron")
            # The loop's period, minus whatever the iteration spent PAST the
            # tick's deadline (the unwind share a parked ROLLBACK consumed,
            # cut by the outer scope): repaying it keeps the stamp-to-stamp
            # gap inside the timeout + period arithmetic the settings
            # validator enforces at load time. An iteration that never
            # passes the deadline sleeps the full period, exactly as before.
            period_overshoot = max(0.0, time.monotonic() - start - tick_deadline)
            await _sleep_interruptible(
                shutdown, max(0.0, _CRON_TICK_PERIOD_SECS - period_overshoot)
            )

    async def _sweep_loop(self, shutdown: asyncio.Event) -> None:
        await _sweep_loop(self._sweep_ctx, shutdown)

    async def _wf_emit_capacity_drain_once(self) -> None:
        """One global pending-intent drain pass (the pending-intent
        selection + the per-flow bounded drains)."""
        from taskq.workflows._emit import drain_pending_emit_intents
        from taskq.workflows.engine import render_workflow_sql

        settings = self._sweep_ctx.deps.settings
        async with self._wf_emit_drain_lock:
            await drain_pending_emit_intents(
                self._sweep_ctx.deps.dispatcher_pool,
                render_workflow_sql(settings.schema_name),
                acquire_timeout=settings.dispatcher_command_timeout,
            )

    async def _wf_emit_capacity_drain_attempt(self) -> None:
        """Run one drain pass; a failure is logged, never fatal.

        Durable intents own the retry: the sweep table's periodic selection
        resumes whatever a failed pass left behind, so an error here costs
        the notification's acceleration, not the work.
        """
        try:
            await self._wf_emit_capacity_drain_once()
        except Exception as exc:
            log.warning(
                "wf-emit-capacity-drain-failed",
                kind="wf_emit_capacity_drain_failed",
                error_class=type(exc).__name__,
                error=safe_str(exc),
            )

    async def _wf_emit_capacity_drain_loop(self, shutdown: asyncio.Event) -> None:
        """The emit-capacity drain's event arm: a committed capacity
        notification arms the drain immediately; leadership assumption
        performs the initial reconciliation backfill. Durable intents, never
        notifications, are the authority — between arms this loop owns no
        worker slot, claim, flow set, or per-flow task, and the sweep
        table's pending-intent selection at the maintenance interval bounds
        notification loss.

        Only the leading pod holds the subscription. The capacity channel is
        one fleet-wide NOTIFY, so a follower that subscribed would be woken
        by the leader's every drain and then race it for the same intents -
        registry membership is the leadership gate. The subscription is
        entered on promotion and exited on demotion, which the demotion edge
        wakes rather than the next notification or shutdown.
        """
        while not shutdown.is_set():
            if self._stopping() or shutdown.is_set() or not self._deps.leading():
                # The stop gate runs before the park too: once shutdown has
                # begun this pod will never lead again, so the loop parks
                # rather than (re)entering the fleet-wide subscription.
                await self._park_while_not_leading(shutdown)
                continue
            async with self._backend.subscribe_wf_emit_capacity() as event:
                # Leadership assumption's reconciliation backfill; the gate
                # keeps a demotion or shutdown racing subscription entry from
                # starting fresh work here.
                if not shutdown.is_set() and not self._stopping() and self._deps.leading():
                    await self._wf_emit_capacity_drain_attempt()
                # The subscription tears down the moment either stop signal
                # arms (not only on the worker-wide exit): the drain exists
                # to accelerate committed notifications, so a stopping pod
                # holds it only as long as the subscription's own teardown
                # takes.
                while not shutdown.is_set() and not self._stopping():
                    await self._wait_for_any(
                        event,
                        self._deps.leader_demoted_event,
                        self._deps.shutdown_start_event,
                        shutdown,
                    )
                    # Re-check before draining: a notification that raced a
                    # demotion must not run a follower drain, and a demotion
                    # or stop that raced the wait must tear the subscription
                    # down now rather than on the next notification.
                    if shutdown.is_set() or self._stopping() or not self._deps.leading():
                        break
                    event.clear()
                    await self._wf_emit_capacity_drain_attempt()

    async def _prune_loop(self, shutdown: asyncio.Event) -> None:
        await _prune_loop(self._sweep_ctx, shutdown)

    async def _archive_expiry_loop(self, shutdown: asyncio.Event) -> None:
        await _archive_expiry_loop(self._sweep_ctx, shutdown)

    async def _queue_depth_loop(self, shutdown: asyncio.Event) -> None:
        await _queue_depth_loop(self._sweep_ctx, shutdown)

    async def _backlog_detection_loop(self, shutdown: asyncio.Event) -> None:
        await _backlog_detection_loop(self._sweep_ctx, shutdown)

    async def _reservation_slots_loop(self, shutdown: asyncio.Event) -> None:
        await _reservation_slots_loop(self._sweep_ctx, shutdown)

    async def _queue_caps_loop(self, shutdown: asyncio.Event) -> None:
        await _queue_caps_loop(self._sweep_ctx, shutdown)

    async def _queue_partition_gauges_loop(self, shutdown: asyncio.Event) -> None:
        await _queue_partition_gauges_loop(self._sweep_ctx, shutdown)

    async def _stranded_jobs_loop(self, shutdown: asyncio.Event) -> None:
        await _stranded_jobs_loop(self._sweep_ctx, shutdown)

    async def _ratelimit_buckets_loop(self, shutdown: asyncio.Event) -> None:
        await _ratelimit_buckets_loop(self._sweep_ctx, shutdown)


_active_leaders: set[MaintenanceLeader] = set()
