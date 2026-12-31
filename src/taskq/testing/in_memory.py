"""InMemoryBackend, deterministic, single-threaded backend for tests.

The class owns storage and the Backend protocol method bodies (enqueue,
dispatch, heartbeat, terminal writes, attempts, cancel signals, sweeps,
read) plus the sync ``subscribe_wake`` / ``subscribe_cancel_wake``.
Test-runner helpers (``run_until_drained``, ``tick_cancel_polling``,
stubs, events, ``wait_for_batch``) live in :mod:`taskq.testing._runner`;
this module re-exports them as the public testing API.
Reservation slots live in :mod:`taskq.testing._slots`.

Terminal writes (:mod:`taskq.testing._terminal`), enqueue
(:mod:`taskq.testing._enqueue`), reads (:mod:`taskq.testing._reads`),
and dispatch (:mod:`taskq.testing._dispatch`) live in companion
submodules; this module holds the cohesive core: ``__init__``, heartbeat,
cancel signals, sweeps, and schedule CRUD.

Single-threaded by contract, do not share across threads or event loops.

Parity map
----------

Every Backend protocol method models PostgresBackend's CURRENT observable
behavior, verified by differential tests (the seeded-scenario shape of
``tests/test_batch_cap_refusals_parity.py``), not by this docstring. The
archive tier's read semantics are the archive-fallback class: ``get`` and
``get_attempts`` fall back to the archive storage on a hot miss exactly
as PG probes ``jobs_archive`` / ``job_attempts_archive``, the prune
simulation drops the archived jobs' events the way PG's cascade does,
and archive hits carry ``archived=True`` on the row.

The divergences that remain are inherent: the twin cannot model them
without a server. They are simulations, silently standing in for the
production behavior named here:

- Advisory locks and ``SKIP LOCKED`` (``FOR UPDATE``, and the
  ``FOR NO KEY UPDATE`` winner set ``heartbeat_jobs`` renews through):
  single-threaded execution never contends, so lock waits, fencing
  races, and concurrent-claim interleavings answer "uncontended"
  always. ``InMemoryBackend.heartbeat_jobs`` therefore renews every held
  non-disowned row; the contended-skip shape is PG-only, pinned by
  ``tests/test_heartbeat_integration.py::
  test_public_heartbeat_jobs_skips_locked_rows_and_renews_siblings``. A
  test that needs a lost race needs PG.
- Statement timeouts, pool checkouts, and connection lifecycle: no
  driver exists; a timeout abort or a dead connection has no twin shape.
- ``pg_notify`` transport: wake subscriptions are in-process events;
  cross-process payload/channel delivery is not modeled.
- Clock arbitration: the injected Clock stands in for the server clock
  (same predicate, single arbiter), so clock-skew scenarios are exactly
  as wrong as the injected clock is told to be.
- Reclaim-event visibility delay: accepted and ignored (single-threaded
  insertion order already equals commit order; see
  ``_poll_reclaim_events``).
- Result-TTL expiry: evaluated at read time instead of by a leader
  sweep's bounded batch (see ``_post_sweep_result_view``).
- Hypertable/Timescale archive modes: only vanilla-Postgres semantics
  are modeled.
- Dead-letter capture/redrive models vanilla jobs only: ``JobRow`` carries
  no ``step_key``, so a workflow-owned failure's ``owner_kind`` and the
  ``skipped_workflow_owned`` refusal exist only on PG (pinned against the
  real table). Every other DLQ state, reason, and redrive path is mirrored.
"""

import asyncio
import heapq
from collections.abc import Callable, Collection, Iterable, Sequence
from contextlib import AbstractAsyncContextManager as AsyncContextManager
from dataclasses import replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast
from uuid import UUID

import structlog
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq._json import (
    dumps_jsonb_str,
    loads,
    normalize_jsonb_value,
    sanitize_nul_str,
    sanitize_surrogates,
)
from taskq.actor_config import UNSET, ActorConfig, Unset
from taskq.backend._claim_cursor import ClaimCursor
from taskq.backend._cursor import (
    decode_batch_cursor,
    decode_cursor,
    encode_batch_cursor,
    encode_cursor,
)
from taskq.backend._notify import _SubscriberContext
from taskq.backend._protocol import (
    BACKEND_PROTOCOL_VERSION,
    EVENT_KIND_CANCEL_REQUEST,
    EVENT_KIND_DECISION,
    EVENT_KIND_STATE_CHANGE,
    ActorSnapshot,
    AttemptOutcome,
    AttemptRow,
    BatchCounts,
    BatchFilter,
    BatchLookup,
    BatchRow,
    BulkCancelResult,
    CancelFlag,
    DenialReason,
    EnqueueArgs,
    ErrorInfo,
    EventBatch,
    EventRow,
    JobFilter,
    JobId,
    JobRow,
    OperatorSnoozeResult,
    QueueMode,
    QueueSummary,
    ScheduleConvergenceResult,
    ScheduleCreateArgs,
    ScheduleDisabledBy,
    ScheduleRecord,
    ScheduleUpdateArgs,
    SnoozeOutcome,
    WorkerFleetSummary,
    initial_schedule_disabled_by,
    normalize_orphan_schedule_prune_scope,
    normalize_schedule_text_collection,
    validate_list_workers_bounds,
    validate_schedule_key,
    validate_schedule_list_args,
)
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.backend.clock import Clock
from taskq.backend.statemachine import ACTIVE_STATUSES
from taskq.constants import (
    CANCEL_ORIGIN_PENDING,
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_EVENT_POLL_LIMIT,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    DEFAULT_MAX_RETRY_BACKOFF,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    DEFAULT_RECLAIM_POLL_LIMIT,
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    MAX_IDEMPOTENCY_KEY_BYTES,
    MAX_RESULT_BYTES,
    validate_acquire_timeout,
    validate_positive,
)
from taskq.cron import compute_next_fire_after
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
)
from taskq.inspection import (
    DecisionCursor,
    JobDecisionRead,
    JobLineageDescendants,
    JobLineageRow,
)
from taskq.queue_capacity import (
    BudgetedDispatchState,
    QueueCapacityBudgets,
    QueueWakeSignal,
)
from taskq.queue_retirement import (
    QUEUE_RETIREMENT_BLOCKER_CAP,
    OverrideRetargetResult,
    QueueRetirementStatus,
)
from taskq.retry import OnCancel, OnRetryExhausted, OnSuccess, RetryClassifierHook, RetryPolicy
from taskq.testing._batch import (
    _abort_batch,
    _complete_batch,
    _count_batch_non_terminal,
    _create_batch,
    _enqueue_batch_atomic,
    _get_batch,
    _increment_batch_failures,
    _list_batches,
    _lookup_batch,
    _prune_old_batches,
    _reset_batch_failures,
)
from taskq.testing._cancel_bulk import _cancel_where, _list_cancel_candidates
from taskq.testing._dispatch import (
    _dispatch_batch,
    _dispatch_budgeted,
    _set_queue_max_concurrent,
    _set_queue_max_concurrent_per_key,
    _set_queue_mode,
    _set_queue_paused,
    _set_queue_retiring,
)
from taskq.testing._dlq import (
    _dead_letter_summary,
    _discard_dead_letters,
    _get_dead_letter,
    _list_dead_letters,
    _prune_closed_dead_letters,
    _redrive_dead_letter,
    _redrive_dead_letters,
)
from taskq.testing._dlq import (
    capture_transition as _capture_dlq_transition,
)
from taskq.testing._enqueue import (
    _enqueue,
    _enqueue_batch,
    _enqueue_batch_fast,
    _enqueue_with_conn,
    _scan_singleton_preflight,
)
from taskq.testing._operator_snooze import (
    snooze_job as _snooze_job,
)
from taskq.testing._operator_snooze import (
    snooze_job_with_conn as _snooze_job_with_conn,
)
from taskq.testing._reads import (
    _count_pending_jobs,
    _get,
    _get_actor_max_pending,
    _get_actor_queues,
    _get_actor_snapshots,
    _get_attempts,
    _get_events,
    _has_active_descendants,
    _latest_event_id,
    _list_jobs,
    _poll_job_events,
    _poll_reclaim_events,
    _queue_summary,
    _read_job_decisions,
    _read_job_lineage_ancestors,
    _read_job_lineage_children,
    _read_job_lineage_descendants,
    _schedule_read_copy,
)
from taskq.testing._retirement import (
    _queue_retirement_status,
    _queue_retirement_statuses,
    _retarget_queue_overrides,
)
from taskq.testing._runner import (
    PassthroughPayload,
    StubFn,
    _actor_config_with_jsonb_metadata,  # pyright: ignore[reportPrivateUsage]  # Why: co-located helper shared between in_memory.py and _runner.py
    _ArchivedJobRow,  # pyright: ignore[reportPrivateUsage]  # Why: co-located test types shared between in_memory.py and _runner.py
    _InMemoryActorConfig,  # pyright: ignore[reportPrivateUsage]  # Why: co-located test types shared between in_memory.py and _runner.py
    wait_for_batch,
)
from taskq.testing._runner import (
    advance_clock_to as _advance_clock_to,
)
from taskq.testing._runner import (
    archive_terminal_jobs as _archive_terminal_jobs,
)
from taskq.testing._runner import (
    expire_archived_jobs as _expire_archived_jobs,
)
from taskq.testing._runner import (
    get_archived as _get_archived,
)
from taskq.testing._runner import (
    register_actor_config as _register_actor_config,
)
from taskq.testing._runner import (
    register_actor_configs as _register_actor_configs,
)
from taskq.testing._runner import (
    register_cancel_event as _register_cancel_event,
)
from taskq.testing._runner import (
    register_stub as _register_stub,
)
from taskq.testing._runner import (
    run_until_drained as _run_until_drained,
)
from taskq.testing._runner import (
    tick_cancel_polling as _tick_cancel_polling,
)
from taskq.testing._slots import _SlotTable
from taskq.testing._sweeps import (
    _deadline_sweep,
    _reclaim_expired_locks,
    _scheduled_to_pending,
)
from taskq.testing._terminal import (
    _mark_abandoned,
    _mark_cancelled,
    _mark_failed_or_retry,
    _mark_interrupted,
    _mark_retry_after,
    _mark_snoozed,
    _mark_succeeded,
    _mark_succeeded_with_conn,
    _retry_job,
    _write_attempt,
    _write_cancel_escalation,
)
from taskq.types import ArchiveExpiryResult, PruneResult

if TYPE_CHECKING:
    # TYPE_CHECKING-only: a runtime taskq.actor import would pull asyncpg
    # into the driver-free testing boundary (pinned by
    # test_testing_surface_imports_without_heavy_dependencies).
    from taskq.actor import ActorRef

__all__ = [
    "BACKEND_PROTOCOL_VERSION",
    "InMemoryBackend",
    "PassthroughPayload",
    "StubFn",
    "decode_batch_cursor",
    "decode_cursor",
    "encode_batch_cursor",
    "encode_cursor",
    "wait_for_batch",
]

logger = structlog.get_logger("taskq.testing.in_memory")

_EXPECTED_PROTOCOL_VERSION = 5
if BACKEND_PROTOCOL_VERSION != _EXPECTED_PROTOCOL_VERSION:
    raise RuntimeError(
        f"InMemoryBackend was built for protocol v{_EXPECTED_PROTOCOL_VERSION}; "
        f"current BACKEND_PROTOCOL_VERSION is {BACKEND_PROTOCOL_VERSION}. "
        "Update the implementation."
    )


# The lease the store stamps on a running row written without one, the
# same lease ``run_until_drained`` dispatches with (``testing/_runner.py``)
# and ``enqueue_and_dispatch_memory`` uses (``testing/jobs.py``): the
# twin's canonical lock lease.
_STORE_STAMP_LEASE = timedelta(seconds=60)


class _JobStore(dict[JobId, JobRow]):
    """The twin's ``jobs`` table, the single choke point every row write shares.

    Postgres has exactly one writer that moves a row to ``running``, the
    dispatch CTE, and it stamps ``lock_expires_at = clock_timestamp() +
    lock_lease`` unconditionally (``backend/_dispatch_sql.py``), so a
    ``running`` row without a lease never exists there. The twin enforces
    the same invariant here: a ``running`` row stored without a lease gets
    one stamped from the injected clock, so the lease-less running row ,
    which the reclaim sweep's NULL guard (``lock_expires_at is not None``,
    the twin of PG's NULL-false ``lock_expires_at < bound``) can never
    select, leaving it no reachable exit, is unrepresentable in the twin
    too. Writers that carry their own lease (dispatch, heartbeat) are
    untouched: the stamp fires only for a lease-less ``running`` write.
    """

    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self._clock = clock
        self._on_transition: Callable[[JobRow | None, JobRow], None] | None = None

    def observe_transitions(self, callback: Callable[[JobRow | None, JobRow], None]) -> None:
        """Install the post-write observer (the dead-letter capture seam).

        The store stays the single choke point every row write shares; the
        backend, which owns the DLQ state, decides what a transition means.
        """
        self._on_transition = callback

    def __setitem__(self, key: JobId, row: JobRow) -> None:
        old = self.get(key)
        if row.status == "running" and row.lock_expires_at is None:
            row = replace(row, lock_expires_at=self._clock.now() + _STORE_STAMP_LEASE)
        super().__setitem__(key, row)
        if self._on_transition is not None:
            self._on_transition(old, row)


class InMemoryBackend:
    """Deterministic, in-memory backend for unit tests.

    All state is held as per-instance attributes: no module-level
    mutable state, no class-level caches.  Two ``InMemoryBackend`` instances
    created in the same test session are fully isolated.

    Single-threaded by contract, do not share across threads or event loops.
    Intra-coroutine re-entry within a single event loop is acceptable;
    cross-thread use is a caller bug.
    """

    BACKEND_PROTOCOL_VERSION: ClassVar[int] = BACKEND_PROTOCOL_VERSION

    supports_transactional_simulation: ClassVar[bool] = (
        True  # Why: in-memory backend has no real transactions; SubJobEnqueuer buffers and flushes/discards to simulate rollback semantics.
    )

    supports_progress_stream: ClassVar[bool] = (
        False  # Why: no pub/sub channel and no event table to poll; JobHandle.progress_stream refuses up front (NotImplementedError) instead of naming this class via a client -> testing import.
    )

    scheduled_to_pending_emits_wake: ClassVar[bool] = (
        True  # Why: _scheduled_to_pending sets the in-process wake subscribers itself, the twin of PG's in-transaction pg_notify.
    )

    def __init__(
        self,
        clock: Clock,
        cancellation_grace_period: timedelta = timedelta(seconds=30),
        cleanup_grace_period: timedelta = timedelta(seconds=30),
        *,
        actor_configs: Iterable[ActorConfig] | None = None,
        result_max_bytes: int = MAX_RESULT_BYTES,
        max_retry_backoff: timedelta = DEFAULT_MAX_RETRY_BACKOFF,
        idempotency_max_bytes: int = MAX_IDEMPOTENCY_KEY_BYTES,
    ) -> None:
        self._clock = clock
        self._result_max_bytes = result_max_bytes
        self._idempotency_max_bytes = idempotency_max_bytes
        self._cancellation_grace = cancellation_grace_period
        self._cleanup_grace = cleanup_grace_period
        # The WorkerSettings.max_retry_backoff knob, carried the same way
        # the grace knobs above are: the reclaim sweep twin clamps the
        # reschedule delay at min(row cap, this ceiling), mirroring the
        # PG sweep's bound parameter.
        self._max_retry_backoff = max_retry_backoff
        # The claim cursor's knob, carried like the knobs above: the
        # dispatch twin reads it per round (0 disables the cursor - the
        # naive shape). The default mirrors WorkerSettings'
        # claim_cursor_reset_seconds' opt-in default (0 = disabled, the
        # A/B-measured posture), not the mechanism's 60s cadence constant
        # (backend/_claim_cursor.py CLAIM_CURSOR_RESET_SECONDS) - the
        # posture and the cadence are deliberately different numbers.
        self._claim_cursor_reset_seconds: float = 0.0
        self._worker_id: UUID = new_uuid()

        # Dead-letter storage. The open-source index is the twin of the
        # partial unique index: at most one open episode per source row.
        self._dead_letters: dict[UUID, DeadLetterEntry] = {}
        self._dead_letter_open_by_source: dict[JobId, UUID] = {}

        self._jobs: _JobStore = _JobStore(clock)
        self._jobs.observe_transitions(self._observe_job_transition)
        # The claim cursor: this backend's per-queue high-water mark of
        # successfully-claimed ids, the twin of PostgresBackend's (see
        # backend/_claim_cursor.py). Clocked by the backend's own clock so
        # tests drive the jitter reset like every other clocked seam.
        self._claim_cursor = ClaimCursor(clock=clock.monotonic)
        self._attempts: dict[JobId, list[AttemptRow]] = {}
        self._events: list[EventRow] = []
        # The event-prune watermark twin (PG: job_events_prune_state,
        # migration 01.00.20_02): the highest event id any deleter has
        # committed a delete below-or-at. Advanced by the prune
        # simulation (testing/_runner.archive_terminal_jobs, the mirror
        # of the PG cascade) so _poll_reclaim_events' gap gate sees the
        # same signal both backends raise.
        self._events_pruned_through: int = 0
        # The clock instant the prune that advanced the watermark committed;
        # the decision-retention signal compares a job's creation against it.
        self._events_pruned_through_at: datetime | None = None
        self._idempotency_index: dict[tuple[str, str], JobId] = {}
        self._event_seq: int = 0
        self._cancel_observed_at: dict[JobId, datetime] = {}
        self._cancel_events: dict[JobId, asyncio.Event] = {}
        # The (job, task) of the attempt run_until_drained is currently
        # executing, keyed by job id so only the abandon of the job
        # actually in flight can act on it. tick_cancel_polling's
        # both-graces arm cancels it through the shared first-delivery
        # cancel (deliver_first_cancel), the runner's mirror of production
        # phase 2, so a non-cooperative attempt cannot park the drain
        # forever beside a row that already says abandoned. None whenever no
        # attempt is executing.
        self._inflight_attempt: tuple[JobId, asyncio.Task[object]] | None = None
        self._wake_subscribers: set[asyncio.Event] = set()
        self._wake_queues: dict[asyncio.Event, frozenset[str] | None] = {}
        self._cancel_wake_subscribers: set[asyncio.Event] = set()
        # Leadership wake registry: parity with the PG backend's
        # subscribe_leader_wake keeps the differential tests honest about
        # the subscription contract. The in-memory backend never emits the
        # broadcast (there is no LISTEN wire); the event is set only by a
        # test that drives the wake by hand.
        self._leader_wake_subscribers: set[asyncio.Event] = set()
        # The emit-capacity notification seam's subscribers (the leader
        # drain loop's event): the same subscriber-event/context-manager
        # discipline as the leadership wake — the in-memory backend never
        # emits it (no LISTEN wire is invented); the event is set only by
        # a test that drives the notification by hand. Delivery is a hint
        # only; the durable pending intents and the bounded maintenance
        # selection remain the correctness authority.
        self._wf_emit_capacity_subscribers: set[asyncio.Event] = set()
        # The queue-configuration seam's subscribers (the queue-cap refresh
        # loop's event): the same discipline again, and again nothing in
        # memory emits it - there is no ``queues`` table here to write, so a
        # test drives the wake by hand.
        self._queue_control_subscribers: set[asyncio.Event] = set()
        self._actor_stubs: dict[str, StubFn] = {}
        self._actor_configs: dict[str, _InMemoryActorConfig] = {}
        self._actor_configs_meta: dict[str, ActorConfig] = {}
        # Mirror of actor_config.last_claimed_at (the cross-round actor
        # rotation stamp the dispatch cut orders by):
        # PG stamps claiming actors with the statement's wall time, which
        # is strictly increasing across rounds; a frozen FakeClock cannot
        # supply that, so the twin stamps with a per-backend tick
        # incremented once per claiming dispatch round. Same-round winners
        # share one tick and fall through to scheduled_at/id, exactly the
        # tie shape PG's single statement_timestamp() produces, and an
        # actor never claimed has no entry, mirroring NULL (sorts first).
        self._actor_claim_ticks: dict[str, int] = {}
        self._claim_tick: int = 0
        if actor_configs is not None:
            for cfg in actor_configs:
                self._actor_configs_meta[cfg.actor] = cfg
        self._slot_table: _SlotTable | None = None
        self._archive: dict[JobId, _ArchivedJobRow] = {}
        self._archive_attempts: dict[JobId, list[AttemptRow]] = {}
        self._schedules: dict[UUID, ScheduleRecord] = {}
        # Secondary index over the store's ``(actor, name)`` uniqueness key,
        # the twin of PG's cron_schedules_actor_name_key. Every schedule write
        # and delete goes through _put_schedule / _pop_schedule so the two
        # tables cannot drift; the by-key read, delete, create, and converge
        # then cost one dict lookup instead of a per-actor scan.
        self._schedules_by_key: dict[tuple[str, str], UUID] = {}
        self._queues: dict[str, QueueMode] = {}
        # Every queue name that has a `queues` row in the twin: a mode, pause,
        # or cap write creates one and a resume or cleared cap leaves it in
        # place, exactly as the table row survives. ``queue_summary`` reads
        # this set as the queue universe, so a configured-but-idle queue
        # stays visible after a resume. Per-queue concurrency caps live in
        # ``_slot_table`` as a single source of truth shared by admission
        # headroom and ``queue_summary``.
        self._configured_queues: set[str] = set()
        # The paused queue set: the mirror of `queues.paused_at IS NOT NULL`.
        # A set, not a timestamp map: the twin simulates claim selection and
        # nothing on the claim path reads a pause's age (the age belongs to
        # the admin UI and the gauge, both PG reads).
        self._paused_queues: set[str] = set()
        # The retiring queue map: queue name -> the first retiring instant,
        # the mirror of `queues.retiring_at`. Placement is fenced eagerly
        # against its membership; dispatch remains open for rows already
        # placed.
        self._retiring_queues: dict[str, datetime] = {}
        # The mirror of `queues.max_concurrent_per_key`: a queue absent from
        # this map has no per-partition cap. Keyed by queue name because the
        # column lives on the queue row; partition slot rows live in the slot
        # table, not in this configuration map.
        self._max_concurrent_per_key: dict[str, int] = {}
        self._batches: dict[UUID, BatchRow] = {}

    # ── Test helpers ────────────────────────────────────────────────────

    @property
    def worker_id(self) -> UUID:
        """This backend's synthetic worker id, the identity every dispatch
        claims under (``run_until_drained``, ``enqueue_and_dispatch_memory``)
        and the value actors observe as ``ctx.worker_id``. Read-only: the
        identity is fixed for the backend's lifetime, like a real worker's."""
        return self._worker_id

    @property
    def slot_table(self) -> _SlotTable:
        if self._slot_table is None:
            self._slot_table = _SlotTable()
        return self._slot_table

    def advance_clock_to(self, when: datetime) -> None:
        _advance_clock_to(self, when)

    def register_stub(
        self,
        actor_name: "str | ActorRef[Any, Any]",
        fn: StubFn,
        *,
        retry: RetryPolicy | None = None,
        non_retryable_exceptions: tuple[type[BaseException], ...] | Unset = UNSET,
        retry_classifier: RetryClassifierHook | Unset | None = UNSET,
        on_retry_exhausted: OnRetryExhausted | Unset | None = UNSET,
        on_retry_exhausted_timeout: float | Unset = UNSET,
        on_success: OnSuccess | Unset | None = UNSET,
        on_success_timeout: float | Unset = UNSET,
        on_cancel: OnCancel | Unset | None = UNSET,
        on_cancel_timeout: float | Unset = UNSET,
        result_ttl: timedelta | Unset | None = UNSET,
        payload_type: type[BaseModel] | None = None,
    ) -> None:
        """Register the stub ``run_until_drained`` executes for an actor.

        ``fn`` is called as ``fn(payload, ctx)`` with the job row's raw
        payload dict and a duck-typed context (``job_id``, ``attempt``,
        ``worker_id``, ``span``, cancellation and progress members); it may
        be ``async def`` or plain ``def`` and returns the job's result.

        Pass the :class:`~taskq.actor.ActorRef` rather than its name: the
        runner then validates payloads against the actor's declared model
        and inherits its full execution policy (``retry``,
        ``non_retryable_exceptions``, ``retry_classifier``, the three
        hooks with their timeouts, and the worker-side ``result_ttl``
        fallback). Every policy argument can be overridden on its own, so
        a test can replace the actor's retry curve or silence a hook with
        ``None``. A bare actor name inherits nothing and keeps the
        historical stub defaults: a zero-jitter retry curve, no
        non-retryable exceptions, no hooks, 3-second hook timeouts, and
        no ``result_ttl`` fallback.

        The retry attempt budget and retry kind always come from the job
        row, stamped when the job was enqueued; ``retry`` only supplies
        the curve scalars the failure classifier reads. ``result_ttl``
        mirrors the ``@actor(result_ttl=...)`` literal: it applies when no
        stored ``actor_config`` TTL exists and never rewrites stored
        configuration; explicit ``None`` suppresses that fallback.
        Re-registration replaces the actor's stub and policy wholesale.
        """
        _register_stub(
            self,
            actor_name,
            fn,
            retry=retry,
            non_retryable_exceptions=non_retryable_exceptions,
            retry_classifier=retry_classifier,
            on_retry_exhausted=on_retry_exhausted,
            on_retry_exhausted_timeout=on_retry_exhausted_timeout,
            on_success=on_success,
            on_success_timeout=on_success_timeout,
            on_cancel=on_cancel,
            on_cancel_timeout=on_cancel_timeout,
            result_ttl=result_ttl,
            payload_type=payload_type,
        )

    def register_cancel_event(self, job_id: JobId, event: asyncio.Event) -> None:
        _register_cancel_event(self, job_id, event)

    def _observe_job_transition(self, old: JobRow | None, new: JobRow) -> None:
        """The store's post-write hook: capture/reopen dead-letter episodes.

        Runs for every row write in the twin, which is what makes the
        mirror observe the same transitions as the PG trigger regardless of
        which writer produced them.
        """
        _capture_dlq_transition(self, old, new)

    # ── Event and attempt helpers ────────────────────────

    async def get_events(self, job_id: JobId) -> list[EventRow]:
        return await _get_events(self, job_id)

    async def poll_reclaim_events(
        self,
        after_id: int,
        limit: int = DEFAULT_RECLAIM_POLL_LIMIT,
        *,
        visibility_delay: timedelta | None = None,
    ) -> list[EventRow]:
        return await _poll_reclaim_events(self, after_id, limit, visibility_delay=visibility_delay)

    async def poll_job_events(
        self,
        after_id: int,
        *,
        kinds: Sequence[str] | None = None,
        actors: Sequence[str] | None = None,
        queues: Sequence[str] | None = None,
        job_ids: Sequence[UUID | str] | UUID | str | None = None,
        limit: int = DEFAULT_EVENT_POLL_LIMIT,
        visibility_delay: timedelta | None = None,
    ) -> EventBatch:
        return await _poll_job_events(
            self,
            after_id,
            kinds=kinds,
            actors=actors,
            queues=queues,
            job_ids=job_ids,
            limit=limit,
            visibility_delay=visibility_delay,
        )

    async def latest_event_id(self, *, visibility_delay: timedelta | None = None) -> int:
        return await _latest_event_id(self, visibility_delay=visibility_delay)

    async def append_decision_event(self, job_id: JobId, envelope: dict[str, object]) -> int:
        """Append one ``kind='decision'`` row to the event log; return its id.

        The in-memory twin of ``PostgresBackend.append_decision_event`` (the
        internal ``DecisionSink`` seam). The envelope is JSONB-materialized on
        the way in, so a caller-held mapping can never alias stored events.
        """
        detail = cast("dict[str, object]", normalize_jsonb_value(envelope))
        self._event_seq += 1
        self._events.append(
            EventRow(
                event_id=self._event_seq,
                job_id=job_id,
                occurred_at=self._clock.now(),
                kind=EVENT_KIND_DECISION,
                detail=detail,
            )
        )
        return self._event_seq

    async def event_prune_watermark(self) -> int:
        """The twin's event-prune watermark (PG:
        ``job_events_prune_state``, migration 01.00.20_02). Advanced by
        the prune simulation's cascade arm
        (``testing._runner.archive_terminal_jobs``); no sweep on this
        backend deletes events any other way, so no other writer exists.
        Both event streams' gap gates read this through the same
        getattr-probe they apply to the PG backend.
        """
        return self._events_pruned_through

    async def read_job_lineage_ancestors(
        self, job_id: JobId, *, max_edges: int
    ) -> tuple[JobLineageRow, ...]:
        """Raw ancestor chain snapshot for :class:`~taskq.inspection.JobInspector`."""
        return await _read_job_lineage_ancestors(self, job_id, max_edges=max_edges)

    async def read_job_lineage_descendants(
        self,
        root_job_id: JobId,
        *,
        max_depth: int,
        node_budget: int,
        ancestor_job_ids: tuple[JobId, ...] = (),
    ) -> JobLineageDescendants:
        """Raw bounded descendant walk snapshot for ``JobInspector``."""
        return await _read_job_lineage_descendants(
            self,
            root_job_id,
            max_depth=max_depth,
            node_budget=node_budget,
            ancestor_job_ids=ancestor_job_ids,
        )

    async def read_job_lineage_children(
        self, job_id: JobId, *, after: JobId | None, limit: int
    ) -> tuple[JobLineageRow, ...]:
        """Raw keyset-ordered direct-children snapshot for ``JobInspector``."""
        return await _read_job_lineage_children(self, job_id, after=after, limit=limit)

    async def read_job_decisions(
        self, job_id: JobId, *, after: DecisionCursor | None, limit: int
    ) -> JobDecisionRead:
        """Raw decision-event page snapshot for ``JobInspector``."""
        return await _read_job_decisions(self, job_id, after=after, limit=limit)

    def _append_attempt(
        self,
        job_id: JobId,
        attempt: int,
        started_at: datetime | None,
        now: datetime,
        outcome: AttemptOutcome,
        error_class: str | None,
        error_message: str | None,
        error_traceback: str | None,
        worker_id: UUID | None,
        due_at: datetime | None = None,
    ) -> None:
        rows = self._attempts.setdefault(job_id, [])
        # Mirrors the ON CONFLICT (job_id, attempt) DO NOTHING guard every
        # PG job_attempts insert carries (the same guard _write_attempt
        # applies to the direct-write path): the claim's ceiling clamp can
        # repeat an attempt number (a row parked at the smallint ceiling
        # claims again at 32767 with a fresh claim epoch), and PG keeps
        # the first record of the number - "keep the first record, never
        # roll the transition back", the comment on every attempt CTE in
        # backend/_sql_templates.py / _terminal.py. The twin's terminal
        # and deferral writers must not accumulate duplicates PG refused
        # to store: below the ceiling every epoch's number is fresh and
        # the guard is a no-op; at the ceiling it is the doctrine.
        if any(row.attempt == attempt for row in rows):
            return
        duration_ms: int | None = None
        if started_at is not None:
            duration_ms = int((now - started_at).total_seconds() * 1000)
        self._attempts.setdefault(job_id, []).append(
            AttemptRow(
                job_id=job_id,
                attempt=attempt,
                started_at=started_at if started_at is not None else now,
                finished_at=now,
                outcome=outcome,
                error_class=error_class,
                error_message=error_message,
                error_traceback=error_traceback,
                duration_ms=duration_ms,
                worker_id=worker_id,
                metadata={},
                # Mirror of PG's due_at stamp (01.00.20_04): the caller
                # passes the pre-write row's scheduled_at - the same
                # claim-time due time PG's terminal write reads off the
                # row (or, on a reschedule arm, off the UPDATE's
                # OLD.scheduled_at).
                due_at=due_at,
            )
        )

    def _append_state_change_event(
        self,
        job_id: JobId,
        from_state: str,
        to_state: str,
        now: datetime,
        error_class: str | None = None,
        worker_id: UUID | None = None,
        **extra_detail: object,
    ) -> None:
        self._event_seq += 1
        detail: dict[str, object] = {"from_state": from_state, "to_state": to_state}
        if error_class is not None:
            detail["error_class"] = error_class
        if worker_id is not None:
            # JSON-native, matching every PostgreSQL event writer (the
            # detail column is jsonb; a raw UUID round-trips only on this
            # backend and would diverge consumer serialization).
            detail["worker_id"] = str(worker_id)
        detail.update(extra_detail)
        self._events.append(
            EventRow(
                event_id=self._event_seq,
                job_id=job_id,
                occurred_at=now,
                kind=EVENT_KIND_STATE_CHANGE,
                detail=detail,
            )
        )

    def _append_cancel_request_event(
        self,
        job_id: JobId,
        now: datetime,
        reason: str | None,
    ) -> None:
        self._event_seq += 1
        detail: dict[str, object] = {}
        if reason is not None:
            # The reason's shape law, identical to the PG cancel surfaces': a
            # lone surrogate is escaped to its visible form before it is stored
            # (``backslashreplace`` is the identity for every encodable string,
            # so no ordinary reason's bytes move). One seat serves both the
            # single-job and the bulk cancel on this backend.
            detail["reason"] = sanitize_nul_str(sanitize_surrogates(reason))
        self._events.append(
            EventRow(
                event_id=self._event_seq,
                job_id=job_id,
                occurred_at=now,
                kind=EVENT_KIND_CANCEL_REQUEST,
                detail=detail,
            )
        )

    # ── Enqueue ────────────────────────────────────────────────────────

    def _singleton_preflight_row(self, args: EnqueueArgs) -> JobRow | None:
        return _scan_singleton_preflight(self, args)

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        if acquire_timeout is not None:
            validate_acquire_timeout(acquire_timeout)
        return await _enqueue(self, args)

    async def enqueue_with_conn(
        self,
        conn: object,
        args: EnqueueArgs,
    ) -> JobRow:
        return await _enqueue_with_conn(self, conn, args)

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: object = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        return await _enqueue_batch(
            self, args_list, connection=connection, enforce_max_pending=enforce_max_pending
        )

    async def enqueue_batch_fast(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: object = None,
        enforce_max_pending: bool = True,
    ) -> int:
        return await _enqueue_batch_fast(
            self, args_list, connection=connection, enforce_max_pending=enforce_max_pending
        )

    # ── Actor-config registry helpers ───────────────────────────────────

    def register_actor_config(
        self,
        *,
        actor: str,
        max_concurrent: int | None = None,
        max_pending: int | None = None,
        queue: str = "default",
        metadata: dict[str, object] | None = None,
        default_priority: int | None = None,
        actor_tags: Sequence[str] | None = None,
    ) -> None:
        """Register one actor configuration row, the mirror of ``actor_config``.

        ``queue`` is the actor's stored routing assignment: dispatch routes
        unpinned re-pended (``assignment_routed``) rows through it, while a
        durable ``queue_override`` takes precedence, and projects the
        effective route as ``JobRow.claimed_routing_queue`` on claims (the
        in-memory twin of the PostgreSQL gate's ``actor_config.queue`` read). ``default_priority``
        and ``actor_tags`` feed ``get_actor_snapshots`` the way the persisted
        columns feed the PostgreSQL folded read; both are validated and
        normalized by :class:`~taskq.actor_config.ActorConfig`.
        """
        _register_actor_config(
            self,
            actor=actor,
            max_concurrent=max_concurrent,
            max_pending=max_pending,
            queue=queue,
            metadata=metadata,
            default_priority=default_priority,
            actor_tags=actor_tags,
        )

    def register_actor_configs(self, configs: Iterable[ActorConfig]) -> None:
        _register_actor_configs(self, configs)

    def register_actor(self, ref: "ActorRef[Any, Any]") -> None:
        """Register full actor configuration from an :class:`ActorRef`.

        Mirrors ``sync_actor_config`` on PostgreSQL by projecting *ref* via
        :func:`~taskq.actor_config.actor_config_from_ref` (dispatch, capacity,
        retry, and result-expiry fields) and round-tripping ``metadata``
        through :func:`~taskq._json.dumps_jsonb_str` / :func:`~taskq._json.loads`
        so stored values match PostgreSQL ``jsonb`` materialisation (rejecting
        unencodable values and NUL bytes, normalizing JSON shapes, and
        preventing post-registration caller mutations from aliasing stored
        backend state).

        Re-registering an actor overwrites its stored configuration
        (last-write-wins). Registers actor configuration only; install
        execution stubs separately via :meth:`register_stub` when driving
        :meth:`run_until_drained`.
        """
        config = _actor_config_with_jsonb_metadata(ref)
        self._actor_configs_meta[config.actor] = config

    def register_actors(self, refs: "Iterable[ActorRef[Any, Any]]") -> None:
        """Register full actor configuration for each :class:`ActorRef` in *refs*.

        Delegates each ref to :meth:`register_actor`. Install execution stubs
        separately via :meth:`register_stub` when driving
        :meth:`run_until_drained`.
        """
        for ref in refs:
            self.register_actor(ref)

    # ── Dispatch ────────────────────────────────────────────────────────

    def set_queue_mode(self, queue_name: str, mode: QueueMode) -> None:
        _set_queue_mode(self, queue_name, mode)

    async def set_queue_paused(self, name: str, paused: bool) -> None:
        """Pause or resume a queue (the mirror of ``queues.paused_at``).

        The mirror of the ``Backend.set_queue_paused`` seam rather than of
        the operator's connection-level setter: a test that pauses through
        this method drives the same contract production exposes. Raises the
        same :class:`ValueError` the PostgreSQL operator seam raises for a
        name TaskQ would reject, so a test cannot pause a queue production
        could never have created.
        """
        _set_queue_paused(self, name, paused)

    async def paused_queues(self, queues: Sequence[str]) -> set[str]:
        return {queue for queue in queues if queue in self._paused_queues}

    async def set_queue_retiring(self, name: str, retiring: bool) -> None:
        """Mark a queue retiring or clear its retirement (the mirror of
        ``queues.retiring_at``).

        Validates the queue name through the same rule the PostgreSQL
        operator seam applies. Once retiring, every enqueue path refuses new
        placements into the queue with :class:`QueueRetiringError`; existing
        rows keep draining.
        """
        _set_queue_retiring(self, name, retiring)

    async def retiring_queues(self, queues: Sequence[str]) -> set[str]:
        return {queue for queue in queues if queue in self._retiring_queues}

    async def queue_retirement_statuses(
        self,
        queues: Sequence[str] | None = None,
        *,
        cap: int = QUEUE_RETIREMENT_BLOCKER_CAP,
        statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    ) -> dict[str, QueueRetirementStatus]:
        """In-memory mirror of the bounded grouped retirement-status read.

        The same cap semantics and blocker categories as the PostgreSQL
        operator read, over this backend's job and actor-config stores.
        """
        return await _queue_retirement_statuses(
            self, queues, cap=cap, statement_timeout_ms=statement_timeout_ms
        )

    async def queue_retirement_status(
        self,
        queue: str,
        *,
        cap: int = QUEUE_RETIREMENT_BLOCKER_CAP,
        statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    ) -> QueueRetirementStatus:
        """In-memory mirror of the single-queue retirement-status wrapper."""
        return await _queue_retirement_status(
            self, queue, cap=cap, statement_timeout_ms=statement_timeout_ms
        )

    async def retarget_queue_overrides(
        self,
        from_queue: str,
        *,
        to_queue: str | None = None,
        clear: bool = False,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
        statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    ) -> OverrideRetargetResult:
        """In-memory mirror of bounded override retargeting and clearing.

        Updates only ``queue_override``, preserving the placement label, and
        mirrors the target wake or broadcast clear wake.
        """
        return await _retarget_queue_overrides(
            self,
            from_queue,
            to_queue=to_queue,
            clear=clear,
            batch_size=batch_size,
            statement_timeout_ms=statement_timeout_ms,
        )

    def set_queue_max_concurrent(self, queue_name: str, max_concurrent: int | None) -> None:
        """Set or clear a queue's concurrency cap (test-only).

        The mirror of ``set_queue_max_concurrent``: validates the queue name
        and cap domain through the same rules the PostgreSQL operator seam
        applies, records the configured queue, and reconciles its
        ``_SlotTable`` bucket (creating slots on set, marking held surplus
        slots ``draining`` on shrink, and deleting free slots on clear) so
        admission headroom and ``queue_summary`` read one source of truth.
        """
        _set_queue_max_concurrent(self, queue_name, max_concurrent)

    def set_queue_max_concurrent_per_key(
        self, queue_name: str, max_concurrent_per_key: int | None
    ) -> None:
        """Set or clear a queue's per-partition budget (test-only).

        The mirror of ``set_queue_max_concurrent_per_key``: validates the queue
        name and cap domain, requires an existing ``round_robin`` queue row for
        a non-``None`` cap, and stores the cap where admission reads it. The
        queue's own ``max_concurrent`` bucket is a different budget and is left
        untouched; partition buckets are materialised by admission, not here.

        ``set_queue_mode`` refuses to move a queue carrying one of these caps to
        ``strict_fifo``, the same invariant the PostgreSQL seams enforce.
        """
        _set_queue_max_concurrent_per_key(self, queue_name, max_concurrent_per_key)

    async def dispatch_batch(
        self,
        worker_id: UUID,
        queues: list[str],
        limit: int,
        lock_lease: timedelta,
    ) -> list[JobRow]:
        # The all-paused accelerator, the PG round's twin (_dispatch_batch):
        # nothing to claim when every polled queue is paused, so the round
        # returns without walking the job store. A PARTIAL pause needs no
        # filter here - the twin's own row gate (_testing/_dispatch.py) is the
        # authority, exactly as the claim SQL's paused gate is on PG.
        if queues and not (set(queues) - self._paused_queues):
            return []
        return await _dispatch_batch(self, worker_id, queues, limit, lock_lease)

    async def dispatch_budgeted(
        self,
        worker_id: UUID,
        *,
        capacity: int,
        budgets: QueueCapacityBudgets,
        state: BudgetedDispatchState,
        candidate_queues: Sequence[str] | None,
        lock_lease: timedelta,
    ) -> list[JobRow]:
        return await _dispatch_budgeted(
            self,
            worker_id,
            capacity=capacity,
            budgets=budgets,
            state=state,
            candidate_queues=candidate_queues,
            lock_lease=lock_lease,
        )

    # ── Heartbeat ──────────────────────────────────────────────────────

    async def heartbeat_jobs(
        self,
        worker_id: UUID,
        lock_lease: timedelta,
        *,
        disowned: Collection[UUID] = (),
    ) -> int:
        now = self._clock.now()
        excluded = set(disowned)
        count = 0
        for job_id, row in list(self._jobs.items()):
            if (
                row.status == "running"
                and row.locked_by_worker == worker_id
                and job_id not in excluded
            ):
                self._jobs[job_id] = replace(
                    row,
                    lock_expires_at=now + lock_lease,
                    last_heartbeat_at=now,
                )
                count += 1
        return count

    async def extend_reservation_leases(
        self,
        worker_id: UUID,
        lock_lease: timedelta,
        *,
        disowned: Collection[UUID] = (),
    ) -> int:
        now = self._clock.now()
        excluded = set(disowned)
        count = 0
        for job_id, row in list(self._jobs.items()):
            if (
                row.status == "running"
                and row.locked_by_worker == worker_id
                and job_id not in excluded
                and self._slot_table is not None
            ):
                # The count is slot rows renewed, the twin of PG's
                # UPDATE_RESERVATION_LEASES_SQL_TEMPLATE rowcount: dispatch
                # never creates a reservation_slots row (the reservation
                # registry's acquisition does), so a worker holding plain
                # running jobs extends nothing and answers 0. The mirror's
                # slot-table-less default models exactly that deployment -
                # a former `count += 1` fallback here counted every held
                # running job instead, reporting slot renewals production
                # never makes (pinned in
                # tests/test_heartbeat_seam_parity.py).
                count += self._slot_table.extend_leases_for_job(job_id, now, lock_lease)
        return count

    # ── Terminal writes ────────────────────────────────────────────────

    async def mark_succeeded(
        self,
        job_id: JobId,
        worker_id: UUID,
        result: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        return await _mark_succeeded(
            self,
            job_id,
            worker_id,
            result,
            progress_seq,
            progress_state,
            fallback_result_ttl,
            result_bytes=result_bytes,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    async def mark_succeeded_with_conn(
        self,
        conn: object,
        job_id: JobId,
        worker_id: UUID,
        result: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        return await _mark_succeeded_with_conn(
            self,
            conn,
            job_id,
            worker_id,
            result,
            progress_seq,
            progress_state,
            fallback_result_ttl,
            result_bytes=result_bytes,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    async def mark_failed_or_retry(
        self,
        job_id: JobId,
        worker_id: UUID,
        error_info: ErrorInfo,
        retry_delay: timedelta | None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow:
        return await _mark_failed_or_retry(
            self,
            job_id,
            worker_id,
            error_info,
            retry_delay,
            progress_seq,
            progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    async def mark_cancelled(
        self,
        job_id: JobId,
        worker_id: UUID,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        return await _mark_cancelled(
            self,
            job_id,
            worker_id,
            progress_seq,
            progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    async def write_cancel_escalation(
        self,
        job_id: JobId,
        worker_id: UUID,
        phase: Literal[2],
    ) -> bool:
        return await _write_cancel_escalation(self, job_id, worker_id, phase)

    async def mark_abandoned(
        self,
        job_id: JobId,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
    ) -> bool:
        return await _mark_abandoned(self, job_id, progress_seq, progress_state)

    async def mark_snoozed(
        self,
        job_id: JobId,
        worker_id: UUID,
        delay: timedelta,
        *,
        metadata_update: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        outcome: SnoozeOutcome = "snoozed",
        attempt: int | None = None,
        claim_epoch: int | None = None,
        denial_reason: DenialReason = "capacity",
    ) -> Literal["scheduled", "failed", "noop"]:
        return await _mark_snoozed(
            self,
            job_id,
            worker_id,
            delay,
            metadata_update=metadata_update,
            progress_seq=progress_seq,
            progress_state=progress_state,
            outcome=outcome,
            attempt=attempt,
            claim_epoch=claim_epoch,
            denial_reason=denial_reason,
        )

    async def mark_retry_after(
        self,
        job_id: JobId,
        worker_id: UUID,
        delay: timedelta,
        *,
        consume_budget: bool = True,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> Literal["scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"]:
        return await _mark_retry_after(
            self,
            job_id,
            worker_id,
            delay,
            consume_budget=consume_budget,
            progress_seq=progress_seq,
            progress_state=progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    async def mark_interrupted(
        self,
        job_id: JobId,
        worker_id: UUID,
        *,
        attempt: int,
        hold: timedelta,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        claim_epoch: int | None = None,
    ) -> Literal["pending", "scheduled", "failed:DeadlineExceeded", "noop"]:
        return await _mark_interrupted(
            self,
            job_id,
            worker_id,
            attempt=attempt,
            hold=hold,
            progress_seq=progress_seq,
            progress_state=progress_state,
            claim_epoch=claim_epoch,
        )

    # ── Attempt history ────────────────────────────────────────────────

    async def write_attempt(self, attempt: AttemptRow) -> None:
        await _write_attempt(self, attempt)

    async def get_attempts(self, job_id: JobId) -> list[AttemptRow]:
        return await _get_attempts(self, job_id)

    # ── Cancel signals ─────────────────────────────────────────────────

    async def write_cancel_request(
        self,
        job_id: JobId,
        reason: str | None,
    ) -> bool:
        row = self._jobs.get(job_id)
        if row is None:
            return False

        if row.status == "running" and row.cancel_phase == 0:
            now = self._clock.now()
            self._jobs[job_id] = replace(
                row,
                cancel_requested_at=now,
                cancel_phase=1,
            )
            self._append_cancel_request_event(job_id, now, reason)
            for event in self._cancel_wake_subscribers:
                event.set()
            logger.debug(
                "cancel_requested",
                kind="state_change",
                from_state="running",
                to_state="running",
                job_id=job_id,
                cancel_phase=1,
            )
            return True

        if row.status in ("pending", "scheduled"):
            now = self._clock.now()
            prev_status = row.status
            self._jobs[job_id] = replace(
                row,
                status="cancelled",
                finished_at=now,
                # Twin of cancel_pending_scheduled: the before-start origin
                # marker goes on the row only, the state_change event
                # detail keeps its {from_state, to_state} shape on both
                # backends (the differential suite pins it exactly).
                error_class=CANCEL_ORIGIN_PENDING,
            )
            self._append_state_change_event(
                job_id=job_id,
                from_state=prev_status,
                to_state="cancelled",
                now=now,
            )
            self._append_cancel_request_event(job_id, now, reason)
            logger.debug(
                "state-change",
                kind="state_change",
                from_state=prev_status,
                to_state="cancelled",
                job_id=job_id,
            )
            return True

        return False

    async def poll_cancel_flags(
        self,
        worker_id: UUID,
    ) -> list[CancelFlag]:
        return [
            CancelFlag(job_id=row.id, cancel_phase=row.cancel_phase)
            for row in self._jobs.values()
            if row.cancel_requested_at is not None
            and row.status == "running"
            and row.locked_by_worker == worker_id
        ]

    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None,
        *,
        max_affected: int | None = None,
    ) -> BulkCancelResult:
        return await _cancel_where(self, filter, reason, max_affected=max_affected)

    async def list_cancel_candidates(
        self,
        filter: JobFilter,
        *,
        limit: int,
    ) -> tuple[UUID, ...]:
        return await _list_cancel_candidates(self, filter, limit=limit)

    # ── Admin operations ──────────────────────────────────────────────

    async def retry_job(self, job_id: JobId) -> bool:
        return await _retry_job(self, job_id)

    async def snooze_job(
        self,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        return await _snooze_job(
            self,
            job_id,
            delay_seconds=delay_seconds,
            operator_subject=operator_subject,
            operator_reason=operator_reason,
        )

    async def snooze_job_with_conn(
        self,
        conn: object,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        return await _snooze_job_with_conn(
            self,
            conn,
            job_id,
            delay_seconds=delay_seconds,
            operator_subject=operator_subject,
            operator_reason=operator_reason,
        )

    # ── Scheduling / sweeps ────────────────────────────────────────────
    # No caller-supplied now: the injected Clock is the single arbiter
    # (the mirror of PG's server-side clock_timestamp() predicates).
    # Like the Postgres sweeps, one call processes at most batch_size
    # eligible rows; repeated calls drain.  The Backend protocol
    # signature stays unchanged, the extra defaulted keyword-only
    # parameter is structurally compatible with the protocol method.

    async def scheduled_to_pending(
        self,
        *,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    ) -> int:
        return await _scheduled_to_pending(self, batch_size=batch_size)

    async def deadline_sweep(
        self,
        *,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    ) -> int:
        return await _deadline_sweep(self, batch_size=batch_size)

    async def reclaim_expired_locks(
        self,
        cancel_grace: timedelta,
        cleanup_grace: timedelta,
        *,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    ) -> int:
        return await _reclaim_expired_locks(
            self, cancel_grace, cleanup_grace, batch_size=batch_size
        )

    # ── Archive and expiry simulation ─────────────────────────────────

    def archive_terminal_jobs(
        self,
        retention: timedelta,
        archive_retention: timedelta,
        *,
        statuses: frozenset[str] | None = None,
    ) -> PruneResult:
        return _archive_terminal_jobs(self, retention, archive_retention, statuses=statuses)

    def expire_archived_jobs(self) -> ArchiveExpiryResult:
        return _expire_archived_jobs(self)

    async def get_archived(self, job_id: JobId) -> _ArchivedJobRow | None:
        return await _get_archived(self, job_id)

    # ── Read ───────────────────────────────────────────────────────────

    async def get(self, job_id: JobId) -> JobRow | None:
        return await _get(self, job_id)

    async def list_jobs(self, filters: JobFilter) -> list[JobRow]:
        return await _list_jobs(self, filters)

    # ── Dead-letter queue ───────────────────────────────────────────────

    async def list_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        return await _list_dead_letters(self, filters, limit=limit, cursor=cursor)

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        return await _get_dead_letter(self, dead_letter_id)

    async def dead_letter_summary(
        self,
        *,
        sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; no network round trip exists to bound here.
    ) -> DeadLetterSummary:
        return await _dead_letter_summary(self, sample_cap=sample_cap, timeout=timeout)

    async def redrive_dead_letter(
        self,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
    ) -> RedriveOutcome:
        return await _redrive_dead_letter(
            self,
            dead_letter_id,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
        )

    async def redrive_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = 100,
        batch_size: int = 100,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
        dry_run: bool = False,
    ) -> RedriveBatchResult:
        return await _redrive_dead_letters(
            self,
            filters,
            limit=limit,
            batch_size=batch_size,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
            dry_run=dry_run,
        )

    async def discard_dead_letters(
        self,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None = None,
        limit: int = 100,
        batch_size: int = 100,
        dry_run: bool = False,
    ) -> DiscardBatchResult:
        return await _discard_dead_letters(
            self,
            target,
            reason=reason,
            actor_by=actor_by,
            limit=limit,
            batch_size=batch_size,
            dry_run=dry_run,
        )

    async def prune_closed_dead_letters(
        self,
        retention: timedelta,
        *,
        batch_size: int = 1000,
    ) -> int:
        return await _prune_closed_dead_letters(self, retention, batch_size=batch_size)

    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
        return await _count_pending_jobs(self, actors)

    def _effective_routing_queue(self, row: JobRow) -> str:
        """The row's effective routing queue from this backend's stores.

        The Python twin of the shared SQL expression: the durable override
        first, then the assignment-routed actor's stored queue, then the
        placement label. One spelling for every in-memory read that needs a
        routing answer, so the twin cannot hand-roll a second formula.
        """
        config = self._actor_configs_meta.get(row.actor)
        return effective_routing_queue(
            row.queue,
            row.queue_override,
            assignment_routed=row.assignment_routed,
            actor_queue=config.queue if config is not None else None,
        )

    async def count_active_jobs(self, queues: list[str]) -> int:
        """Non-terminal rows whose effective routing queue is one of
        *queues* (the drain monitor's occupancy read, the twin of
        ``sql.count_active_jobs``)."""
        if not queues:
            return 0
        queue_set = set(queues)
        return sum(
            1
            for r in self._jobs.values()
            if self._effective_routing_queue(r) in queue_set and r.status in ACTIVE_STATUSES
        )

    async def count_pending_jobs_by_queue(self, queues: list[str]) -> dict[str, int]:
        """Grouped pending+scheduled counts per effective routing queue, the
        admission count the max_pending cap governs (the backpressure read's
        DEPTH half).

        The in-memory twin of ``sql.count_pending_jobs_by_queue``: same
        statuses (pending + scheduled, exactly what
        ``enqueue_max_pending_count`` counts), grouped per queue that will
        dispatch each row, absent queues read 0 client-side.
        """
        if not queues:
            return {}
        queue_set = set(queues)
        counts: dict[str, int] = {}
        for r in self._jobs.values():
            if r.status in ("pending", "scheduled"):
                effective = self._effective_routing_queue(r)
                if effective in queue_set:
                    counts[effective] = counts.get(effective, 0) + 1
        return counts

    async def count_pending_children_by_queue(self, parent_id: JobId) -> dict[str, int]:
        """The parent's pending children, exact and grouped by each child's
        effective routing queue (the backpressure read's FAN-out half), the
        in-memory twin of ``sql.count_pending_children_by_queue``.

        ``parent_id`` is a plain column, no FK: a purged or never-existed
        parent is the same defined-empty result.
        """
        counts: dict[str, int] = {}
        for r in self._jobs.values():
            if r.parent_id == parent_id and r.status in ("pending", "scheduled"):
                effective = self._effective_routing_queue(r)
                counts[effective] = counts.get(effective, 0) + 1
        return counts

    async def get_actor_max_pending(self) -> dict[str, int | None]:
        return await _get_actor_max_pending(self)

    async def get_actor_queues(self) -> dict[str, str]:
        return await _get_actor_queues(self)

    async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
        return await _get_actor_snapshots(self)

    async def has_active_descendants(
        self,
        root_job_id: JobId,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; no network round trip exists to bound here.
    ) -> bool:
        return await _has_active_descendants(self, root_job_id, timeout=timeout)

    async def queue_summary(
        self,
        *,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; no network round trip exists to bound here.
    ) -> QueueSummary:
        return await _queue_summary(self, limit=limit, timeout=timeout)

    async def list_workers(
        self,
        *,
        liveness_seconds: int = 30,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; no network round trip exists to bound here.
    ) -> WorkerFleetSummary:
        """Fail clear: this backend keeps no worker registry to read.

        Bounds are validated first so a bad request is refused identically to
        the Postgres read, then the deliberate gap raises. Returning an empty
        fleet instead would describe a healthy fleet as "no workers
        registered", the failure-that-looks-like-success this seam refuses.
        """
        validate_list_workers_bounds(
            liveness_seconds=liveness_seconds, limit=limit, timeout=timeout
        )
        raise NotImplementedError("list_workers requires a Postgres-backed worker registry")

    # ── NOTIFY hook ────────────────────────────────────────────────────

    def subscribe_wake(
        self, queues: Iterable[str] | None = None
    ) -> AsyncContextManager[asyncio.Event]:
        """Queue-scoped wake subscription, the PG backend's contract mirrored.

        ``queues=None`` wakes on every enqueue or scheduled promotion; a
        queue set wakes only when the row's routing queue is served by this
        subscriber. Parity with the PG backend's payload filtering keeps the
        differential tests honest about the wake contract.
        """
        event = QueueWakeSignal()
        # A bare str satisfies Iterable[str] and would char-split into a
        # nonsense set ('reports' -> {'r','e',...}), silently falling the
        # subscriber back to poll cadence: single strings are the whole set.
        queue_set = (
            frozenset({queues})
            if isinstance(queues, str)
            else (frozenset(queues) if queues else None)
        )
        return _SubscriberContext(
            event,
            self._wake_subscribers,
            queue_registry=self._wake_queues,
            queues=queue_set,
        )

    def subscribe_cancel_wake(self) -> AsyncContextManager[asyncio.Event]:
        event = asyncio.Event()
        return _SubscriberContext(event, self._cancel_wake_subscribers)

    def subscribe_leader_wake(self) -> AsyncContextManager[asyncio.Event]:
        """Parity with the PG backend: subscribe to the leader's resign
        broadcast. Nothing in-memory emits it (no LISTEN wire), so a
        subscriber keeps the heartbeat-tick cadence, exactly the poll
        fallback the hint semantics promise."""
        event = asyncio.Event()
        return _SubscriberContext(event, self._leader_wake_subscribers)

    def subscribe_wf_emit_capacity(self) -> AsyncContextManager[asyncio.Event]:
        """Parity with the PG backend: subscribe to the emit-capacity
        notification seam. Nothing in-memory emits it (no LISTEN wire is
        invented — the sibling discipline), so the maintenance leader's
        drain loop keeps its sweep-interval cadence; delivery is a hint
        only, and the durable pending intents plus the bounded maintenance
        selection remain the correctness authority."""
        event = asyncio.Event()
        return _SubscriberContext(event, self._wf_emit_capacity_subscribers)

    def subscribe_queue_control_wake(self) -> AsyncContextManager[asyncio.Event]:
        """Parity with the PG backend: subscribe to queue-configuration
        changes. Nothing in-memory emits this notification (no LISTEN wire),
        so the queue-cap refresh loop keeps its fallback poll cadence - the
        documented degradation for a missed hint."""
        event = asyncio.Event()
        return _SubscriberContext(event, self._queue_control_subscribers)

    # ── Cancel polling ─────────────────────────────────────────────────

    async def tick_cancel_polling(self) -> None:
        await _tick_cancel_polling(self)

    # ── Run until drained ──────────────────────────────────────────────

    async def run_until_drained(self, *, cancel_polling: bool = False) -> None:
        await _run_until_drained(self, cancel_polling=cancel_polling)

    # ── Schedule crud ──────────────────────────────────────────────────

    @staticmethod
    def _build_schedule_record(
        args: ScheduleCreateArgs,
        *,
        metadata: dict[str, object] | None = None,
    ) -> ScheduleRecord:
        # PG serialises metadata into jsonb at INSERT time and reads it
        # back through loads; store the round-trip of the same
        # serialization so a caller-held dict can never reach storage by
        # reference and values whose orjson encoding differs from the
        # Python object read back identically to PG.
        stored_meta: dict[str, object] = (
            loads(dumps_jsonb_str(args.metadata)) if metadata is None else metadata
        )
        return ScheduleRecord(
            id=new_uuid(),
            actor=args.actor,
            name=args.name,
            cron_expr=args.cron_expr,
            timezone=args.timezone,
            dst_strategy=args.dst_strategy,
            overlap=args.overlap,
            payload_factory=args.payload_factory,
            identity_key=args.identity_key,
            enabled=args.enabled,
            disabled_by=initial_schedule_disabled_by(args),
            last_fired_at=None,
            last_fire_error=None,
            consecutive_failures=0,
            next_fire_at=args.next_fire_at,
            metadata=stored_meta,
        )

    def _put_schedule(self, record: ScheduleRecord) -> None:
        """Store *record* under its id and its ``(actor, name)`` key.

        The one write seam for the schedule store: every create, converge,
        and in-place update goes through here so ``_schedules`` and
        ``_schedules_by_key`` cannot drift apart.
        """
        self._schedules[record.id] = record
        self._schedules_by_key[(record.actor, record.name)] = record.id

    def _pop_schedule(self, schedule_id: UUID) -> ScheduleRecord | None:
        """Remove and return the schedule stored under *schedule_id*.

        The one delete seam; ``None`` when no such row exists, so callers can
        report an idempotent no-op instead of raising.
        """
        record = self._schedules.pop(schedule_id, None)
        if record is not None:
            self._schedules_by_key.pop((record.actor, record.name), None)
        return record

    async def create_schedule(self, args: ScheduleCreateArgs) -> ScheduleRecord:
        if (args.actor, args.name) in self._schedules_by_key:
            raise ValueError(f"schedule for actor {args.actor!r} name {args.name!r} already exists")
        record = self._build_schedule_record(args)
        self._put_schedule(record)
        return _schedule_read_copy(record)

    async def converge_schedule(self, args: ScheduleCreateArgs) -> ScheduleConvergenceResult:
        incoming_meta: dict[str, object] = loads(dumps_jsonb_str(args.metadata))
        existing_id = self._schedules_by_key.get((args.actor, args.name))
        existing = self._schedules.get(existing_id) if existing_id is not None else None

        if existing is None:
            record = self._build_schedule_record(args, metadata=incoming_meta)
            self._put_schedule(record)
            return ScheduleConvergenceResult(schedule=_schedule_read_copy(record), created=True)

        merged_meta: dict[str, object] = loads(dumps_jsonb_str(existing.metadata))
        if "static_payload" in incoming_meta:
            merged_meta["static_payload"] = incoming_meta["static_payload"]
        else:
            merged_meta.pop("static_payload", None)

        timing_changed = (
            existing.cron_expr != args.cron_expr
            or existing.timezone != args.timezone
            or existing.dst_strategy != args.dst_strategy
        )
        next_fire_at = args.next_fire_at if timing_changed else existing.next_fire_at
        updated = existing.model_copy(
            update={
                "cron_expr": args.cron_expr,
                "timezone": args.timezone,
                "dst_strategy": args.dst_strategy,
                "overlap": args.overlap,
                "payload_factory": args.payload_factory,
                "identity_key": args.identity_key,
                "metadata": merged_meta,
                "next_fire_at": next_fire_at,
            }
        )
        self._put_schedule(updated)
        return ScheduleConvergenceResult(schedule=_schedule_read_copy(updated), created=False)

    async def list_schedules(
        self,
        *,
        actor: str | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> list[ScheduleRecord]:
        validated = validate_schedule_list_args(
            actor=actor,
            enabled=enabled,
            disabled_by=disabled_by,
            limit=limit,
            cursor=cursor,
        )

        def _matches(rec: ScheduleRecord) -> bool:
            if validated.actor is not None and rec.actor != validated.actor:
                return False
            if validated.enabled is not None and rec.enabled != validated.enabled:
                return False
            if validated.disabled_by is not None and rec.disabled_by != validated.disabled_by:
                return False
            return not (validated.cursor is not None and rec.id <= validated.cursor)

        candidates = (rec for rec in self._schedules.values() if _matches(rec))
        if validated.limit is not None:
            selected = heapq.nsmallest(validated.limit, candidates, key=lambda r: r.id)
        else:
            selected = sorted(candidates, key=lambda r: r.id)
        return [_schedule_read_copy(rec) for rec in selected]

    async def get_schedule_by_name(self, actor: str, name: str = "") -> ScheduleRecord | None:
        actor, name = validate_schedule_key(actor, name)
        schedule_id = self._schedules_by_key.get((actor, name))
        record = self._schedules.get(schedule_id) if schedule_id is not None else None
        return None if record is None else _schedule_read_copy(record)

    async def update_schedule(
        self,
        schedule_id: UUID,
        args: ScheduleUpdateArgs,
    ) -> ScheduleRecord:
        rec = self._schedules.get(schedule_id)
        if rec is None:
            raise KeyError(f"schedule {schedule_id} not found")

        updates: dict[str, object] = {}
        if args.cron_expr is not None:
            updates["cron_expr"] = args.cron_expr
        if args.timezone is not None:
            updates["timezone"] = args.timezone
        if args.dst_strategy is not None:
            updates["dst_strategy"] = args.dst_strategy
        if args.overlap is not None:
            updates["overlap"] = args.overlap
        if args.next_fire_at is not None:
            updates["next_fire_at"] = args.next_fire_at
        elif (
            args.cron_expr is not None or args.timezone is not None or args.dst_strategy is not None
        ):
            eff_cron = args.cron_expr if args.cron_expr is not None else rec.cron_expr
            eff_tz = args.timezone if args.timezone is not None else rec.timezone
            eff_dst = args.dst_strategy if args.dst_strategy is not None else rec.dst_strategy
            if (eff_cron, eff_tz, eff_dst) != (rec.cron_expr, rec.timezone, rec.dst_strategy):
                updates["next_fire_at"] = compute_next_fire_after(
                    eff_cron,
                    eff_tz,
                    self._clock.now(),
                    dst_strategy=eff_dst,
                )[0]
        if args.enabled is not None:
            updates["enabled"] = args.enabled
            if args.enabled:
                updates["consecutive_failures"] = 0
                updates["last_fire_error"] = None
                updates["disabled_by"] = None
            else:
                # Mirror of backend/_schedules.update_schedule: a disable
                # through the backend API is operator-driven, the cron
                # loop's auto-disable stamps 'auto' in its own statement.
                updates["disabled_by"] = "operator"
        if args.payload_factory is not None:
            updates["payload_factory"] = args.payload_factory
        elif args.clear_payload_factory:
            updates["payload_factory"] = None
        if args.metadata is not None:
            # Same storage contract as create_schedule: the round-trip of
            # the same serialization PG binds, no caller reference in
            # storage, PG's jsonb read-back values.
            updates["metadata"] = loads(dumps_jsonb_str(args.metadata))
        if args.consecutive_failures is not None:
            # Explicit failure fields override the enabled=True default reset
            # above, matching backend/_schedules._build_update_clause.
            updates["consecutive_failures"] = args.consecutive_failures
        if args.last_fire_error is not None:
            updates["last_fire_error"] = args.last_fire_error

        updated = rec.model_copy(update=updates)
        self._put_schedule(updated)
        return _schedule_read_copy(updated)

    async def delete_schedule(self, schedule_id: UUID) -> None:
        self._pop_schedule(schedule_id)

    async def delete_schedule_by_name(self, actor: str, name: str = "") -> bool:
        actor, name = validate_schedule_key(actor, name)
        schedule_id = self._schedules_by_key.get((actor, name))
        if schedule_id is None:
            return False
        return self._pop_schedule(schedule_id) is not None

    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Disable enabled schedules for *actors* with ``disabled_by='auto'``.

        Clears ``consecutive_failures=0`` and ``last_fire_error=None`` on every
        flipped row so bulk lane teardowns stay cleanly distinguishable from
        failure-count auto-disables. Preserves rows already disabled (including
        ``disabled_by='operator'``).
        The ``'auto'`` marker is intentional for feature-flagged or disabled
        integration lanes: when the lane is later re-enabled and deployed with
        a code-owned declaration (``owner="code", enabled=True``), worker
        startup (``_register_cron_schedules``) and leader takeover
        (``revert_stale_auto_disables``) automatically recover it;
        dynamic/undeclared schedules recover via
        :meth:`recover_auto_disabled_schedules`.

        Important: because worker boot and leader takeover recover
        ``disabled_by='auto'`` rows matching a live
        ``owner="code", enabled=True`` declaration, this method is NOT a
        durable incident pause for a still-declared live lane. For a durable
        operator pause that survives worker restarts and leader takeovers, call
        :meth:`update_schedule` with ``enabled=False`` (which stamps
        ``disabled_by='operator'``).
        """
        validate_positive("batch_size", batch_size)
        actor_list = normalize_schedule_text_collection(actors, what="actors")
        if not actor_list:
            return 0
        actor_set = set(actor_list)
        disabled = 0
        for rec in list(self._schedules.values()):
            if rec.actor in actor_set and rec.enabled:
                self._put_schedule(
                    rec.model_copy(
                        update={
                            "enabled": False,
                            "disabled_by": "auto",
                            "consecutive_failures": 0,
                            "last_fire_error": None,
                        }
                    )
                )
                disabled += 1
        return disabled

    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Re-enable schedules for *actors* (optionally scoped by *names*) with ``disabled_by='auto'``.

        Symmetric recovery counterpart to :meth:`disable_schedules_for_actors`
        for dynamic/undeclared schedules (and cron failure-count auto-disables);
        code-declared lanes with ``owner="code", enabled=True`` also recover
        automatically at worker startup (``_register_cron_schedules``) and
        leader takeover (``revert_stale_auto_disables``). Preserves
        ``disabled_by='operator'`` and ``disabled_by IS NULL`` rows.
        """
        validate_positive("batch_size", batch_size)
        actor_list = normalize_schedule_text_collection(actors, what="actors")
        name_list = (
            normalize_schedule_text_collection(names, what="names") if names is not None else None
        )
        if not actor_list or (name_list is not None and not name_list):
            return 0
        actor_set = set(actor_list)
        name_set = set(name_list) if name_list is not None else None
        recovered = 0
        for rec in list(self._schedules.values()):
            if (
                rec.actor in actor_set
                and (name_set is None or rec.name in name_set)
                and not rec.enabled
                and rec.disabled_by == "auto"
            ):
                self._put_schedule(
                    rec.model_copy(
                        update={
                            "enabled": True,
                            "disabled_by": None,
                            "consecutive_failures": 0,
                            "last_fire_error": None,
                        }
                    )
                )
                recovered += 1
        return recovered

    async def prune_orphan_schedules(
        self,
        declared: Collection[tuple[str, str]],
        *,
        owned_actors: Collection[str] = (),
        removed_actors: Collection[str] = (),
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Delete stored schedules outside the *declared* keep-set for scoped actors.

        The mirror of :meth:`PostgresBackend.prune_orphan_schedules`: rows of
        *owned_actors* outside *declared* and every row of *removed_actors*
        are deleted, declared rows and rows of unscoped actors are kept, and
        the exact deleted count is returned. ``batch_size`` is validated but
        does not bound anything here: the whole store is one in-process dict.
        """
        scope = normalize_orphan_schedule_prune_scope(
            declared,
            owned_actors=owned_actors,
            removed_actors=removed_actors,
            batch_size=batch_size,
        )
        candidates = set(scope.candidate_actors)
        if not candidates:
            return 0
        keep = set(scope.declared)
        doomed = [
            sid
            for sid, rec in self._schedules.items()
            if rec.actor in candidates and (rec.actor, rec.name) not in keep
        ]
        for sid in doomed:
            self._pop_schedule(sid)
        return len(doomed)

    # ── Batch operations ──────────────────────────────────────────────

    async def enqueue_batch_atomic(
        self,
        items: Iterable[EnqueueArgs],
        *,
        batch_id: UUID,
        batch_row: BatchRow | None,
        finalizer_args: EnqueueArgs | None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        connection: object = None,
    ) -> list[JobRow]:
        return await _enqueue_batch_atomic(
            self,
            items,
            batch_id=batch_id,
            batch_row=batch_row,
            finalizer_args=finalizer_args,
            chunk_size=chunk_size,
            connection=connection,
        )

    async def create_batch(
        self,
        batch_id: UUID,
        queue: str,
        expected_size: int,
        failure_threshold: int | None,
        finalizer_job_id: UUID | None,
        originating_actor: str | None,
        *,
        connection: object = None,
    ) -> None:
        _create_batch(
            self,
            batch_id,
            queue,
            expected_size,
            failure_threshold,
            finalizer_job_id,
            originating_actor,
            connection,
        )

    async def increment_batch_failures(
        self,
        batch_id: UUID,
        *,
        connection: object = None,
    ) -> tuple[int, int | None, int]:
        return _increment_batch_failures(self, batch_id, connection)

    async def reset_batch_failures(
        self,
        batch_id: UUID,
        *,
        connection: object = None,
    ) -> int:
        return _reset_batch_failures(self, batch_id, connection)

    async def abort_batch(
        self,
        batch_id: UUID,
        *,
        connection: object = None,
    ) -> int:
        return _abort_batch(self, batch_id, connection)

    async def complete_batch(
        self,
        batch_id: UUID,
        *,
        connection: object = None,
    ) -> bool:
        # The in-memory backend is single-threaded and its completion
        # decision reads the live member set at the write, so it never
        # gates out mid-drain and never owes a reissue.
        _complete_batch(self, batch_id, connection)
        return False

    async def get_batch(
        self,
        batch_id: UUID,
    ) -> BatchRow | None:
        return _get_batch(self, batch_id)

    async def lookup_batch(
        self,
        batch_id: UUID,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; no network round trip exists to bound here.
    ) -> BatchLookup:
        return _lookup_batch(self, batch_id, timeout=timeout)

    async def list_batches(
        self,
        filter: BatchFilter,
    ) -> list[tuple[BatchRow, BatchCounts]]:
        return _list_batches(self, filter)

    async def count_batch_non_terminal(
        self,
        batch_id: UUID,
        *,
        connection: object = None,
    ) -> int:
        return _count_batch_non_terminal(self, batch_id)

    async def prune_old_batches(
        self,
        cutoff: datetime,
        *,
        drain_gate: Callable[[], bool] | None = None,
        acquire_timeout: float | None = None,
        statement_timeout_ms: int | None = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
        batch_size: int = DEFAULT_CHUNK_SIZE,
    ) -> int:
        validate_positive("batch_size", batch_size)
        if statement_timeout_ms is not None:
            validate_positive("statement_timeout_ms", statement_timeout_ms)
        # The timeout and batch-size arguments bound PostgreSQL work this
        # backend performs in one step already, so they are validated for
        # protocol parity and otherwise unused; the drain gate is honoured
        # because it models a caller's decision, not a database bound.
        return _prune_old_batches(self, cutoff, drain_gate)
