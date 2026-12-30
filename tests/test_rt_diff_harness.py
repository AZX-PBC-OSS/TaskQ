# ruff: noqa: S608  # Why: schema is a fixed test identifier, not user input; every value is $-bound.
"""Differential harness: run one scenario against both backends, compare observables.

The suite's per-mirror tests pin each backend against its own expectations, so
a mirror can drift from Postgres while every test stays green (the null-lock
no-exit cell proved the failure mode live).  This module is the systematic
differential the suite lacked: a :class:`DiffSide` adapter funnels the same
scenario function through ``InMemoryBackend`` (FakeClock domain) and
``PostgresBackend`` (server-clock domain), and :meth:`DiffSide.snapshot`
projects each side onto a normalized observable dict - statuses, attempt-row
tuples, event kinds/details, returned rows' comparable fields - which
:func:`assert_mirror` then asserts equal, with the contract and both sides'
observables in the failure text.  Postgres is the contract source: a mirror
that misleads certifies code that would corrupt on PG.

Clock-domain normalization
=========================

The two sides' clocks are independent (FakeClock is frozen until advanced;
PG advances in wall time).  Scenarios therefore express time as OFFSETS from
a per-side anchor captured at calibration (``side.ts(offset_seconds)``) -
for the PG side re-captured at its own scenario's start, so its offsets,
like the memory side's, measure from where its scenario begins - and
the snapshot normalizes every timestamp to a domain-relative bucket. At
snapshot the memory clock is first advanced by exactly the wall time the PG
side consumed running the scenario, so both sides' action-written
timestamps sit at the same logical elapsed and bucket identically however
loaded the runner is:

* ``None`` - the column is NULL;
* ``"past"`` - materially before the side's own scenario span (beyond the
  0.5 s slack below the span's start);
* ``"now"`` - within the side's own scenario wall span, or within 0.5 s of
  the snapshot's now;
* a rounded integer - seconds after the snapshot's now (retry backoffs,
  lock leases, result expiries; PG's sub-second statement latency is
  absorbed by the rounding).

Where a scenario needs PG's clock to "advance" (a lock expiring, a
unique_for window elapsing, a scheduled job becoming due), the PG side
manipulates the ROW timestamps via ``side.mutate`` (``clock_timestamp()``
arithmetic in SQL) while the memory side rewrites the stored row - the
sanctioned equivalent of driving FakeClock, per the fix plan's
"drive both to the same logical time" rule.

Identity normalization
======================

UUIDs differ per side by construction; the adapter maps them to the
scenario's own tokens (``"j1"``, ``"w1"``, ``"b1"``), so observables compare
token-for-token.  ``side.token_of(job_id)`` reports ``"<new>"`` for a row the
scenario never registered - the dedup-arm differential's signal for "a fresh
row came back".

PG-only surface deliberately normalized away (disposition note, not a
divergence): ``job_attempts.worker_id`` resolves through a ``workers`` FK
probe on PG (NULL when no workers row exists) while the mirror records the
passed id verbatim.  The adapter inserts a ``workers`` row for every worker
token it registers, so both sides record the id - the FK-NULL case is an
observable the mirror cannot represent and no production path hits through
this harness.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import fields, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NamedTuple, cast
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_base62, new_job_id, new_uuid
from taskq.actor_config import ActorConfig
from taskq.backend._protocol import (
    AttemptOutcome,
    BatchRow,
    CancelPhase,
    DenialReason,
    EnqueueArgs,
    ErrorInfo,
    JobId,
    JobRow,
    RetryKind,
    SnoozeOutcome,
)
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.batch import apply_batch_terminal_outcome
from taskq.constants import MIN_DEFERRAL_INTERVAL
from taskq.migrate import apply_pending
from taskq.retry import (  # pyright: ignore[reportPrivateUsage]  # Why: the reclaim fallback must compute the identical delay the sweep stamps - the one shared twin the SQL fragment and the mirror both call (test_reclaim_backoff_policy_parity pins them bit-identical), never a re-derived curve.
    RetryPolicy,
    _compute_reclaim_backoff,
)
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_job_row
from taskq.testing.pg import seed_actors

pytestmark = pytest.mark.integration

__all__ = [
    "DiffSide",
    "Scenario",
    "assert_mirror",
    "run_differential",
]

_GRACE = timedelta(seconds=30)
_MEM_START = datetime(2025, 1, 1, tzinfo=UTC)
_DEFAULT_ACTOR = "test_actor"


class _StubBackendDeps:
    """Minimal duck-typed BackendDeps: settings + the three pools, nothing else."""

    def __init__(self, settings: WorkerSettings) -> None:
        self.settings = settings
        self.worker_pool: object | None = None
        self.heartbeat_pool: object | None = None
        self.dispatcher_pool: object | None = None


Scenario = Callable[["DiffSide"], Awaitable[None]]


def _bucket(
    ts: datetime | None,
    now: datetime,
    span_start: datetime | None = None,
) -> Any:
    """Normalize one timestamp onto the domain-relative bucket scale.

    The fence is the side's own scenario wall span (``span_start`` .. ``now``,
    the scenario-end clock reading) plus 0.5 s of slack below the span's
    start; the future fence stays 0.5 s. The reference is each side's own
    scenario-end clock reading, so the two sides' write instants bucket
    against comparable references (the mirror's clock is frozen during its
    scenario; bucketing it against the advanced clock read its writes as
    "past" purely because the PG side's wall time moved on).

    Why the span, and why this width: the mirror's backend-stamped writes all
    sit exactly at its scenario-end reference (the frozen clock), while PG's
    are stamped at wall time THROUGHOUT the scenario - so a single-instant
    fence read the same logical write as "now" on the mirror and "past" on PG
    whenever the runner stretched PG's inter-action wall time past 0.5 s (the
    CI flake on test_diff_sweep1_cancel_carveout_margin, whose cancel request
    is stamped two sweeps before the reference: only the bucket strings
    differed). A write the scenario itself stamped is "at now" on both
    engines - runner latency between actions is not a backend behavioral
    difference - so the "now" window covers the side's own scenario span.
    The 0.5 s slack below the span's start keeps every anchored past offset
    reading "past" (the smallest in the corpus is 1 s before the anchor:
    planted created_at / cancel_requested_at), and the future fence stays
    0.5 s so the smallest asserted backoff (5 s in the sweep corpus) keeps
    its exact rounded bucket - the fence must not widen past the smallest
    asserted backoff. A scenario whose assertion rides the fence still keeps
    its boundary-sensitive offset-bearing write last in the scenario, where
    the reference is captured.
    """
    if ts is None:
        return None
    delta = (ts - now).total_seconds()
    if delta >= 0.5:
        return round(delta)
    if span_start is not None and ts >= span_start - timedelta(seconds=0.5):
        return "now"
    if delta <= -0.5:
        return "past"
    return "now"


def _bucket_ms(
    duration_ms: int | None,
    *,
    started_at: datetime | None = None,
    span_start: datetime | None = None,
    span_ms: int = 0,
) -> Any:
    """Quantize an attempt duration to whole seconds, absorbing scenario wall latency.

    Like :func:`_bucket`, wall-clock elapsed time inside the scenario's own
    execution span is runner latency, not a backend behavioral difference: on
    the frozen memory mirror an un-advanced claim-then-reclaim measures 0 ms,
    while on PG under coverage tracing or co-tenant runner load the same
    scenario can take 1.5-2+ seconds between actions. When the attempt started
    inside the scenario span and its recorded duration fits within that span
    (plus the same 500 ms slack :func:`_bucket` carries), normalize it to 0;
    planted historical durations and genuine duration-calculation divergences
    outside the scenario span keep their exact rounded seconds.
    """
    if duration_ms is None:
        return None
    if (
        span_start is not None
        and (started_at is None or started_at >= span_start - timedelta(seconds=0.5))
        and 0 <= duration_ms <= span_ms + 500
    ):
        return 0
    return round(duration_ms / 1000)


class _ScheduledAnchor(NamedTuple):
    """The write that last restamped ``scheduled_at``, as the harness can know it.

    ``start``/``end`` bracket the write. An exact same-statement stamp (the
    enqueue's ``created_at``, a mutate's stamp, a terminal write's fused
    event, the reclaim's attempt-derived writer stamp) is the degenerate
    ``(p, p)``. A write with no readable stamp at all carries its call's
    bracket: the write instant sits inside it by construction (pool checkout
    before the statement, commit and wake notify after it).

    ``expected_delay_s`` is the delay the write was asked to stamp, when the
    harness knows it exactly: the deferral calls' floored delay, or the
    reclaim's row-policy backoff through the shared twin both engines stamp
    from. Both engines stamp ``write_clock + delay`` verbatim (the floor and
    the ceiling applied identically), so a correct stamp lands in
    ``[start + delay, end + delay]`` and the projection checks the stamped
    value against that bracket plus the half-second rounding slack on each
    side: ``[start + delay - 0.5s, end + delay + 0.5s]``. The tolerance is
    therefore the bracket width plus 0.5s: a wrong delay within that distance
    of the bracket can still project to the expected rounded delay, while a
    delay that disagrees by more than the bracket width plus 0.5s lands
    outside the window and falls through to the measured bracket bucket. The
    window's delay comes from the call's own parameters and the row's policy
    columns, never from ``scheduled_at`` itself.
    """

    start: datetime
    end: datetime
    expected_delay_s: float | None = None


def _anchored_bucket(ts: datetime | None, anchor: _ScheduledAnchor) -> Any:
    """One anchored ``scheduled_at`` onto the bucket scale, inside its own write.

    Without an expected delay the bracket is all the harness knows and
    ``_bucket``'s span fence alone governs - retry_job's delay-0 stamp reads
    "now" wherever inside its call it landed. With the write's own expected
    delay the stamp is checked against the window
    ``[start + delay - 0.5s, end + delay + 0.5s]``, the half-second slack
    ``_bucket``'s rounding grants around the write bracket. A stamp inside
    the window reads ``round(delay)`` however one-sided the runner latency
    around it was, and a stamp outside the window falls through to the
    measured bracket bucket. Because the window spans the call bracket, its
    tolerance is the bracket width plus 0.5s: for a non-degenerate bracket a
    wrong delay within that tolerance can still project to ``round(delay)``,
    and rejection is only guaranteed once the stamp falls outside the window.

    For a point anchor ``(p, p)`` the window accepts the stamps whose
    measured delay lies within half a second of the requested delay - the
    same tolerance ``round()`` grants - and returns ``round(delay)``; every
    other stamp falls to ``_bucket``, which returns what the previous point
    form returned. For an integer expected delay the semantics are identical
    at every stamp except the two exact half-second window edges of an
    odd-valued ``round(delay)`` (e.g. delay 5: at a measured 4.5 s or 5.5 s
    to the microsecond, banker's rounding reads the even neighbour 4 or 6
    while the inclusive bound - the span fence's own edge convention - reads
    5). At an even-valued ``round(delay)`` the edges agree, because banker's
    ties-to-even also picks the in-window bucket there. A fractional expected
    delay differs across a wider band: for delay 4.4 the window returns 4
    from 3.9 s through 4.9 s, while the previous point rounding returns 5 in
    (4.5 s, 4.9 s]. No correct write can land on an integer-delay edge (both
    engines stamp the requested delay verbatim, sub-millisecond at most), and
    the corpus authors no offset that can; a defective stamp would have to
    miss by exactly half a second to the microsecond, a
    sub-bucket-resolution miss. Sub-half-second delays skip the window
    entirely and keep ``_bucket``'s "now" vocabulary.
    """
    if ts is None:
        return None
    if (
        anchor.expected_delay_s is not None
        and anchor.expected_delay_s >= 0.5
        and anchor.start + timedelta(seconds=anchor.expected_delay_s - 0.5) <= ts
        and ts <= anchor.end + timedelta(seconds=anchor.expected_delay_s + 0.5)
    ):
        return round(anchor.expected_delay_s)
    return _bucket(ts, anchor.end, anchor.start)


def _duration_bucket(ts: datetime | None, anchor: datetime | None, created_at: datetime) -> Any:
    """Normalize a write-plus-duration field to the DURATION it encodes.

    ``lock_expires_at`` and ``result_expires_at`` are stamped write-instant +
    duration in one statement on both backends: the claim writes
    ``started_at`` and ``lock_expires_at`` from one clock reading (and a
    heartbeat refresh restamps both at its own), the terminal write writes
    ``finished_at`` and ``result_expires_at`` together, and the enqueue
    writes ``created_at`` and an enqueue-TTL ``result_expires_at`` together.
    Bucketing such a field against the snapshot's now reads the write's own
    position in the scenario span into the bucket: a loaded runner's
    inter-action wall (the coverage tracer's tax plus a co-tenant lane's
    load) rounds a 60 s claim lease to 59 on PG while the frozen mirror
    reads exactly 60 — the CI failure on
    test_diff_dispatch_max_concurrent_admission, whose only differing
    observable was that one bucket. This is the third face of the
    runner-latency-is-not-a-backend-difference class: the span fence (a
    write stamped inside the span reads "now" on both engines) and the
    per-side re-anchor (offsets measure from each side's own scenario start)
    are the prior two; this fix extends the same doctrine to the
    duration-bearing fields by measuring each against the stamp written in
    its own statement.

    The anchor's meaning: the field's own writer stamp — a claim lease
    measures from the claim (or the refreshing heartbeat), a result expiry
    from the terminal write, and the enqueue-TTL shape of a result expiry
    from ``created_at``, which the enqueue stamps in the same statement and
    which is never NULL on any row. A row the scenario planted reads the
    planted shape, not a canonical one: a synthetic running row whose lease
    is stamped 60 s ahead of a stamp planted 30 s before it reads 90 — the
    planted shape is the observable, the anchor's meaning does not change;
    a planted row carrying a lease but no writer stamp measures from
    ``created_at`` the same way, which is why the fallback anchor is
    usable on every row and the projection cannot crash on a plant.

    The subtraction runs inside one clock reading on PG and at one frozen
    instant on the mirror, so the bucket is the duration however loaded the
    runner. This is the only mode: the TTL-at-enqueue shape (a pending
    row's ``result_expires_at``, which a snapshot-first harness reads
    before any terminal write) reads exactly its TTL on both engines, where
    the end-referenced bucket read 295 against 300 under the same stretch.

    Why not widen the future fence: the fence must not widen past the
    smallest asserted backoff (5 s in the sweep corpus); the duration form
    leaves every other field's arithmetic untouched.
    """
    if ts is None:
        return None
    return round((ts - (anchor if anchor is not None else created_at)).total_seconds())


def _seconds(delta: timedelta | None) -> float | None:
    """Project a duration column onto seconds (None passes through).

    Both backends hand the row a ``timedelta`` (asyncpg decodes interval;
    the mirror stores the EnqueueArgs value), and PG's double-precision
    round-trip is shortest-exact, so the plain float compares cross-domain.
    """
    return None if delta is None else delta.total_seconds()


class DiffSide:
    """One side of a differential run: memory or PG, token-addressed.

    Scenarios address jobs/workers/batches by stable string tokens and time
    by second-offsets; the adapter translates to each domain's ids and
    timestamps and records outcomes for the snapshot comparison.
    """

    def __init__(
        self,
        kind: Literal["memory", "pg"],
        backend: InMemoryBackend | PostgresBackend,
        *,
        conn: asyncpg.Connection | None,
        schema: str | None,
    ) -> None:
        self.kind = kind
        self.backend = backend
        self._conn = conn
        self.schema = schema
        clock: FakeClock | None
        if kind == "memory":
            memory = backend
            assert isinstance(memory, InMemoryBackend)
            raw_clock = memory._clock  # pyright: ignore[reportPrivateUsage]  # Why: the harness owns the twin's clock reference; the established test-seeding pattern.
            assert isinstance(raw_clock, FakeClock)
            clock = raw_clock
        else:
            clock = None
        self._clock = clock
        self._t0: datetime | None = None
        self._jobs_by_token: dict[str, JobId] = {}
        self._token_by_id: dict[UUID, str] = {}
        self._workers_by_token: dict[str, UUID] = {}
        self._token_by_worker: dict[UUID, str] = {}
        self._batches_by_token: dict[str, UUID] = {}
        self._result_ttl_enqueued: dict[str, bool] = {}
        self._result_ttl_finished: dict[str, bool] = {}
        # The write that last restamped scheduled_at, as _ScheduledAnchor: an
        # exact same-statement stamp is the degenerate bracket, a write with
        # no readable stamp carries its call's bracket, and a write whose
        # requested delay the harness knows exactly also carries that delay
        # so the projection checks the stamp against the delay's window
        # instead of estimating the write instant.
        self._scheduled_at_anchor: dict[JobId, _ScheduledAnchor] = {}
        self._stc_anchor: dict[JobId, datetime] = {}
        self._records: dict[str, Any] = {}

    # ── Time domain ────────────────────────────────────────────────────

    async def now(self) -> datetime:
        if self._clock is not None:
            return self._clock.now()
        assert self._conn is not None
        val = await self._conn.fetchval("SELECT clock_timestamp()")
        assert isinstance(val, datetime)
        return val

    async def calibrate(self) -> None:
        """Capture this side's time anchor (memory: the frozen FakeClock start)."""
        if self._clock is not None:
            self._t0 = self._clock.now()
        else:
            self._t0 = await self.now()

    def ts(self, offset_s: float) -> datetime:
        """A datetime at ``anchor + offset`` in THIS side's clock domain."""
        assert self._t0 is not None
        return self._t0 + timedelta(seconds=offset_s)

    async def advance_clock(self, seconds: float) -> None:
        """Advance this side's clock by *seconds* of logical time.

        The mirror's FakeClock jumps; PG's server clock advances in wall
        time, so this side sleeps - the same logical elapsed, each in its
        own domain.
        """
        if self._clock is not None:
            self._clock.advance(timedelta(seconds=seconds))
        else:
            await asyncio.sleep(seconds)

    async def heartbeat(self, worker_token: str, *, lock_lease_s: float) -> int:
        """Renew every running lock *worker_token* holds, at the beat's own instant."""
        wid = self._workers_by_token[worker_token]
        return await self.backend.heartbeat_jobs(wid, timedelta(seconds=lock_lease_s))

    # ── Registries ─────────────────────────────────────────────────────

    def token_of(self, job_id: UUID | None) -> str:
        """The scenario token for a job id, or ``"<new>"`` for an unregistered row."""
        if job_id is None:
            return "<none>"
        return self._token_by_id.get(job_id, "<new>")

    def register_job_id(self, token: str, jid: JobId) -> None:
        """Register a scenario-built job id under a token (batch-args pattern)."""
        self._jobs_by_token[token] = jid
        self._token_by_id.setdefault(jid, token)

    def id_rank(self, tokens: list[str]) -> list[int]:
        """Ranks of the tokens' ids within this side's own id order.

        The honest tie-break observable: both backends order equal-priority,
        equal-scheduled_at rows by ``id``, and each side's ids differ, so a
        differential compares each side's dispatch order AGAINST its own id
        order rather than against the other side's token sequence.
        """
        ids = sorted(self._token_by_id)
        ranks: list[int] = []
        for t in tokens:
            jid = self._jobs_by_token.get(t)
            ranks.append(ids.index(jid) if jid is not None and jid in ids else -1)
        return ranks

    async def worker(self, token: str) -> UUID:
        """Register/fetch a worker by token (PG side also inserts its workers row)."""
        if token not in self._workers_by_token:
            wid = new_uuid()
            self._workers_by_token[token] = wid
            self._token_by_worker[wid] = token
            if self.kind == "pg":
                assert self._conn is not None and self.schema is not None
                await self._conn.execute(
                    f'INSERT INTO "{self.schema}".workers (id, hostname, pid, queues) '
                    "VALUES ($1, 'diff-host', 4242, ARRAY['default'])",
                    wid,
                )
        return self._workers_by_token[token]

    def worker_token(self, wid: UUID | None) -> Any:
        if wid is None:
            return None
        return self._token_by_worker.get(wid, f"<unregistered:{wid}>")

    def record(self, label: str, value: Any) -> None:
        """Record a scenario outcome for the snapshot comparison."""
        self._records[label] = value

    # ── Enqueue ────────────────────────────────────────────────────────

    async def enqueue(
        self,
        token: str,
        *,
        actor: str = _DEFAULT_ACTOR,
        queue: str = "default",
        payload: dict[str, object] | None = None,
        priority: int = 0,
        max_attempts: int = 3,
        retry_kind: RetryKind = "transient",
        identity_key: str | None = None,
        fairness_key: str | None = None,
        idempotency_key: str | None = None,
        idempotency_scope: str = "",
        unique_for_s: float | None = None,
        unique_states: tuple[str, ...] = ("pending", "scheduled", "running"),
        max_pending: int | None = None,
        metadata: dict[str, object] | None = None,
        tags: tuple[str, ...] = (),
        scheduled_in: float | None = -1.0,
        stc_in: float | None = None,
        result_ttl_s: float | None = None,
        explicit_id: UUID | None = None,
        retry_jitter: float | None = None,
    ) -> JobRow:
        """Enqueue one job; ``token`` maps to the RETURNED row's id.

        ``scheduled_in=None`` means immediate (each domain's own now stamps
        and decides status); an offset means an absolute instant at
        ``anchor + offset`` in this side's domain.

        ``retry_jitter=None`` leaves the ``EnqueueArgs`` default in place
        (the default is not restated here - one source); a scenario passes
        an explicit value when its observable includes a reclaim-stamped
        ``scheduled_at``: the projection buckets timestamps at
        second-resolution, which cannot resolve a jitter band, so a
        scenario comparing a reclaimed row's ``scheduled_at`` across
        backends pins jitter off. Exact per-(id, attempt) jitter parity
        is pinned separately at full precision by
        ``tests/test_reclaim_backoff_policy_parity.py``.
        """
        retry_kwargs: dict[str, float] = (
            {} if retry_jitter is None else {"retry_jitter": retry_jitter}
        )
        args = EnqueueArgs(
            id=JobId(explicit_id) if explicit_id is not None else new_job_id(),
            actor=actor,
            queue=queue,
            payload=payload if payload is not None else {"value": 1},
            max_attempts=max_attempts,
            retry_kind=retry_kind,
            scheduled_at=None if scheduled_in is None else self.ts(scheduled_in),
            priority=priority,
            max_pending=max_pending,
            schedule_to_close=None if stc_in is None else self.ts(stc_in),
            identity_key=identity_key,  # type: ignore[arg-type]  # Why: IdentityKey is a NewType over str; runtime-transparent.
            fairness_key=fairness_key,
            idempotency_key=idempotency_key,  # type: ignore[arg-type]  # Why: IdempotencyKey is a NewType over str; runtime-transparent.
            idempotency_scope=idempotency_scope,
            unique_for=None if unique_for_s is None else timedelta(seconds=unique_for_s),
            unique_states=unique_states,  # type: ignore[arg-type]  # Why: JobStatus literals supplied by scenarios are known-valid.
            metadata=metadata if metadata is not None else {},
            tags=tags,
            result_ttl=None if result_ttl_s is None else timedelta(seconds=result_ttl_s),
            **retry_kwargs,  # type: ignore[arg-type]  # Why: narrow dict-splat of one optional float field into a dataclass constructor; the key is a literal and the value type-checked above.
        )
        row = await self.backend.enqueue(args)
        jid = JobId(row.id)
        self._jobs_by_token[token] = jid
        self._token_by_id.setdefault(row.id, token)
        # Anchor scheduled_at and schedule_to_close to the instant they were
        # computed against so later scenario wall time on PG cannot shift
        # rounded future buckets. setdefault preserves the existing row's
        # anchor when enqueue hits an idempotency or uniqueness dedup arm.
        assert self._t0 is not None
        enqueue_anchor = row.created_at if scheduled_in is None else self._t0
        self._scheduled_at_anchor.setdefault(jid, _ScheduledAnchor(enqueue_anchor, enqueue_anchor))
        if stc_in is not None:
            self._stc_anchor.setdefault(jid, self._t0)
        # The enqueue's own statement stamps result_expires_at beside
        # created_at when a TTL was passed (server-side on PG,
        # clock_timestamp() + ttl; the mirror's clock the same way) - the
        # stamp that anchors the duration bucket for that shape, chosen
        # here while the scenario's own inputs are in hand.
        self._result_ttl_enqueued[token] = result_ttl_s is not None
        return row

    # ── Plant / mutate (row-level time control) ────────────────────────

    async def plant(
        self,
        token: str,
        *,
        status: str = "running",
        worker_token: str | None = None,
        lock_expired_ago_s: float | None = None,
        cancel_phase: int = 0,
        attempt: int = 1,
        max_attempts: int = 3,
        retry_kind: RetryKind = "transient",
        started_ago_s: float | None = 30.0,
        stc_in: float | None = None,
        actor: str = _DEFAULT_ACTOR,
        queue: str = "default",
        identity_key: str | None = None,
        metadata: dict[str, object] | None = None,
        priority: int = 0,
        scheduled_in: float = -1.0,
    ) -> JobId:
        """Seed a job row directly in the given state (the sweep corpus pattern)."""
        jid = new_job_id()
        wid = await self.worker(worker_token) if worker_token is not None else None
        if self.kind == "memory":
            created_at = self.ts(-1.0)
            row = replace(
                make_job_row(
                    attempt=attempt,
                    max_attempts=max_attempts,
                    retry_kind=retry_kind,
                    status="running",  # type: ignore[arg-type]  # Why: replaced below; make_job_row pins lock-holder fields only for 'running'.
                    priority=priority,
                    queue=queue,
                    actor=actor,
                ),
                # make_job_row generates its own id; the twin must store a
                # row whose id is the key it is stored under - the PG arm's
                # INSERT writes the same id as its pkey. A mismatch leaves
                # the mirror holding a row whose identity disagrees with
                # its storage key (and every attempt/event it later writes).
                id=JobId(jid),
                status=status,  # type: ignore[arg-type]  # Why: scenario-supplied status is a known JobStatus literal.
                identity_key=identity_key,  # type: ignore[arg-type]  # Why: IdentityKey NewType is runtime-transparent.
                created_at=created_at,
                scheduled_at=self.ts(scheduled_in),
                started_at=self.ts(-started_ago_s) if started_ago_s is not None else None,
                locked_by_worker=wid if status == "running" else None,
                # The lease co-stamps with created_at - the pair derives
                # from one frozen instant, matching the PG arm's bind of
                # both from the same parameter (the projection reads the
                # lease's duration against created_at when the row has no
                # writer stamp, so a server-clock lease beside an
                # anchor-bound created_at would read the runner's wall
                # into the planted shape).
                lock_expires_at=(
                    created_at - timedelta(seconds=lock_expired_ago_s)
                    if lock_expired_ago_s is not None
                    else (created_at + timedelta(seconds=60.0) if status == "running" else None)
                ),
                cancel_phase=CancelPhase(cancel_phase),
                cancel_requested_at=self.ts(-1.0) if cancel_phase else None,
                schedule_to_close=None if stc_in is None else self.ts(stc_in),
                metadata=metadata if metadata is not None else {},
            )
            memory = self.backend
            assert isinstance(memory, InMemoryBackend)
            memory._jobs[JobId(jid)] = row  # pyright: ignore[reportPrivateUsage]  # Why: test-only private seeding, the established pattern (test_rt_sweeps_parity.py).
        else:
            assert self._conn is not None and self.schema is not None
            # started_at / cancel_requested_at are inlined
            # clock_timestamp() expressions (fixed scenario literals, never
            # user input - the same S608 justification as the schema name);
            # every plain value stays $-bound. payload and created_at mirror
            # the memory arm's make_job_row defaults verbatim (empty payload,
            # anchor - 1s): the snapshot projection compares both, so the
            # two arms must plant the same logical row. The lease binds from
            # the created_at parameter - the pair co-stamps from one bound
            # instant, the way the memory arm stamps both from one frozen
            # instant; a server-clock lease beside an anchor-bound
            # created_at reads the runner's wall into the planted row's
            # duration.
            started_sql = (
                "NULL"
                if started_ago_s is None
                else f"clock_timestamp() - interval '{started_ago_s} seconds'"
            )
            if lock_expired_ago_s is not None:
                lock_sql = f"$15::timestamptz - interval '{lock_expired_ago_s} seconds'"
            elif status == "running":
                lock_sql = "$15::timestamptz + interval '60 seconds'"
            else:
                lock_sql = "NULL"
            cancel_req_sql = (
                "NULL" if cancel_phase == 0 else "clock_timestamp() - interval '1 second'"
            )
            await self._conn.execute(
                f'INSERT INTO "{self.schema}".jobs ('
                "id, actor, queue, payload, max_attempts, retry_kind, status, priority, "
                "attempt, created_at, scheduled_at, started_at, locked_by_worker, "
                "lock_expires_at, cancel_phase, cancel_requested_at, schedule_to_close, "
                "identity_key, metadata) VALUES ("
                "$1, $2, $3, '{}'::jsonb, $4, $5, $6::\""
                + self.schema
                + f'".job_status, $7, $8, $15, $9, {started_sql}, $10, '
                f"{lock_sql}, $11, {cancel_req_sql}, $12, $13, $14::jsonb)",
                jid,
                actor,
                queue,
                max_attempts,
                retry_kind,
                status,
                priority,
                attempt,
                self.ts(scheduled_in),
                wid if status == "running" else None,
                cancel_phase,
                None if stc_in is None else self.ts(stc_in),
                identity_key,
                json.dumps(metadata if metadata is not None else {}),
                self.ts(-1.0),
            )
        self._jobs_by_token[token] = JobId(jid)
        self._token_by_id[jid] = token
        assert self._t0 is not None
        self._scheduled_at_anchor[JobId(jid)] = _ScheduledAnchor(self._t0, self._t0)
        if stc_in is not None:
            self._stc_anchor[JobId(jid)] = self._t0
        return JobId(jid)

    async def mutate(
        self,
        token: str,
        *,
        lock_expired_ago_s: float | None = None,
        created_ago_s: float | None = None,
        scheduled_in_s: float | None = None,
        stc_in_s: float | None = None,
    ) -> None:
        """Rewrite row timestamps to drive this side's clock forward.

        The memory side rewrites the stored row at ``anchor - offset``; the
        PG side binds ``clock_timestamp() - offset`` in SQL.  Both leave the
        row at the same logical instant relative to their own now.
        """
        jid = self._jobs_by_token[token]
        if self.kind == "memory":
            memory = self.backend
            assert isinstance(memory, InMemoryBackend)
            row = memory._jobs.get(jid)  # pyright: ignore[reportPrivateUsage]  # Why: test-only private seeding, the established pattern.
            assert row is not None
            updates: dict[str, datetime] = {}
            assert self._t0 is not None
            if lock_expired_ago_s is not None:
                updates["lock_expires_at"] = self.ts(-lock_expired_ago_s)
            if created_ago_s is not None:
                updates["created_at"] = self.ts(-created_ago_s)
            if scheduled_in_s is not None:
                updates["scheduled_at"] = self.ts(scheduled_in_s)
                self._scheduled_at_anchor[jid] = _ScheduledAnchor(self._t0, self._t0)
            if stc_in_s is not None:
                updates["schedule_to_close"] = self.ts(stc_in_s)
                self._stc_anchor[jid] = self._t0
            memory._jobs[jid] = replace(row, **updates)  # pyright: ignore[reportPrivateUsage]  # Why: test-only private seeding, the established pattern.
        else:
            assert self._conn is not None and self.schema is not None
            sets: list[str] = []
            if lock_expired_ago_s is not None:
                sets.append(
                    f"lock_expires_at = clock_timestamp() - interval '{lock_expired_ago_s} seconds'"
                )
            if created_ago_s is not None:
                sets.append(f"created_at = clock_timestamp() - interval '{created_ago_s} seconds'")
            if scheduled_in_s is not None:
                sets.append(
                    f"scheduled_at = clock_timestamp() - interval '{-scheduled_in_s} seconds'"
                )
            if stc_in_s is not None:
                sets.append(
                    f"schedule_to_close = clock_timestamp() - interval '{-stc_in_s} seconds'"
                )
            assert sets
            mutated_at = await self._conn.fetchval(
                f'UPDATE "{self.schema}".jobs SET {", ".join(sets)} WHERE id = $1 '
                "RETURNING clock_timestamp()",
                jid,
            )
            if isinstance(mutated_at, datetime):
                if scheduled_in_s is not None:
                    self._scheduled_at_anchor[jid] = _ScheduledAnchor(mutated_at, mutated_at)
                if stc_in_s is not None:
                    self._stc_anchor[jid] = mutated_at

    # ── Dispatch ───────────────────────────────────────────────────────

    async def dispatch(
        self,
        worker_token: str,
        queues: list[str],
        limit: int,
        *,
        lease_s: float = 60.0,
    ) -> list[str]:
        rows = await self.backend.dispatch_batch(
            await self.worker(worker_token),
            list(queues),
            limit,
            timedelta(seconds=lease_s),
        )
        return [self.token_of(r.id) for r in rows]

    async def set_round_robin(self, queue: str = "default") -> None:
        """Put one queue into round_robin mode on both domains."""
        if self.kind == "memory":
            memory = self.backend
            assert isinstance(memory, InMemoryBackend)
            memory.set_queue_mode(queue, "round_robin")
        else:
            assert self._conn is not None and self.schema is not None
            await self._conn.execute(
                f'INSERT INTO "{self.schema}".queues (name, mode) VALUES ($1, $2) '
                "ON CONFLICT (name) DO UPDATE SET mode = EXCLUDED.mode",
                queue,
                "round_robin",
            )

    async def register_actor_config(
        self,
        actor: str,
        *,
        max_concurrent: int | None = None,
        max_pending: int | None = None,
        queue: str = "default",
    ) -> None:
        """Register one actor_config row in this side's own domain.

        The memory side registers through the twin's registry (the
        ``taskq actor-config set`` analog); the PG side inserts the
        actor_config row directly. Scenarios never reach for the side's
        private connection to do this.
        """
        if self.kind == "memory":
            memory = self.backend
            assert isinstance(memory, InMemoryBackend)
            memory.register_actor_config(
                actor=actor, max_concurrent=max_concurrent, max_pending=max_pending, queue=queue
            )
        else:
            assert self._conn is not None and self.schema is not None
            await self._conn.execute(
                f'INSERT INTO "{self.schema}".actor_config '
                "(actor, queue, max_concurrent, max_pending) VALUES ($1, $2, $3, $4)",
                actor,
                queue,
                max_concurrent,
                max_pending,
            )

    # ── Sweeps ─────────────────────────────────────────────────────────

    async def _latest_event_stamp(self, jid: JobId) -> datetime:
        events = await self.backend.get_events(jid)
        if events:
            return events[-1].occurred_at
        return await self.now()

    async def _reclaim_write_bracket(
        self, row: JobRow, before: datetime, after: datetime
    ) -> _ScheduledAnchor:
        """The reclaim re-pend's own write, as an anchor.

        Primary: the reclaim batch that re-pends a row also records its
        crashed attempt, and that row's ``duration_ms`` is measured by the
        re-pend UPDATE's own clock: PG computes it from the statement's
        RETURNING ``now_ts``, a separate ``clock_timestamp()`` read from the
        one in the SET ``scheduled_at`` arm (adjacent readings in the same
        statement), and the mirror from the same frozen ``now``, so
        ``started_at + duration_ms`` reconstructs the write instant on both
        engines closely, independent of the call's span and of the trailing
        event INSERT's stamp. The freshness guard (``finished_at >=
        before``) rejects a row an earlier write at the same attempt number
        left behind (the batched INSERT's keep-first guard); the no-claim
        fence (a NULL ``started_at`` row, the claim-loss reconcile's refund)
        records no attempt at all.

        Fallback for both shapes: no readable stamp exists, so the anchor
        carries the call bracket plus the delay the re-pend stamps from the
        row's own policy columns - computed through the same shared twin
        both engines compute it from (the SQL fragment's ``_RECLAIM_DELAY_SQL``
        operand and the mirror both call ``_compute_reclaim_backoff``; the
        parity pin holds them bit-identical, jitter included, because the
        fraction is a deterministic hash of the row's own id and attempt),
        at the default ``max_retry_backoff`` every backend this harness
        constructs binds. A correct re-pend then lands inside the window
        however one-sided the runner latency inside the call was. The window
        tolerance is the call bracket width plus 0.5s, so a delay that
        disagrees with the row's own policy by more than that tolerance falls
        out of the window and mismatches the mirror.
        """
        for a in await self.backend.get_attempts(row.id):
            if (
                a.attempt == row.attempt
                and a.finished_at is not None
                and a.duration_ms is not None
                and a.finished_at >= before
            ):
                written_at = a.started_at + timedelta(milliseconds=a.duration_ms)
                return _ScheduledAnchor(written_at, written_at)
        expected = _compute_reclaim_backoff(
            RetryPolicy.model_construct(
                backoff=row.retry_backoff,
                base=row.retry_base,
                cap=row.retry_cap,
                jitter=row.retry_jitter,
            ),
            row.attempt,
            job_id=row.id,
        )
        return _ScheduledAnchor(before, after, expected.total_seconds())

    async def sweep_reclaim(self, *, batch_size: int = 100) -> int:
        prior_scheduled: dict[JobId, datetime] = {}
        for jid in set(self._jobs_by_token.values()):
            row = await self.backend.get(jid)
            if row is not None:
                prior_scheduled[jid] = row.scheduled_at
        before = await self.now()
        count = await self.backend.reclaim_expired_locks(_GRACE, _GRACE, batch_size=batch_size)
        if count > 0:
            after = await self.now()
            for jid, prev_scheduled in prior_scheduled.items():
                row = await self.backend.get(jid)
                if row is not None and row.scheduled_at != prev_scheduled:
                    # The re-pend's own writer stamp when the reclaim records
                    # an attempt (see _reclaim_write_bracket), else that
                    # stamp's place: the call bracket plus the row-policy
                    # delay the same helper computes, so the projection's
                    # window check replaces the write-instant estimate the
                    # one-sided-latency flake broke.
                    self._scheduled_at_anchor[jid] = await self._reclaim_write_bracket(
                        row, before, after
                    )
        return count

    async def sweep_deadline(self, *, batch_size: int = 100) -> int:
        return await self.backend.deadline_sweep(batch_size=batch_size)

    async def sweep_promote(self, *, batch_size: int = 100) -> int:
        return await self.backend.scheduled_to_pending(batch_size=batch_size)

    # ── Cancel protocol ────────────────────────────────────────────────

    async def write_cancel_request(self, token: str, reason: str | None) -> bool:
        return await self.backend.write_cancel_request(self._jobs_by_token[token], reason)

    async def write_cancel_escalation(self, token: str, worker_token: str) -> bool:
        return await self.backend.write_cancel_escalation(
            self._jobs_by_token[token], await self.worker(worker_token), 2
        )

    async def poll_cancel_flags(self, worker_token: str) -> list[tuple[str, int]]:
        flags = await self.backend.poll_cancel_flags(await self.worker(worker_token))
        return [(self.token_of(f.job_id), int(f.cancel_phase)) for f in flags]

    async def mark_abandoned(self, token: str) -> bool:
        return await self.backend.mark_abandoned(self._jobs_by_token[token])

    # ── Terminal writes ────────────────────────────────────────────────

    async def _attempt_epoch_of(self, token: str) -> int | None:
        """The row's current attempt number - the epoch terminal writes fence on.

        The worker presents ``attempt=job.attempt`` from its in-hand row
        (worker/_consumer.py); the scenario adapter does the same through
        the protocol read, so the differential drives the fencing the
        production caller drives. A missing row yields ``None``, which the
        fence refuses exactly as PG's NULL bind never satisfies the
        equality.
        """
        row = await self.backend.get(self._jobs_by_token[token])
        return None if row is None else row.attempt

    async def _claim_epoch_of(self, token: str) -> int | None:
        """The row's current claim epoch - the terminal writes' second fence
        bind, threaded beside ``attempt`` exactly as the worker threads it
        (the claim-epoch fence, 01.00.18_02)."""
        row = await self.backend.get(self._jobs_by_token[token])
        return None if row is None else row.claim_epoch

    async def mark_succeeded(
        self,
        token: str,
        worker_token: str,
        *,
        result: dict[str, object] | None = None,
        fallback_result_ttl_s: float | None = None,
    ) -> JobRow | None:
        ok = await self.backend.mark_succeeded(
            self._jobs_by_token[token],
            await self.worker(worker_token),
            result,
            fallback_result_ttl=None
            if fallback_result_ttl_s is None
            else timedelta(seconds=fallback_result_ttl_s),
            attempt=await self._attempt_epoch_of(token),
            claim_epoch=await self._claim_epoch_of(token),
        )
        # A supplied fallback TTL wins the terminal write's COALESCE over
        # an enqueue-stamped expiry and restamps the pair beside
        # finished_at - the anchor for that row's result-expiry duration
        # moves to the write that supplied the value.
        if ok is not None:
            self._result_ttl_finished[token] = fallback_result_ttl_s is not None
        return ok

    async def mark_failed_or_retry(
        self,
        token: str,
        worker_token: str,
        *,
        error_class: str = "ValueError",
        error_message: str = "boom",
        retry_delay_s: float | None = None,
    ) -> JobRow:
        jid = self._jobs_by_token[token]
        row = await self.backend.mark_failed_or_retry(
            jid,
            await self.worker(worker_token),
            ErrorInfo(error_class=error_class, error_message=error_message, error_traceback=None),
            None if retry_delay_s is None else timedelta(seconds=retry_delay_s),
            attempt=await self._attempt_epoch_of(token),
            claim_epoch=await self._claim_epoch_of(token),
        )
        if row.status in ("scheduled", "pending"):
            evt_stamp = await self._latest_event_stamp(jid)
            self._scheduled_at_anchor[jid] = _ScheduledAnchor(evt_stamp, evt_stamp)
        return row

    async def mark_cancelled(self, token: str, worker_token: str) -> JobRow | None:
        return await self.backend.mark_cancelled(
            self._jobs_by_token[token],
            await self.worker(worker_token),
            attempt=await self._attempt_epoch_of(token),
            claim_epoch=await self._claim_epoch_of(token),
        )

    async def mark_snoozed(
        self,
        token: str,
        worker_token: str,
        delay_s: float,
        *,
        outcome: SnoozeOutcome = "snoozed",
        metadata_update: dict[str, object] | None = None,
        denial_reason: DenialReason = "capacity",
    ) -> str:
        jid = self._jobs_by_token[token]
        wid = await self.worker(worker_token)
        attempt = await self._attempt_epoch_of(token)
        claim_epoch = await self._claim_epoch_of(token)
        before = await self.now()
        outcome_result = await self.backend.mark_snoozed(
            jid,
            wid,
            timedelta(seconds=delay_s),
            metadata_update=metadata_update,
            outcome=outcome,
            attempt=attempt,
            denial_reason=denial_reason,
            claim_epoch=claim_epoch,
        )
        if outcome_result == "scheduled":
            # The write's own requested delay, floored exactly as both
            # engines floor it (the mirror's max(), the SQL's greatest()):
            # a correct stamp is write_clock + floored delay, and the write
            # instant sits inside the call bracket by construction, so the
            # anchor carries the delay for the projection's window check -
            # no write-instant estimate left to drift under one-sided
            # runner latency inside the call.
            after = await self.now()
            expected_s = max(delay_s, MIN_DEFERRAL_INTERVAL.total_seconds())
            self._scheduled_at_anchor[jid] = _ScheduledAnchor(before, after, expected_s)
        return outcome_result

    async def mark_retry_after(
        self,
        token: str,
        worker_token: str,
        delay_s: float,
        *,
        consume_budget: bool = True,
    ) -> str:
        jid = self._jobs_by_token[token]
        wid = await self.worker(worker_token)
        attempt = await self._attempt_epoch_of(token)
        claim_epoch = await self._claim_epoch_of(token)
        before = await self.now()
        outcome_result = await self.backend.mark_retry_after(
            jid,
            wid,
            timedelta(seconds=delay_s),
            consume_budget=consume_budget,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )
        if outcome_result == "scheduled":
            if consume_budget:
                evt_stamp = await self._latest_event_stamp(jid)
                self._scheduled_at_anchor[jid] = _ScheduledAnchor(evt_stamp, evt_stamp)
            else:
                # mark_snoozed's doctrine: the non-consuming arm writes no
                # event and no attempt row, so the anchor carries the call
                # bracket plus the floored requested delay for the
                # projection's window check.
                after = await self.now()
                expected_s = max(delay_s, MIN_DEFERRAL_INTERVAL.total_seconds())
                self._scheduled_at_anchor[jid] = _ScheduledAnchor(before, after, expected_s)
        return outcome_result

    async def retry_job(self, token: str) -> bool:
        jid = self._jobs_by_token[token]
        before = await self.now()
        ok = await self.backend.retry_job(jid)
        if ok:
            # retry_job stamps scheduled_at at the write's own instant and
            # writes no event and no attempt row, so no same-statement
            # stamp exists to anchor to. Keep the call's own bracket (no
            # expected delay: the stamp is the write itself, delay 0): the
            # write instant sits inside it by construction (pool checkout
            # before the UPDATE, commit and wake notify after it), and
            # _bucket's span rule reads a write inside its own span as
            # 'now' on both engines - runner latency on either side of the
            # UPDATE is not a backend behavioral difference.
            after = await self.now()
            self._scheduled_at_anchor[jid] = _ScheduledAnchor(before, after)
        return ok

    # ── Batch operations ───────────────────────────────────────────────

    async def create_batch(
        self,
        token: str,
        *,
        queue: str = "default",
        expected_size: int,
        failure_threshold: int | None,
        finalizer_token: str | None = None,
    ) -> UUID:
        bid = new_uuid()
        await self.backend.create_batch(
            bid,
            queue,
            expected_size,
            failure_threshold,
            None if finalizer_token is None else self._jobs_by_token[finalizer_token],
            None,
        )
        self._batches_by_token[token] = bid
        return bid

    async def batch_increment(self, token: str) -> tuple[int, int | None, int]:
        return await self.backend.increment_batch_failures(self._batches_by_token[token])

    def batch_id_of(self, token: str) -> UUID:
        """The side-local UUID registered for a batch token."""
        return self._batches_by_token[token]

    async def batch_row(self, token: str) -> BatchRow | None:
        """The batch row through the protocol read."""
        return await self.backend.get_batch(self._batches_by_token[token])

    async def batch_reset(self, token: str) -> int:
        return await self.backend.reset_batch_failures(self._batches_by_token[token])

    async def batch_abort(self, token: str) -> int:
        return await self.backend.abort_batch(self._batches_by_token[token])

    async def batch_complete(self, token: str) -> None:
        await self.backend.complete_batch(self._batches_by_token[token])

    async def batch_non_terminal(self, token: str) -> int:
        return await self.backend.count_batch_non_terminal(self._batches_by_token[token])

    async def apply_outcome(self, token: str, outcome: AttemptOutcome | Literal["noop"]) -> None:
        """The shared batch policy hook, driven through the Backend protocol."""
        row = await self.backend.get(self._jobs_by_token[token])
        assert row is not None
        await apply_batch_terminal_outcome(self.backend, row, outcome)

    # ── Snapshot ───────────────────────────────────────────────────────

    async def _job_observable(
        self,
        jid: JobId,
        now: datetime,
        span_start: datetime | None,
    ) -> dict[str, Any]:
        row = await self.backend.get(jid)
        attempts = await self.backend.get_attempts(jid)
        events = await self.backend.get_events(jid)
        if row is None:
            return {"present": False}
        token = self.token_of(jid)
        # metadata.batch_id is a side-local UUID string; normalize it to the
        # scenario's batch token so member observables compare cross-domain.
        metadata = dict(row.metadata)
        raw_bid = metadata.get("batch_id")
        if isinstance(raw_bid, str):
            try:
                bid = UUID(raw_bid)
            except ValueError:
                bid = None
            if bid is not None:
                metadata["batch_id"] = next(
                    (t for t, b in self._batches_by_token.items() if b == bid),
                    "<batch>",
                )
        # The projection is total over JobRow's fields - one key per field,
        # guarded by test_job_observable_projects_every_jobrow_field: a
        # field the projection cannot serialize is a PG↔memory divergence
        # the harness would never catch. Identity and side-local values
        # normalize to scenario tokens; timestamps bucket against the
        # snapshot's now; write-plus-duration fields (the lease, the result
        # expiry) bucket against their own row stamp; durations project to
        # seconds.
        span_ms = (
            max(0, int((now - span_start).total_seconds() * 1000)) if span_start is not None else 0
        )
        scheduled_anchor = self._scheduled_at_anchor.get(jid)
        # Direct backend.mark_interrupted calls bypass DiffSide wrappers; their
        # state_change event stamps occurred_at in the same statement as
        # scheduled_at.
        for event in events:
            if (
                event.kind == "state_change"
                and event.detail.get("reason") == "interrupted"
                and (scheduled_anchor is None or event.occurred_at > scheduled_anchor.end)
            ):
                scheduled_anchor = _ScheduledAnchor(event.occurred_at, event.occurred_at)
        stc_anchor = self._stc_anchor.get(jid)
        return {
            "present": True,
            "id": token,
            "actor": row.actor,
            "queue": row.queue,
            "queue_override": row.queue_override,
            "identity_key": row.identity_key,
            "fairness_key": row.fairness_key,
            "payload": row.payload,
            "payload_schema_ver": row.payload_schema_ver,
            "status": row.status,
            "priority": row.priority,
            "attempt": row.attempt,
            "max_attempts": row.max_attempts,
            "retry_kind": row.retry_kind,
            "schedule_to_close": (
                _bucket(row.schedule_to_close, stc_anchor)
                if stc_anchor is not None
                else _bucket(row.schedule_to_close, now, span_start)
            ),
            "start_to_close": _seconds(row.start_to_close),
            "heartbeat_timeout": _seconds(row.heartbeat_timeout),
            "created_at": _bucket(row.created_at, now, span_start),
            "scheduled_at": (
                _anchored_bucket(row.scheduled_at, scheduled_anchor)
                if scheduled_anchor is not None
                else _bucket(row.scheduled_at, now, span_start)
            ),
            "started_at": _bucket(row.started_at, now, span_start),
            "finished_at": _bucket(row.finished_at, now, span_start),
            "last_heartbeat_at": _bucket(row.last_heartbeat_at, now, span_start),
            "locked_by_worker": self.worker_token(row.locked_by_worker),
            # The lease is stamped claim-instant + lease in one statement;
            # the heartbeat refreshes it at its own stamp. Measured against
            # the row's latest writer stamp, the bucket is the lease's own
            # duration on both engines however loaded the runner (see
            # _duration_bucket).
            "lock_expires_at": _duration_bucket(
                row.lock_expires_at,
                max(
                    (s for s in (row.started_at, row.last_heartbeat_at) if s is not None),
                    default=None,
                ),
                row.created_at,
            ),
            "cancel_requested_at": _bucket(row.cancel_requested_at, now, span_start),
            "cancel_phase": int(row.cancel_phase),
            "error_class": row.error_class,
            "error_message": row.error_message,
            "error_traceback": row.error_traceback,
            "progress_state": row.progress_state,
            "progress_seq": row.progress_seq,
            "result": row.result,
            "result_size_bytes": row.result_size_bytes,
            # The anchor is the statement that supplied the TTL: a
            # fallback supplied by the success write stamps beside
            # finished_at (and wins the terminal COALESCE over an
            # enqueue-stamped expiry); a TTL passed at enqueue stamps
            # beside created_at and survives it. The enqueue adapter
            # recorded the first shape, the terminal adapter the second
            # (see _duration_bucket).
            "result_expires_at": _duration_bucket(
                row.result_expires_at,
                row.created_at
                if (
                    self._result_ttl_enqueued.get(token, False)
                    and not self._result_ttl_finished.get(token, False)
                )
                else row.finished_at,
                row.created_at,
            ),
            # The heartbeat's own bookkeeping, independent of the lease it
            # renews: the age of the beat above the claim's stamp. A
            # renewal that moved the lease but never the beat (or the
            # reverse) reads the wrong age here while the lease bucket
            # still reads plausibly - the lease bucket alone cannot see
            # the difference (see _duration_bucket).
            "heartbeat_age": _duration_bucket(
                row.last_heartbeat_at, row.started_at, row.created_at
            ),
            "idempotency_key": row.idempotency_key,
            "idempotency_scope": row.idempotency_scope,
            "trace_id": row.trace_id,
            "span_id": row.span_id,
            "metadata": metadata,
            "tags": list(row.tags),
            "snooze_count": row.snooze_count,
            "rate_limit_blocked_count": row.rate_limit_blocked_count,
            "interrupt_count": row.interrupt_count,
            "claim_epoch": row.claim_epoch,
            "retry_base": _seconds(row.retry_base),
            "retry_cap": _seconds(row.retry_cap),
            "retry_backoff": row.retry_backoff,
            "retry_jitter": row.retry_jitter,
            "assignment_routed": row.assignment_routed,
            "archived": row.archived,
            "claimed_routing_queue": row.claimed_routing_queue,
            # The fan-out ledger's pointer, serialized raw (a plain UUID):
            # linkage is a fact the differential must see even when the
            # parent is dangling — the parent's own row need not be a
            # scenario-registered job, so token_of would erase it into
            # "<new>".
            "parent_id": row.parent_id,
            "attempts": [
                {
                    "attempt": a.attempt,
                    "outcome": a.outcome,
                    "error_class": a.error_class,
                    "error_message": a.error_message,
                    "worker": self.worker_token(a.worker_id),
                    "duration_s": _bucket_ms(
                        a.duration_ms,
                        started_at=a.started_at,
                        span_start=span_start,
                        span_ms=span_ms,
                    ),
                    "finished": a.finished_at is not None,
                }
                for a in attempts
            ],
            "events": [{"kind": e.kind, "detail": self._norm_detail(e.detail)} for e in events],
        }

    def _norm_detail(self, detail: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, value in detail.items():
            if key == "worker_id":
                out[key] = self.worker_token(UUID(str(value))) if value is not None else None
            elif key in ("cancel_phase_from", "cancel_phase_to"):
                out[key] = int(value)
            else:
                out[key] = value
        return out

    def _norm_value(self, value: Any, now: datetime, span_start: datetime | None) -> Any:
        if isinstance(value, UUID):
            if value in self._token_by_id:
                return self._token_by_id[value]
            return self.worker_token(value)
        if isinstance(value, JobRow):
            return self.token_of(value.id)
        if isinstance(value, datetime):
            return _bucket(value, now, span_start)
        if isinstance(value, dict):
            # Why the cast: ``value`` is Any, and isinstance-narrowing leaves
            # its items Unknown (pyright strict) - cast re-declares the
            # narrowed container so every element is Any, not Unknown.
            mapping = cast("dict[Any, Any]", value)
            return {k: self._norm_value(v, now, span_start) for k, v in mapping.items()}
        if isinstance(value, (list, tuple)):
            sequence = cast("list[Any] | tuple[Any, ...]", value)
            return [self._norm_value(v, now, span_start) for v in sequence]
        return value

    async def _batch_observable(
        self,
        bid: UUID,
        now: datetime,
        span_start: datetime | None,
    ) -> dict[str, Any]:
        row = await self.backend.get_batch(bid)
        if row is None:
            return {"present": False}
        return {
            "present": True,
            "status": row.status,
            "expected_size": row.expected_size,
            "consecutive_failures": row.consecutive_failures,
            "failure_threshold": row.failure_threshold,
            "finalizer_job_id": self.token_of(row.finalizer_job_id),
            "completed_at": _bucket(row.completed_at, now, span_start),
        }

    async def snapshot(self, ref: datetime | None = None) -> dict[str, Any]:
        """The normalized observable dict the differential compares.

        ``ref`` is the bucket reference: each side's own scenario-end clock
        reading, captured by :func:`run_differential` before any cross-side
        work. Defaulting to the live clock keeps ad-hoc callers working,
        but the differential must pass the reference: the mirror's clock is
        frozen during its scenario while PG's advances in wall time, so a
        shared reference reads the two sides' identical write instants at
        different buckets whenever a loaded runner stretches the PG
        scenario past the fence. The fence itself is the side's own
        scenario wall span (``self._t0`` .. ``ref``); see :func:`_bucket`.
        """
        now = ref if ref is not None else await self.now()
        span_start = self._t0
        jobs = {
            token: await self._job_observable(jid, now, span_start)
            for token, jid in self._jobs_by_token.items()
        }
        status_counts: dict[str, int] = {}
        for jid in set(self._jobs_by_token.values()):
            row = await self.backend.get(jid)
            if row is not None:
                status_counts[row.status] = status_counts.get(row.status, 0) + 1
        batches = {
            token: await self._batch_observable(bid, now, span_start)
            for token, bid in self._batches_by_token.items()
        }
        return {
            "jobs": jobs,
            "status_counts": status_counts,
            "batches": batches,
            "records": {k: self._norm_value(v, now, span_start) for k, v in self._records.items()},
        }

    async def teardown_pg_schema(self) -> None:
        """Drop this side's PG schema and close its private connection.

        The pool teardown stays with the caller (the harness built the
        pool); this owns the side-local schema + connection pair.
        """
        assert self._conn is not None and self.schema is not None
        await self._conn.execute(f'DROP SCHEMA IF EXISTS "{self.schema}" CASCADE')
        await self._conn.close()


# ── Side builders ──────────────────────────────────────────────────────


def _memory_side(actors: Sequence[str], *, backend: InMemoryBackend | None = None) -> DiffSide:
    if backend is None:
        backend = InMemoryBackend(
            clock=FakeClock(_MEM_START),
            cancellation_grace_period=_GRACE,
            cleanup_grace_period=_GRACE,
        )
    backend.register_actor_configs(
        ActorConfig(actor=actor, max_concurrent=None, max_pending=None, queue="default")
        for actor in actors
    )
    side = DiffSide("memory", backend, conn=None, schema=None)
    # Why the private poke instead of calibrate(): the builder is sync (its
    # caller composes it into run_differential without an event loop hop),
    # and calibrate() is async - the frozen FakeClock's now is the anchor,
    # so the assignment is exactly what calibrate() would await to do.
    side._t0 = _MEM_START  # pyright: ignore[reportPrivateUsage]  # Why: harness-owned anchor seeding; the established same-module pattern.
    return side


async def _memory_write_latency_observables(
    scenario: Scenario, delayed_backend: InMemoryBackend
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Compare an undelayed mirror with one delayed around a backend write."""
    baseline = _memory_side((_DEFAULT_ACTOR,))
    delayed = _memory_side((_DEFAULT_ACTOR,), backend=delayed_backend)
    await scenario(baseline)
    ref_baseline = await baseline.now()
    await scenario(delayed)
    ref_delayed = await delayed.now()
    return (
        await baseline.snapshot(ref=ref_baseline),
        await delayed.snapshot(ref=ref_delayed),
    )


async def _pg_side(pg_dsn: str, *, schema: str, actors: Sequence[str]) -> DiffSide:
    conn = await asyncpg.connect(pg_dsn)
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)
    if actors:
        await seed_actors(conn, schema, actors=list(actors))
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=4)
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": pg_dsn,
            "TASKQ_SCHEMA_NAME": schema,
        },
        validate=False,
    )
    deps = _StubBackendDeps(settings)
    deps.worker_pool = pool
    deps.heartbeat_pool = pool
    deps.dispatcher_pool = pool
    backend = PostgresBackend(
        deps,  # type: ignore[arg-type]  # Why: duck-typed BackendDeps; only settings + pools are read on the paths under test.
        clock=SystemClock(),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )
    side = DiffSide("pg", backend, conn=conn, schema=schema)
    await side.calibrate()
    return side


async def _close_pg_side(side: DiffSide) -> None:
    pg = side.backend
    assert isinstance(pg, PostgresBackend)
    # Why the deps' pool: the backend's accessors hand out its guarded view of
    # the pool (PostgresBackend._guarded), and this harness built that pool, so
    # it closes the real one rather than the view.
    pool = pg._deps.worker_pool  # pyright: ignore[reportPrivateUsage]  # Why: harness-owned teardown of the pool it built.
    assert isinstance(pool, asyncpg.Pool)
    await pool.close()
    await side.teardown_pg_schema()


async def run_differential(
    scenario: Scenario,
    *,
    pg_dsn: str,
    actors: Sequence[str] = (_DEFAULT_ACTOR,),
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run ``scenario`` on both backends; return ``(memory_observables, pg_observables)``.

    The same function drives both sides through the :class:`DiffSide` adapter,
    so the inputs are identical by construction; only the backend differs.
    The PG side gets a random ``tdf_`` schema with migrations applied, and is
    dropped (CASCADE) in the finally - pool closed first.
    """
    schema = f"tdf_{new_base62()}".lower()
    mem = _memory_side(actors)
    pg = await _pg_side(pg_dsn, schema=schema, actors=actors)
    try:
        await scenario(mem)
        # The memory side's bucket reference: its clock reading at its own
        # scenario's end. The FakeClock is frozen during the scenario, so
        # every action-written timestamp sits at this instant; bucketing
        # the mirror against anything later reads its writes as "past"
        # purely because the PG side's wall time moved on.
        ref_mem = await mem.now()
        # Re-anchor the PG side to its own scenario's start. The anchor
        # captured at side construction (the calibrate() call) predates the
        # memory scenario, whose wall time is time the PG side's
        # action-written timestamps never spanned - the memory side writes
        # its action timestamps at the frozen FakeClock instant no matter
        # how long its own scenario runs. Measuring the co-drive elapsed
        # from the stale anchor advanced the memory clock by the memory
        # scenario's own duration, so once a loaded runner stretched that
        # scenario past the 0.5 s bucket fence every memory action
        # timestamp read one bucket further into the past than its PG
        # counterpart ('now' -> 'past', a 10 s backoff reading 9) - the
        # mirror diverged on pure runner latency, not backend behavior
        # (the CI failure on test_diff_mark_failed_or_retry_arms). The
        # re-anchor also makes the sides' offset domains symmetric:
        # scenario time offsets (side.ts) now start where each side's own
        # scenario starts, exactly as the memory side's offsets start at
        # its frozen anchor.
        pg._t0 = await pg.now()
        await scenario(pg)
        # Co-drive the memory clock to the PG side's elapsed time. The
        # scenario's action-written timestamps (claims, cancels) anchor to
        # each side's own clock: PG's to the server clock, which advances
        # with real runner time, the memory's to the frozen FakeClock,
        # which does not. Bucketing both sides against their own now then
        # diverges on a loaded runner - a lifecycle field written at the
        # enqueue reads "now" on the frozen clock and "past" on the
        # advanced one, and a lease reads one second lower. This is the
        # harness's own drive-both-to-the-same-logical-time rule, applied
        # at snapshot: the memory clock advances by exactly the elapsed
        # the PG side experienced (measured from the re-anchored t0 -
        # its own scenario's start), so action-written fields bucket
        # identically and the rounding absorbs only sub-second residual.
        assert pg._t0 is not None  # pyright: ignore[reportPrivateUsage]  # Why: harness-owned anchor; the established same-module pattern.
        # The PG side's bucket reference: the server clock at its own
        # scenario's end, captured before the snapshot round trips (their
        # duration is runner latency, not scenario time).
        ref_pg = await pg.now()
        elapsed = ref_pg - pg._t0
        assert mem._clock is not None  # pyright: ignore[reportPrivateUsage]
        mem._clock.advance(elapsed)
        mem_obs = await mem.snapshot(ref=ref_mem)
        pg_obs = await pg.snapshot(ref=ref_pg)
        return mem_obs, pg_obs
    finally:
        await _close_pg_side(pg)


def assert_mirror(
    contract: str,
    mem: dict[str, Any],
    pg: dict[str, Any],
    *,
    mem_label: str = "InMemoryBackend (mirror)",
    pg_label: str = "PostgresBackend (contract source)",
) -> None:
    """Assert the two snapshots match, labeling each side in the failure text."""
    assert mem == pg, (
        "MIRROR DIVERGENCE - the two backends must produce identical "
        f"observables for identical inputs.\nContract: {contract}\n"
        f"{pg_label}: {pg}\n"
        f"{mem_label}: {mem}"
    )


# ── Smoke differential: the harness's green baseline ───────────────────


async def _smoke_scenario(side: DiffSide) -> None:
    await side.enqueue("j1", scheduled_in=-3.0, payload={"v": 1})
    await side.enqueue("j2", scheduled_in=-1.0, payload={"v": 2})
    dispatched = await side.dispatch("w1", ["default"], limit=5)
    side.record("dispatched", dispatched)
    retried_row = await side.mark_failed_or_retry("j1", "w1", retry_delay_s=10.0)
    side.record("retry_returned", side.token_of(retried_row.id))
    side.record("retry_status", retried_row.status)
    side.record("failed_j2", await side.mark_failed_or_retry("j2", "w1", retry_delay_s=None))


async def test_diff_harness_baseline_green(pg_dsn: str) -> None:
    """The harness's own baseline: enqueue -> dispatch -> retry/failed compares equal.

    (``mark_succeeded`` is deliberately absent here: its lock-bookkeeping
    divergence is pinned separately in ``tests/test_rt_diff_terminal.py``.)
    """
    mem, pg = await run_differential(_smoke_scenario, pg_dsn=pg_dsn)
    assert_mirror(
        "enqueue -> dispatch -> mark_failed_or_retry leaves identical statuses, "
        "attempt rows, and event trails on both backends",
        mem,
        pg,
    )
    assert pg["records"]["dispatched"] == ["j1", "j2"]
    assert pg["records"]["retry_status"] == "scheduled"
    assert pg["status_counts"] == {"scheduled": 1, "failed": 1}


# ── Bucket-fence regression: mid-scenario writes bucket 'now' on both sides ─


async def _fence_stretch_scenario(side: DiffSide) -> None:
    # The immediate enqueue stamps scheduled_at at each side's own now, and
    # the cancel request stamps cancel_requested_at mid-scenario; the forced
    # 0.75 s wall tail (sleep never wakes early) then puts both writes
    # beyond the 0.5 s fence from the PG side's scenario-end reference - the
    # loaded-runner shape the CI flake on
    # test_diff_sweep1_cancel_carveout_margin hit (its cancel request is
    # stamped two sweeps before the reference; only the bucket strings
    # differed). Offset-bearing writes keep the harness's documented rule:
    # the dispatch's 60 s lease goes last in the scenario, where the
    # reference is captured, so its rounded bucket stays exact.
    await side.enqueue("j1", scheduled_in=None)
    await side.write_cancel_request("j1", "fence-probe")
    await asyncio.sleep(0.75)
    await side.dispatch("w1", ["default"], limit=5)


async def test_diff_bucket_fence_absorbs_scenario_wall_time(pg_dsn: str) -> None:
    """A backend-stamped write beyond the fence from the reference still buckets 'now'.

    Deterministic repro of the loaded-runner flake: the mirror's frozen clock
    pins every write at its own scenario-end reference ('now') while PG's
    stamps carry the scenario's wall time and crossed the 0.5 s 'past' fence.
    The forced 0.75 s tail (sleep never wakes early) pins the fence rule:
    mid-scenario writes bucket identically on both engines, and every
    behavioral observable - status, cancel phase, event trail, attempt row -
    stays exact.
    """
    mem, pg = await run_differential(_fence_stretch_scenario, pg_dsn=pg_dsn)
    assert_mirror(
        "backend-stamped writes landing beyond the 0.5s fence from the "
        "reference (a loaded runner's wall-time stretch) bucket identically "
        "on both backends - 'now' on both, never 'past' on one and 'now' on "
        "the other - with every behavioral observable unaffected",
        mem,
        pg,
    )
    assert pg["jobs"]["j1"]["status"] == "cancelled"
    assert pg["jobs"]["j1"]["scheduled_at"] == "now"
    assert pg["jobs"]["j1"]["created_at"] == "now"


async def _reschedule_wall_tail_scenario(side: DiffSide) -> None:
    await side.enqueue("retried", scheduled_in=-30.0, stc_in=300.0, max_attempts=3)
    await side.enqueue("future", scheduled_in=300.0, stc_in=300.0, max_attempts=3)
    await side.dispatch("w1", ["default"], limit=1)
    await side.mark_failed_or_retry("retried", "w1", retry_delay_s=10.0)
    if side.kind == "pg":
        await asyncio.sleep(0.75)
    await side.mutate("retried", stc_in_s=-10.0)
    side.record("sweep", await side.sweep_deadline())


async def test_diff_scheduled_at_anchors_to_reschedule_write(pg_dsn: str) -> None:
    """A rescheduled row's scheduled_at keeps its exact delay bucket across
    subsequent scenario wall time (for example, a deadline sweep running after
    mark_failed_or_retry on a loaded runner), and enqueue-anchored future
    timestamps keep their offsets across the same tail."""
    mem, pg = await run_differential(_reschedule_wall_tail_scenario, pg_dsn=pg_dsn)
    assert_mirror(
        "scheduled_at and schedule_to_close measure from the write that "
        "stamped them, so wall time between a retry reschedule and snapshot "
        "does not round a 10s backoff down to 9 on Postgres",
        mem,
        pg,
    )
    assert pg["records"]["sweep"] == 1
    assert pg["jobs"]["retried"]["status"] == "failed"
    assert pg["jobs"]["retried"]["scheduled_at"] == 10
    assert pg["jobs"]["retried"]["schedule_to_close"] == "past"
    assert pg["jobs"]["future"]["scheduled_at"] == 300
    assert pg["jobs"]["future"]["schedule_to_close"] == 300


# ── Projection completeness: the differential's blind-spot guard ────────


async def test_job_observable_projects_every_jobrow_field() -> None:
    """The job projection is TOTAL: every ``JobRow`` field has a same-named key.

    The differential can only catch PG↔memory divergence in fields the
    projection serializes - a field added to ``JobRow`` but never projected
    here is a silent blind spot. The field list derives
    from the dataclass itself - one source of truth - so adding a
    ``JobRow`` field without projecting it fails this test. The planted
    row carries non-default values for the then-unprojected fields
    so their serialization is exercised, not just their key presence.
    """
    side = _memory_side(())
    memory = side.backend
    assert isinstance(memory, InMemoryBackend)
    fanout_parent = new_job_id()
    planted = replace(
        make_job_row(status="pending"),
        actor="obs_actor",
        queue="obs_queue",
        fairness_key="fk",
        payload={"k": 7},
        payload_schema_ver=2,
        start_to_close=timedelta(seconds=31),
        heartbeat_timeout=timedelta(seconds=6),
        error_traceback="tb",
        progress_state={"step": 2},
        progress_seq=3,
        idempotency_scope="scope",
        trace_id="trace",
        span_id="span",
        tags=("t1", "t2"),
        retry_base=timedelta(seconds=17),
        retry_cap=timedelta(seconds=915),
        retry_backoff="linear",
        retry_jitter=0.5,
        interrupt_count=4,
        claim_epoch=7,
        assignment_routed=True,
        archived=True,
        queue_override="obs_override",
        # Non-default values prove value fidelity, not just key presence.
        parent_id=fanout_parent,
    )
    memory._jobs[JobId(planted.id)] = planted  # pyright: ignore[reportPrivateUsage]  # Why: test-only private seeding, the established same-module pattern (DiffSide.plant).
    side.register_job_id("j1", JobId(planted.id))

    obs = await side._job_observable(  # pyright: ignore[reportPrivateUsage]  # Why: the self-test inspects the harness's own projection directly.
        JobId(planted.id),
        await side.now(),
        side._t0,  # pyright: ignore[reportPrivateUsage]  # Why: harness-owned anchor, the same reference snapshot() buckets against.
    )

    missing = {f.name for f in fields(JobRow)} - set(obs)
    assert not missing, (
        f"JobRow fields missing from the differential projection: {sorted(missing)} - "
        "a field the projection cannot serialize is a PG↔memory divergence the "
        "harness can never catch"
    )
    # Value fidelity for the fields the projection gained last: durations
    # project to seconds, the identity to the scenario token.
    assert obs["id"] == "j1"
    assert obs["retry_base"] == 17.0
    assert obs["retry_cap"] == 915.0
    assert obs["retry_backoff"] == "linear"
    assert obs["retry_jitter"] == 0.5
    assert obs["interrupt_count"] == 4
    assert obs["claim_epoch"] == 7
    assert obs["assignment_routed"] is True
    assert obs["queue_override"] == "obs_override"
    assert obs["parent_id"] == fanout_parent
    assert obs["claimed_routing_queue"] is None


def test_bucket_ms_absorbs_in_span_runner_latency_and_preserves_planted_durations() -> None:
    """Attempt durations that span only scenario wall time normalize to 0, while
    planted historical durations and out-of-span values keep their rounded seconds."""
    span_start = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    assert _bucket_ms(None, started_at=span_start, span_start=span_start, span_ms=2000) is None
    # A 1.8s attempt started inside a 2.0s scenario wall span is runner latency.
    assert (
        _bucket_ms(
            1800,
            started_at=span_start + timedelta(milliseconds=100),
            span_start=span_start,
            span_ms=2000,
        )
        == 0
    )
    # A planted attempt started 60s before the scenario keeps its 60s duration.
    assert (
        _bucket_ms(
            60_000,
            started_at=span_start - timedelta(seconds=60),
            span_start=span_start,
            span_ms=2000,
        )
        == 60
    )
    # An attempt started inside a 200ms scenario whose duration_ms is 5000ms
    # exceeds span_ms + 500ms slack and is NOT absorbed.
    assert (
        _bucket_ms(
            5000,
            started_at=span_start,
            span_start=span_start,
            span_ms=200,
        )
        == 5
    )


def test_anchored_bucket_rejects_stamp_outside_expected_delay_window() -> None:
    """A stamp past either edge of the expected-delay window falls back to the measured bucket."""
    start = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    anchor = _ScheduledAnchor(start, start, expected_delay_s=5.0)

    assert _anchored_bucket(start + timedelta(seconds=6.1), anchor) == 6
    assert _anchored_bucket(start + timedelta(seconds=3.9), anchor) == 4


class _DelayedReclaimEventBackend(InMemoryBackend):
    """InMemoryBackend whose reclaim event lands after a wall gap from the UPDATE.

    Mirrors PostgresBackend.reclaim_expired_locks executing the reclaim UPDATE
    and the job_events INSERT in separate statements: under runner load the
    clock advances between them, so occurred_at trails the UPDATE instant that
    stamped scheduled_at.
    """

    def __init__(
        self,
        *,
        pre_update_lag: timedelta = timedelta(0),
        event_lag: timedelta,
        clock: FakeClock,
        cancellation_grace_period: timedelta,
        cleanup_grace_period: timedelta,
    ) -> None:
        super().__init__(
            clock=clock,
            cancellation_grace_period=cancellation_grace_period,
            cleanup_grace_period=cleanup_grace_period,
        )
        self._pre_update_lag = pre_update_lag
        self._event_lag = event_lag

    async def reclaim_expired_locks(
        self,
        cancel_grace: timedelta,
        cleanup_grace: timedelta,
        *,
        batch_size: int = 100,
    ) -> int:
        assert isinstance(self._clock, FakeClock)
        if self._pre_update_lag:
            self._clock.advance(self._pre_update_lag)
        before_count = len(self._events)
        count = await super().reclaim_expired_locks(
            cancel_grace, cleanup_grace, batch_size=batch_size
        )
        if count > 0 and self._event_lag:
            self._clock.advance(self._event_lag)
            event_ts = self._clock.now()
            for idx in range(before_count, len(self._events)):
                self._events[idx] = replace(self._events[idx], occurred_at=event_ts)
        return count


@pytest.mark.parametrize(
    ("pre_update_lag_s", "event_lag_s", "unclaimed_row"),
    [
        (0.0, 0.75, False),
        (0.6, 0.6, False),
        (0.0, 1.25, False),
        (0.0, 1.25, True),
    ],
    ids=[
        "post_update_event_gap",
        "symmetric_pre_and_post_update_gap",
        "extended_post_update_event_gap",
        "unclaimed_row_post_update_event_gap",
    ],
)
async def test_sweep_reclaim_anchors_scheduled_at_across_event_write_gap(
    pre_update_lag_s: float,
    event_lag_s: float,
    unclaimed_row: bool,
) -> None:
    """Reclaim projection keeps the 5s backoff bucket when the event INSERT lags the UPDATE."""

    async def _reclaim_retry_scenario(side: DiffSide) -> None:
        enqueued = await side.enqueue("retry", scheduled_in=-30.0, max_attempts=3, retry_jitter=0.0)
        await side.dispatch("wholder", ["default"], limit=1)
        if unclaimed_row:
            # The claim-loss reconcile refunds the attempt and clears
            # started_at; the later reclaim re-pends without writing an attempt.
            memory = side.backend
            assert isinstance(memory, InMemoryBackend)
            row = memory._jobs[enqueued.id]  # pyright: ignore[reportPrivateUsage]  # Why: seed the documented claim-refund shape at the twin's storage boundary.
            memory._jobs[enqueued.id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: same storage-boundary seeding.
                row, started_at=None, attempt=max(row.attempt - 1, 0)
            )
        await side.mutate("retry", lock_expired_ago_s=10.0)
        side.record("reclaimed", await side.sweep_reclaim())

    delayed_backend = _DelayedReclaimEventBackend(
        pre_update_lag=timedelta(seconds=pre_update_lag_s),
        event_lag=timedelta(seconds=event_lag_s),
        clock=FakeClock(_MEM_START),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )
    baseline_obs, delayed_obs = await _memory_write_latency_observables(
        _reclaim_retry_scenario, delayed_backend
    )

    assert delayed_obs["jobs"]["retry"]["scheduled_at"] == 5
    assert_mirror(
        "reclaim scheduled_at projection must remain 5s even when a wall gap separates "
        "the reclaim UPDATE from the subsequent job_events INSERT",
        baseline_obs,
        delayed_obs,
        mem_label="baseline InMemoryBackend",
        pg_label="delayed InMemoryBackend",
    )


class _DelayedRetryWriteBackend(InMemoryBackend):
    """InMemoryBackend whose retry_job write lands after a wall gap from the job's last event.

    Mirrors PostgresBackend.retry_job: the write stamps scheduled_at and
    writes no job_events row, so under runner load the clock advances
    between the job's last event stamp and the retry UPDATE - the gap the
    frozen mirror never shows.
    """

    def __init__(
        self,
        *,
        pre_write_lag: timedelta = timedelta(0),
        post_write_lag: timedelta = timedelta(0),
        clock: FakeClock,
        cancellation_grace_period: timedelta,
        cleanup_grace_period: timedelta,
    ) -> None:
        super().__init__(
            clock=clock,
            cancellation_grace_period=cancellation_grace_period,
            cleanup_grace_period=cleanup_grace_period,
        )
        self._pre_write_lag = pre_write_lag
        self._post_write_lag = post_write_lag

    async def retry_job(self, job_id: JobId) -> bool:
        assert isinstance(self._clock, FakeClock)
        if self._pre_write_lag:
            self._clock.advance(self._pre_write_lag)
        ok = await super().retry_job(job_id)
        if ok and self._post_write_lag:
            self._clock.advance(self._post_write_lag)
        return ok


@pytest.mark.parametrize(
    ("pre_write_lag_s", "post_write_lag_s"),
    [
        (0.75, 0.0),
        (0.6, 0.6),
        (1.25, 0.0),
        (0.0, 1.25),
    ],
    ids=[
        "last_event_to_write_gap",
        "symmetric_pre_and_post_write_gap",
        "extended_pre_write_gap",
        "extended_post_write_gap",
    ],
)
async def test_retry_job_anchors_scheduled_at_across_stale_event_gap(
    pre_write_lag_s: float,
    post_write_lag_s: float,
) -> None:
    """retry_job's projection keeps the 'now' bucket when the write lags the job's last event."""

    async def _retry_now_scenario(side: DiffSide) -> None:
        await side.enqueue("failed", scheduled_in=-1.0, max_attempts=1)
        await side.dispatch("wholder", ["default"], limit=1)
        await side.mark_failed_or_retry("failed", "wholder", retry_delay_s=None)
        side.record("retried", await side.retry_job("failed"))

    delayed_backend = _DelayedRetryWriteBackend(
        pre_write_lag=timedelta(seconds=pre_write_lag_s),
        post_write_lag=timedelta(seconds=post_write_lag_s),
        clock=FakeClock(_MEM_START),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )
    baseline_obs, delayed_obs = await _memory_write_latency_observables(
        _retry_now_scenario, delayed_backend
    )

    assert delayed_obs["jobs"]["failed"]["scheduled_at"] == "now"
    assert_mirror(
        "retry_job scheduled_at projection must stay 'now' even when a wall gap "
        "separates the retry UPDATE from the job's last event stamp",
        baseline_obs,
        delayed_obs,
        mem_label="baseline InMemoryBackend",
        pg_label="delayed InMemoryBackend",
    )


class _DelayedDeferralWriteBackend(_DelayedRetryWriteBackend):
    """InMemoryBackend with runner latency around non-consuming deferral writes."""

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
        assert isinstance(self._clock, FakeClock)
        if self._pre_write_lag:
            self._clock.advance(self._pre_write_lag)
        result = await super().mark_snoozed(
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
        if result == "scheduled" and self._post_write_lag:
            self._clock.advance(self._post_write_lag)
        return result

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
        assert isinstance(self._clock, FakeClock)
        if self._pre_write_lag:
            self._clock.advance(self._pre_write_lag)
        result = await super().mark_retry_after(
            job_id,
            worker_id,
            delay,
            consume_budget=consume_budget,
            progress_seq=progress_seq,
            progress_state=progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )
        if result == "scheduled" and self._post_write_lag:
            self._clock.advance(self._post_write_lag)
        return result


@pytest.mark.parametrize("deferral", ["snooze", "retry_after"])
async def test_non_consuming_deferral_anchors_scheduled_at_across_post_write_gap(
    deferral: str,
) -> None:
    """A non-consuming deferral keeps its 10s bucket when its call returns after the write."""

    async def _deferral_scenario(side: DiffSide) -> None:
        await side.enqueue("deferred", scheduled_in=-1.0, max_attempts=3)
        await side.dispatch("wholder", ["default"], limit=1)
        if deferral == "snooze":
            result = await side.mark_snoozed("deferred", "wholder", 10.0)
        else:
            result = await side.mark_retry_after("deferred", "wholder", 10.0, consume_budget=False)
        side.record("deferred", result)

    delayed_backend = _DelayedDeferralWriteBackend(
        post_write_lag=timedelta(seconds=1.25),
        clock=FakeClock(_MEM_START),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )
    baseline_obs, delayed_obs = await _memory_write_latency_observables(
        _deferral_scenario, delayed_backend
    )

    assert delayed_obs["jobs"]["deferred"]["scheduled_at"] == 10
    assert_mirror(
        "non-consuming deferral projection must keep its delay when the call returns "
        "after the scheduled_at write",
        baseline_obs,
        delayed_obs,
        mem_label="baseline InMemoryBackend",
        pg_label="delayed InMemoryBackend",
    )
