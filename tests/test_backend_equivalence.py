"""Equivalence harness - parametrised tests via ``backend_pair``.

Asserts both backends produce the same final state for the same scenario.
Both InMemoryBackend and PostgresBackend (via testcontainers) are exercised
through the ``backend_pair`` fixture which parametrises over ``["memory",
"pg"]``.
"""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
import pytest_asyncio

from taskq._ids import new_job_id, new_uuid
from taskq.backend import (
    AttemptOutcome,
    AttemptRow,
    Backend,
    EnqueueArgs,
    JobFilter,
    JobRow,
)
from taskq.backend._cancel_bulk import _cancel_where
from taskq.backend._protocol import (
    BatchRow,
    ErrorInfo,
    EventRow,
    IdentityKey,
    JobId,
    JobSortField,
    JobStatus,
)
from taskq.backend._reads import _list_jobs
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.constants import MIN_DEFERRAL_INTERVAL
from taskq.exceptions import (
    BatchIdExistsError,
    BatchMaxPendingExceededError,
    DuplicateIdempotencyKeyError,
    MaxPendingExceededError,
)
from taskq.testing.in_memory import InMemoryBackend, encode_cursor

# The harness exercises PG via backend_pair; PG branch must be opt-in.
pytestmark = pytest.mark.integration

# ── Helpers ────────────────────────────────────────────────────────────

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LOCK_LEASE = timedelta(seconds=60)

_ACTORS = ["actor_a", "actor_b", "actor_c"]
_QUEUES = ["default", "high", "low"]


def _now_for(backend: Backend) -> datetime:
    """Return the current time for the backend's clock.

    InMemoryBackend uses a FakeClock starting at ``_START``;
    PostgresBackend's server-side ``clock_timestamp()`` is approximated
    by ``datetime.now(UTC)`` (the Python client clock).
    """
    if isinstance(backend, InMemoryBackend):
        return backend._clock.now()  # type: ignore[reportPrivateUsage] # Why: equivalence test helper; _clock is the canonical time source for InMemoryBackend
    return datetime.now(UTC)


async def _ensure_worker(backend: Backend) -> UUID:
    """Return a worker_id that exists in the ``workers`` table.

    InMemoryBackend: returns the internal ``_worker_id``.
    PostgresBackend: inserts a row into ``\"{schema}\".workers`` and returns it.
    """
    if isinstance(backend, InMemoryBackend):
        return backend._worker_id  # type: ignore[reportPrivateUsage] # Why: equivalence test helper; _worker_id is the canonical worker identity for InMemoryBackend
    import asyncpg

    schema: str = backend._schema_name  # type: ignore[reportPrivateUsage] # Why: PG-path helper mirrors existing _pg_enqueue_dispatch pattern
    pool: asyncpg.Pool = backend._worker_pool  # type: ignore[reportPrivateUsage] # Why: same pattern
    worker_id = new_uuid()
    async with pool.acquire() as conn:  # type: ignore[reportUnknownVariableType] # Why: asyncpg stubs yield PoolConnectionProxy | Unknown
        await conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) VALUES ($1, $2, $3, $4)',
            worker_id,
            "test-host",
            12345,
            ["default"],
        )
    return worker_id


async def _force_job_state(backend: Backend, job_id: JobId, **overrides: object) -> None:
    """Force job row fields, bypassing normal state-machine transitions.

    InMemoryBackend: uses ``dataclasses.replace`` on ``_jobs[job_id]``.
    PostgresBackend: direct ``UPDATE \"{schema}\".jobs SET … WHERE id = $1``.
    Handles the ``status`` enum column with an explicit PG cast.
    """
    if isinstance(backend, InMemoryBackend):
        row = backend._jobs[job_id]  # type: ignore[reportPrivateUsage] # Why: equivalence test helper; _jobs is the canonical store for InMemoryBackend
        backend._jobs[job_id] = replace(row, **overrides)  # type: ignore[reportPrivateUsage] # Why: same
        return
    import asyncpg

    schema: str = backend._schema_name  # type: ignore[reportPrivateUsage] # Why: PG-path helper mirrors existing _pg_enqueue_dispatch pattern
    pool: asyncpg.Pool = backend._worker_pool  # type: ignore[reportPrivateUsage] # Why: same pattern
    sets: list[str] = []
    vals: list[object] = []
    for i, (k, v) in enumerate(overrides.items()):
        param_idx = i + 2
        if k == "status":
            # ``status`` is a PG enum (\"{schema}\".job_status); needs explicit cast.
            sets.append(f'{k} = ${param_idx}::"{schema}".job_status')
        else:
            sets.append(f"{k} = ${param_idx}")
        vals.append(v)
    sql_sets = ", ".join(sets)
    async with pool.acquire() as conn:  # type: ignore[reportUnknownVariableType] # Why: asyncpg stubs
        await conn.execute(
            f'UPDATE "{schema}".jobs SET {sql_sets} WHERE id = $1',
            job_id,
            *vals,
        )


async def _advance_and_promote(backend: Backend, target_time: datetime) -> int:
    """Advance to *target_time* and promote scheduled jobs to pending.

    InMemoryBackend: advances the FakeClock and calls ``scheduled_to_pending``
    (the backend's injected clock is the arbiter - the same contract PG
    implements with its server clock).
    PostgresBackend: forces all scheduled jobs' ``scheduled_at`` to the past
    (so server-side ``clock_timestamp()`` will find them eligible) and
    calls ``scheduled_to_pending``.
    """
    if isinstance(backend, InMemoryBackend):
        backend.advance_clock_to(target_time)
        return await backend.scheduled_to_pending()
    # PG: server-side clock_timestamp() controls promotion; force
    # scheduled_at to the past so the sweep promotes the job.
    import asyncpg

    schema: str = backend._schema_name  # type: ignore[reportPrivateUsage] # Why: PG-path helper
    pool: asyncpg.Pool = backend._worker_pool  # type: ignore[reportPrivateUsage] # Why: same pattern
    async with pool.acquire() as conn:  # type: ignore[reportUnknownVariableType] # Why: asyncpg stubs
        # 5s margin, not 1s: the application process and the PG server keep
        # separate clocks that can diverge by whole seconds (vm pause/resume
        # and ntp drift are common causes; see tests/conftest.py's startup
        # clock-divergence check), so the job must be pushed firmly into
        # the server clock's past for the sweep's server-side
        # `scheduled_at <= clock_timestamp()` predicate to pick it up.
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET scheduled_at = now() - interval '5 seconds' "
            f"WHERE status = 'scheduled'"
        )
    return await backend.scheduled_to_pending()


async def _get_events(backend: Backend, job_id: JobId) -> list[EventRow]:
    """Get events for a job across both backends.

    InMemoryBackend.get_events and PostgresBackend.get_events are both
    async. This helper awaits correctly for both.
    """
    return await backend.get_events(job_id)


def _worker_id_of(backend: Backend) -> UUID:
    return backend._worker_id  # type: ignore[reportPrivateUsage] # Why: equivalence tests are owned helpers; _worker_id is the canonical worker identity for InMemoryBackend dispatch


async def _enqueue_dispatch(
    backend: Backend,
    *,
    actor: str = "actor_a",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: str = "transient",
    schedule_to_close: datetime | None = None,
    priority: int = 0,
) -> tuple[JobId, UUID]:
    """Enqueue a job and dispatch it, returning (job_id, worker_id)."""
    job_id = new_job_id()
    await backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor=actor,
            queue=queue,
            payload={"key": "value"},
            max_attempts=max_attempts,
            retry_kind=retry_kind,  # type: ignore[arg-type] # Why: retry_kind is str param from callers; validated as RetryKind at runtime by the backend.
            scheduled_at=_START,
            schedule_to_close=schedule_to_close,
            priority=priority,
        )
    )
    worker_id = _worker_id_of(backend)
    dispatched = await backend.dispatch_batch(
        worker_id=worker_id,
        queues=[queue],
        limit=1,
        lock_lease=_LOCK_LEASE,
    )
    assert len(dispatched) == 1
    return job_id, worker_id


def _assert_job_row(
    row: JobRow,
    *,
    status: str,
    attempt: int | None = None,
    error_class: str | None = None,
    error_message: str | None = None,
    locked: bool = False,
    last_heartbeat_at_none: bool = False,
) -> None:
    assert row.status == status
    if attempt is not None:
        assert row.attempt == attempt
    if error_class is not None:
        assert row.error_class == error_class
    if error_message is not None:
        assert row.error_message == error_message
    if not locked:
        assert row.locked_by_worker is None
        assert row.lock_expires_at is None
    if last_heartbeat_at_none:
        assert row.last_heartbeat_at is None


def _assert_attempt_row(
    attempts: list[AttemptRow],
    index: int,
    *,
    outcome: AttemptOutcome,
    error_class: str | None = None,
    error_message: str | None = None,
) -> None:
    assert attempts[index].outcome == outcome
    if error_class is not None:
        assert attempts[index].error_class == error_class
    if error_message is not None:
        assert attempts[index].error_message == error_message


def _assert_state_change_event(
    events: list[EventRow],
    from_state: str,
    to_state: str,
    error_class: str | None = None,
) -> None:
    state_changes = [e for e in events if e.kind == "state_change"]
    matching = [
        e
        for e in state_changes
        if e.detail.get("from_state") == from_state and e.detail.get("to_state") == to_state
    ]
    assert len(matching) >= 1, f"no state_change {from_state}→{to_state} found"
    if error_class is not None:
        assert matching[0].detail.get("error_class") == error_class


def _assert_no_snooze_event_row(events: list[EventRow]) -> None:
    """A non-terminal snooze/denial writes no event row: the row's status
    transition is real, but its durable record is the row's counters -
    the only state_change events belong to terminal exits and the
    sweep/cancel audit entries."""
    state_changes = [e for e in events if e.kind == "state_change"]
    assert not any(
        e.detail.get("from_state") == "running" and e.detail.get("to_state") == "scheduled"
        for e in state_changes
    ), "a non-terminal snooze/denial wrote a running→scheduled event row"


async def _set_actor_cap(
    backend: Backend,
    *,
    actor: str,
    max_concurrent: int | None = None,
    queue: str = "default",
) -> None:
    """Configure actor cap consistently across backends.

    InMemoryBackend: uses ``register_actor_config``.
    PostgresBackend: inserts directly into ``\"{schema}\".actor_config`` via
    ``dispatcher_pool``.
    """
    if isinstance(backend, InMemoryBackend):
        backend.register_actor_config(actor=actor, max_concurrent=max_concurrent, queue=queue)
        return

    import asyncpg

    schema: str = backend._schema_name  # type: ignore[reportPrivateUsage] # Why: PG-path helper mirrors existing _pg_enqueue_dispatch pattern
    pool: asyncpg.Pool | None = backend._dispatcher_pool  # type: ignore[reportPrivateUsage] # Why: same pattern
    assert pool is not None, "dispatcher_pool required for PG actor_config insert"
    async with pool.acquire() as conn:  # type: ignore[reportUnknownVariableType] # Why: asyncpg stubs yield PoolConnectionProxy | Unknown
        await conn.execute(
            f"""INSERT INTO \"{schema}\".actor_config (actor, max_concurrent, queue, metadata)
                VALUES ($1, $2, $3, '{{}}'::jsonb)
                ON CONFLICT (actor) DO UPDATE SET max_concurrent = $2, queue = $3""",
            actor,
            max_concurrent,
            queue,
        )


# ── mass enqueue determinism ────────────────────────────────────


async def test_mass_enqueue_sort_order(backend_pair: Backend) -> None:
    """enqueue 50 jobs with unique priorities into the backend.
    Call dispatch_batch(limit=10). Assert SELECTION parity: each actor's
    dispatched rows are that actor's highest-priority pending rows, taken
    in (priority DESC, scheduled_at) rank order.

    Uses unique priorities (shuffled 0-49) so the dispatch sort key
    ``(priority DESC, scheduled_at)`` is unambiguous - PG dispatch SQL
    sorts by priority DESC, scheduled_at without an id tie-breaker,
    while InMemory adds id. With unique priorities both agree.

    The assertion is on the admitted SET, not the emitted sequence: the
    claim is one terminal ``UPDATE ... RETURNING`` whose emission order
    carries no row-order guarantee (the backend semantic-parity registry's
    standing doctrine - the ORDER BY inside the CTE governs which rows
    the LIMIT admits, not the order they are emitted), so an earlier
    version's within-actor sequence assert held only while the terminal
    plan happened to emit in rank order. Expression statistics
    (migration 01.00.22_01) legitimately re-price that toy-scale plan -
    estimates are what the migration exists to make honest - which flips
    the emission order at this scale while the admitted set, the limit
    semantics and the rank order the CTE computes stay identical.
    """
    import random

    priorities = list(range(50))
    rng = random.Random(42)  # noqa: S311
    rng.shuffle(priorities)
    ids = [new_job_id() for _ in range(50)]

    # Enqueue all 50 with identical scheduled_at (all become pending)
    for i, (jid, pri) in enumerate(zip(ids, priorities, strict=True)):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor=_ACTORS[i % len(_ACTORS)],
                queue=_QUEUES[i % len(_QUEUES)],
                payload={"i": i},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=pri,
            )
        )

    # Ensure actor_config rows exist for all actors (required by per_actor_capacity CTE)
    for actor in _ACTORS:
        await _set_actor_cap(backend_pair, actor=actor)  # uncapped

    # Dispatch batch of 10 (use explicit queues - PG requires non-empty
    # queue list; InMemory treats empty as "all").
    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid,
        queues=_QUEUES,
        limit=10,
        lock_lease=_LOCK_LEASE,
    )

    assert len(dispatched) == 10
    dispatched_ids = [row.id for row in dispatched]

    for did in dispatched_ids:
        assert did in ids, f"Dispatched unknown job id {did}"

    # Invariant: each actor's dispatched rows are its top-k pending rows
    # in (priority desc, scheduled_at) order - the strict-FIFO rank the
    # claim CTE computes, independent of the terminal UPDATE's emission
    # order.
    id_to_pri = {ids[i]: priorities[i] for i in range(50)}
    id_to_actor = {ids[i]: _ACTORS[i % len(_ACTORS)] for i in range(50)}
    per_actor_pending: dict[str, list[int]] = {}
    for i in range(50):
        per_actor_pending.setdefault(_ACTORS[i % len(_ACTORS)], []).append(priorities[i])
    per_actor_dispatched: dict[str, list[int]] = {}
    for did in dispatched_ids:
        actor = id_to_actor[did]
        per_actor_dispatched.setdefault(actor, []).append(id_to_pri[did])
    for actor, pris in per_actor_dispatched.items():
        expected = sorted(per_actor_pending[actor], reverse=True)[: len(pris)]
        assert sorted(pris, reverse=True) == expected, (
            f"Actor {actor}: dispatched priorities {pris} are not its top "
            f"{len(pris)} pending rows {expected} in DESC order"
        )


# ── batch cap partition parity ──────────────────────────────────


async def test_enqueue_batch_partitions_cap_admission_per_actor(backend_pair: Backend) -> None:
    """A mixed-actor batch where one actor is over its cap: the healthy
    actors' items are admitted, the capped actor's items are refused with
    attribution (actor, item indices, counts, admitted count), and the
    typed refusal raises after the admitted rows are stored - identical
    caller-visible state on both backends (backend parity doctrine)."""
    healthy = "cap_part_healthy"
    capped = "cap_part_capped"

    def _args(actor: str, cap: int | None = None) -> EnqueueArgs:
        return EnqueueArgs(
            id=new_job_id(),
            actor=actor,
            queue="default",
            payload={"value": 1},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            priority=0,
            max_pending=cap,
        )

    # Seed: one stored pending row fills the capped actor's single slot.
    await backend_pair.enqueue(_args(capped, cap=1))
    args_list = [
        _args(healthy),
        _args(capped, cap=1),
        _args(healthy),
        _args(capped, cap=1),
        _args(healthy),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend_pair.enqueue_batch(args_list)

    err = exc_info.value
    assert [r.actor for r in err.refusals] == [capped]
    assert err.refusals[0].current_count == 1
    assert err.refusals[0].max_pending == 1
    assert err.refused_indices == {capped: [1, 3]}
    assert err.admitted_count == 3

    # The healthy actor's three items were admitted; the capped actor
    # gained nothing past its single stored slot.
    counts = await backend_pair.count_pending_jobs([healthy, capped])
    assert counts == {healthy: 3, capped: 1}


async def test_enqueue_batch_fast_partitions_cap_admission_per_actor(
    backend_pair: Backend,
) -> None:
    """COPY-tier parity with the batch tier's partition: a
    mixed-actor ``enqueue_batch_fast`` refuses the over-cap actor's items
    and writes everyone else's - the same refusal shape (per-actor
    indices, admitted count, stored counts) on both backends. Previously
    the mixed-actor partition was pinned only on the in-memory mirror,
    plus a single-actor PG test."""
    healthy = "cap_fast_healthy"
    capped = "cap_fast_capped"

    def _args(actor: str, cap: int | None = None) -> EnqueueArgs:
        return EnqueueArgs(
            id=new_job_id(),
            actor=actor,
            queue="default",
            payload={"value": 1},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            priority=0,
            max_pending=cap,
        )

    # Seed: one stored pending row fills the capped actor's single slot.
    await backend_pair.enqueue(_args(capped, cap=1))
    args_list = [
        _args(healthy),
        _args(capped, cap=1),
        _args(healthy),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend_pair.enqueue_batch_fast(args_list)

    err = exc_info.value
    assert err.refused_indices == {capped: [1]}
    assert err.admitted_count == 2
    # The healthy actor's two items were written by the COPY; the capped
    # actor gained nothing past its single stored slot.
    counts = await backend_pair.count_pending_jobs([healthy, capped])
    assert counts == {healthy: 2, capped: 1}


# ── atomic batch write-order parity ─────────────────────────────


def _atomic_args(
    actor: str,
    *,
    value: int = 1,
    max_pending: int | None = None,
    idempotency_key: str | None = None,
) -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue="default",
        payload={"value": value},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        priority=0,
        max_pending=max_pending,
        idempotency_key=idempotency_key,
    )


def _atomic_batch_row(
    batch_id: UUID,
    *,
    expected_size: int,
    failure_threshold: int | None = None,
    finalizer_job_id: UUID | None = None,
) -> BatchRow:
    return BatchRow(
        id=batch_id,
        queue="default",
        status="active",
        expected_size=expected_size,
        consecutive_failures=0,
        failure_threshold=failure_threshold,
        finalizer_job_id=finalizer_job_id,
        originating_actor=None,
        created_at=_START,
        completed_at=None,
        metadata={},
    )


async def test_atomic_sized_batch_write_order_and_duplicate_rollback(
    backend_pair: Backend,
) -> None:
    """The sized atomic plan is identical on both backends: finalizer ->
    batch row -> members, ``batch_id`` stamped on members only, return shape
    ``[*members, finalizer]``. A duplicate ``batch_id`` raises
    ``BatchIdExistsError`` and leaves the pre-existing batch and its members
    untouched."""
    member = "atomic_eq_sized_member"
    finalizer = "atomic_eq_sized_finalizer"
    batch_id = new_uuid()
    finalizer_args = _atomic_args(finalizer, value=99)

    rows = await backend_pair.enqueue_batch_atomic(
        [_atomic_args(member, value=1)],
        batch_id=batch_id,
        batch_row=_atomic_batch_row(batch_id, expected_size=1, failure_threshold=2),
        finalizer_args=finalizer_args,
    )

    assert [row.actor for row in rows] == [member, finalizer], (
        "the return shape is [*members, finalizer] on both backends"
    )
    assert rows[0].metadata.get("batch_id") == str(batch_id)
    assert "batch_id" not in rows[1].metadata, "the finalizer is never stamped"
    row = await backend_pair.get_batch(batch_id)
    assert row is not None
    assert row.expected_size == 1
    assert row.finalizer_job_id == finalizer_args.id

    # Retrying the id refuses before the second call writes anything.
    with pytest.raises(BatchIdExistsError):
        await backend_pair.enqueue_batch_atomic(
            [_atomic_args(member, value=2), _atomic_args(member, value=3)],
            batch_id=batch_id,
            batch_row=_atomic_batch_row(batch_id, expected_size=2, failure_threshold=2),
            finalizer_args=_atomic_args(finalizer, value=98),
        )

    assert await backend_pair.count_pending_jobs([member, finalizer]) == {
        member: 1,
        finalizer: 1,
    }, "the rolled-back retry must leave no finalizer or member rows"
    row = await backend_pair.get_batch(batch_id)
    assert row is not None and row.expected_size == 1, (
        "the pre-existing batches row must survive the refused retry"
    )


async def test_atomic_streaming_batch_computes_size_and_refuses_terminal_id(
    backend_pair: Backend,
) -> None:
    """The streaming plan (``expected_size=0`` sentinel) drains members in
    chunks, writes the finalizer last, then the batch row with the real
    count. A pre-existing TERMINAL batch id refuses the call and rolls back
    every chunk and the finalizer on both backends."""
    member = "atomic_eq_stream_member"
    finalizer = "atomic_eq_stream_finalizer"

    # A completed (terminal) batch row for the reused id: no members, so
    # complete_batch marks it complete.
    existing_id = new_uuid()
    await backend_pair.create_batch(existing_id, "default", 0, None, None, None)
    await backend_pair.complete_batch(existing_id)
    existing = await backend_pair.get_batch(existing_id)
    assert existing is not None and existing.status == "complete"

    items = [_atomic_args(member, value=i) for i in range(5)]
    finalizer_args = _atomic_args(finalizer, value=99)
    with pytest.raises(BatchIdExistsError):
        await backend_pair.enqueue_batch_atomic(
            iter(items),
            batch_id=existing_id,
            batch_row=_atomic_batch_row(existing_id, expected_size=0),
            finalizer_args=finalizer_args,
            chunk_size=2,
        )

    leaked = await backend_pair.count_pending_jobs([member, finalizer])
    assert leaked.get(member, 0) == 0 and leaked.get(finalizer, 0) == 0, (
        "a terminal batch id must roll back every streamed chunk and the finalizer"
    )

    # The happy path: the same streaming plan writes the real computed size.
    batch_id = new_uuid()
    rows = await backend_pair.enqueue_batch_atomic(
        iter([_atomic_args(member, value=i) for i in range(5)]),
        batch_id=batch_id,
        batch_row=_atomic_batch_row(batch_id, expected_size=0),
        finalizer_args=finalizer_args,
        chunk_size=2,
    )
    assert [row.actor for row in rows] == [member] * 5 + [finalizer]
    row = await backend_pair.get_batch(batch_id)
    assert row is not None
    assert row.expected_size == 5, "the streaming arm computes the real member count"
    assert row.finalizer_job_id == finalizer_args.id


@pytest.mark.parametrize("streaming", [False, True], ids=["sized", "streaming"])
async def test_atomic_finalizer_idempotency_links_the_existing_row(
    backend_pair: Backend, streaming: bool
) -> None:
    """The batch row's ``finalizer_job_id`` names the row the finalizer INSERT
    actually returned on both backends: an idempotency collision links the
    stored holder, and the stored row is not retro-stamped with
    ``batch_id``."""
    member = "atomic_eq_idem_member"
    holder_actor = "atomic_eq_idem_finalizer"
    holder = await backend_pair.enqueue(
        _atomic_args(holder_actor, value=7, idempotency_key="atomic-eq-fin-key")
    )
    batch_id = new_uuid()
    finalizer_args = _atomic_args(holder_actor, value=8, idempotency_key="atomic-eq-fin-key")

    rows = await backend_pair.enqueue_batch_atomic(
        iter([_atomic_args(member, value=1)]),
        batch_id=batch_id,
        batch_row=_atomic_batch_row(batch_id, expected_size=0 if streaming else 1),
        finalizer_args=finalizer_args,
        chunk_size=1,
    )

    assert rows[-1].id == holder.id, "the finalizer handle carries the stored holder id"
    row = await backend_pair.get_batch(batch_id)
    assert row is not None
    assert row.finalizer_job_id == holder.id, (
        "the batch row must link the row that actually landed, not the "
        "never-inserted finalizer args id"
    )
    stored = await backend_pair.get(holder.id)
    assert stored is not None
    assert "batch_id" not in stored.metadata, (
        "the collided holder must not be retro-stamped with batch_id"
    )


async def test_atomic_cap_refusal_rolls_back_members_and_finalizer(
    backend_pair: Backend,
) -> None:
    """A cap refusal aborts the whole atomic batch on both backends: plain
    ``MaxPendingExceededError``, zero member rows, zero finalizers, and no
    batch row - for an over-cap member (sized order) and an over-cap
    finalizer (streaming order, after the members were written)."""
    capped_member = "atomic_eq_cap_member"
    capped_finalizer = "atomic_eq_cap_finalizer"
    healthy = "atomic_eq_cap_healthy"

    # Over-cap MEMBER: seed the cap, then a sized batch refuses.
    await backend_pair.enqueue(_atomic_args(capped_member, max_pending=1))
    member_batch = new_uuid()
    with pytest.raises(MaxPendingExceededError):
        await backend_pair.enqueue_batch_atomic(
            [
                _atomic_args(capped_member, value=1, max_pending=1),
                _atomic_args(capped_member, value=2, max_pending=1),
            ],
            batch_id=member_batch,
            batch_row=_atomic_batch_row(member_batch, expected_size=2, failure_threshold=2),
            finalizer_args=_atomic_args(healthy, value=99),
        )
    assert await backend_pair.get_batch(member_batch) is None
    cap_counts = await backend_pair.count_pending_jobs([healthy, capped_member])
    assert cap_counts.get(healthy, 0) == 0, (
        "the sized refusal must discard the finalizer written ahead of the members"
    )
    assert cap_counts.get(capped_member, 0) == 1, "only the seed remains for the capped actor"

    # Over-cap FINALIZER on the streaming order: members are written first,
    # then the finalizer refuses and the whole unit rolls back.
    await backend_pair.enqueue(_atomic_args(capped_finalizer, max_pending=1))
    stream_batch = new_uuid()
    with pytest.raises(MaxPendingExceededError):
        await backend_pair.enqueue_batch_atomic(
            iter([_atomic_args(healthy, value=i) for i in range(4)]),
            batch_id=stream_batch,
            batch_row=_atomic_batch_row(stream_batch, expected_size=0),
            finalizer_args=_atomic_args(capped_finalizer, value=99, max_pending=1),
            chunk_size=2,
        )
    assert await backend_pair.get_batch(stream_batch) is None
    stream_counts = await backend_pair.count_pending_jobs([healthy, capped_finalizer])
    assert stream_counts.get(healthy, 0) == 0, (
        "the streaming finalizer refusal must roll back the written member prefix"
    )
    assert stream_counts.get(capped_finalizer, 0) == 1, "only the finalizer seed remains"


@pytest.mark.parametrize("threshold", [0, -1], ids=["zero", "negative"])
async def test_batch_creation_enforces_failure_threshold_floor(
    backend_pair: Backend,
    threshold: int,
) -> None:
    """Both ``create_batch`` and ``enqueue_batch_atomic`` reject
    ``failure_threshold < 1`` with ``ValueError`` on both backends, matching
    the ``batches`` table ``CHECK (failure_threshold >= 1)`` invariant and
    rolling back any member or finalizer writes on the atomic seam."""
    member = "atomic_eq_threshold_member"
    finalizer = "atomic_eq_threshold_finalizer"

    direct_batch_id = new_uuid()
    with pytest.raises(ValueError, match="failure_threshold must be >= 1"):
        await backend_pair.create_batch(
            direct_batch_id,
            "default",
            1,
            threshold,
            None,
            None,
        )
    assert await backend_pair.get_batch(direct_batch_id) is None

    atomic_batch_id = new_uuid()
    with pytest.raises(ValueError, match="failure_threshold must be >= 1"):
        await backend_pair.enqueue_batch_atomic(
            [_atomic_args(member, value=1)],
            batch_id=atomic_batch_id,
            batch_row=_atomic_batch_row(
                atomic_batch_id, expected_size=1, failure_threshold=threshold
            ),
            finalizer_args=_atomic_args(finalizer, value=99),
        )
    assert await backend_pair.get_batch(atomic_batch_id) is None
    counts = await backend_pair.count_pending_jobs([member, finalizer])
    assert counts.get(member, 0) == 0 and counts.get(finalizer, 0) == 0


# ── write_attempt / get_attempts round-trip ─────────────────────
async def test_write_attempt_get_attempts_roundtrip(backend_pair: Backend) -> None:
    """enqueue, simulate dispatch, write two AttemptRows.
    Assert get_attempts returns them in attempt order with correct fields.
    """
    from taskq.backend import AttemptRow

    job_id = new_job_id()
    await backend_pair.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="actor_a",
            queue="default",
            payload={"x": 1},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
        )
    )

    # Ensure a worker row exists (PG job_attempts.worker_id has FK to workers)
    worker_id = await _ensure_worker(backend_pair)

    # Write two attempts
    await backend_pair.write_attempt(
        AttemptRow(
            job_id=job_id,
            attempt=1,
            started_at=_START,
            finished_at=_START + timedelta(seconds=5),
            outcome="failed",
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
            duration_ms=5000,
            worker_id=worker_id,
            metadata={},
        )
    )
    await backend_pair.write_attempt(
        AttemptRow(
            job_id=job_id,
            attempt=2,
            started_at=_START + timedelta(seconds=5),
            finished_at=_START + timedelta(seconds=10),
            outcome="succeeded",
            error_class=None,
            error_message=None,
            error_traceback=None,
            duration_ms=5000,
            worker_id=worker_id,
            metadata={},
        )
    )

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 2
    assert attempts[0].attempt == 1
    assert attempts[1].attempt == 2
    assert attempts[0].outcome == "failed"
    assert attempts[1].outcome == "succeeded"
    assert attempts[0].error_class == "ValueError"
    assert attempts[1].error_class is None


# ── scheduled_to_pending equivalence ────────────────────────────


async def test_scheduled_to_pending_equivalence(backend_pair: Backend) -> None:
    """enqueue with scheduled_at in the future. dispatch_batch returns
    empty. Call scheduled_to_pending. dispatch_batch returns the job.
    """
    job_id = new_job_id()
    scheduled_at = _now_for(backend_pair) + timedelta(hours=1)
    await backend_pair.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=scheduled_at,
        )
    )

    # For PG: enqueue defaults status to 'pending'; force to 'scheduled'
    # so that scheduled_to_pending has something to promote.
    await _force_job_state(backend_pair, job_id, status="scheduled")

    # Not yet due → dispatch returns empty
    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid,
        queues=["default"],
        limit=1,
        lock_lease=_LOCK_LEASE,
    )
    assert dispatched == []

    # Advance/promote scheduled jobs
    count = await _advance_and_promote(backend_pair, scheduled_at + timedelta(hours=1))
    assert count == 1

    # Now dispatch succeeds
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid,
        queues=["default"],
        limit=1,
        lock_lease=_LOCK_LEASE,
    )
    assert len(dispatched) == 1
    assert dispatched[0].id == job_id
    assert dispatched[0].status == "running"


# ── list_jobs cursor pagination equivalence ────────────────────


async def test_list_jobs_cursor_pagination(backend_pair: Backend) -> None:
    """enqueue 5 jobs with varying priorities. Call list_jobs(limit=2)
    - assert both backends return the same 2 job ids. Use the cursor from
    the last row; call list_jobs(limit=2, cursor=cursor) - assert both
    return the same next 2 job ids. Validates keyset pagination.
    """
    # Enqueue 5 jobs with different priorities
    priorities = [5, 10, 3, 8, 1]
    ids = [new_job_id() for _ in range(5)]
    for jid, pri in zip(ids, priorities, strict=True):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={"pri": pri},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=pri,
            )
        )

    # First page
    page1 = await backend_pair.list_jobs(JobFilter(limit=2))
    assert len(page1) == 2
    page1_ids = [r.id for r in page1]

    # Expected order: priority 10 then 8 (highest first)
    assert page1_ids[0] == ids[1]  # priority 10
    assert page1_ids[1] == ids[3]  # priority 8

    # Cursor from last row of page 1
    last = page1[-1]
    cursor = encode_cursor(last.priority, last.scheduled_at, last.id)

    # Second page
    page2 = await backend_pair.list_jobs(JobFilter(limit=2, cursor=cursor))
    assert len(page2) == 2
    page2_ids = [r.id for r in page2]

    # Expected order: priority 5 then 3
    assert page2_ids[0] == ids[0]  # priority 5
    assert page2_ids[1] == ids[2]  # priority 3

    # Cursor from last row of page 2
    last2 = page2[-1]
    cursor2 = encode_cursor(last2.priority, last2.scheduled_at, last2.id)

    # Third page - only 1 job left
    page3 = await backend_pair.list_jobs(JobFilter(limit=2, cursor=cursor2))
    assert len(page3) == 1
    assert page3[0].id == ids[4]  # priority 1


# ── PG backend raises typed exception on connection loss ────────


async def test_pg_connection_loss_raises_typed_exception(
    backend_pair: Backend,
    request: pytest.FixtureRequest,
) -> None:
    """PG backend raises typed exception on connection loss."""
    # Only applies to PG backend; memory backend skips this path.
    if not hasattr(backend_pair, "_worker_pool"):
        pytest.skip("connection-loss test requires PostgresBackend")

    pool = backend_pair._worker_pool  # type: ignore[reportPrivateUsage,union-attr] # Why: PG-only path; _worker_pool is the canonical pool ref
    await pool.close()

    with pytest.raises(Exception):  # noqa: B017 # Why: connection-loss test - any exception proves the pool is closed; specificity is unnecessary here
        await backend_pair.enqueue(
            EnqueueArgs(
                id=new_job_id(),
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=None,
            )
        )


# ── Snooze / RetryAfter / reservation equivalence ──


async def test_snooze_cycle_refunds_attempt_round_trip(
    backend_pair: Backend,
) -> None:
    """enqueue → dispatch (attempt=1) → mark_snoozed(delay=30s)
    returns "scheduled" → the deferral refunds the claim's increment
    (attempt back to its pre-claim 0) → scheduled_to_pending → dispatch
    re-claims it (attempt=1).
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.attempt == 1

    result = await backend_pair.mark_snoozed(
        job_id, wid, timedelta(seconds=30), attempt=row.attempt, claim_epoch=row.claim_epoch
    )
    assert result == "scheduled"

    # the snooze refunds the claim's increment: 1 → 0
    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.attempt == 0

    # Advance/promote: for PG, mark_snoozed sets scheduled_at = now() + 30s
    # (server-side); force scheduled_at to the past so scheduled_to_pending
    # can promote. For InMemory, advance the fake clock.
    await _advance_and_promote(backend_pair, _now_for(backend_pair) + timedelta(seconds=31))

    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid,
        queues=["default"],
        limit=1,
        lock_lease=_LOCK_LEASE,
    )
    assert len(dispatched) == 1
    # the re-dispatch re-claims the refunded base: 0 → 1
    assert dispatched[0].attempt == 1

    attempts = await backend_pair.get_attempts(job_id)
    # The snooze wrote no attempt row (a deferral is not an execution);
    # the only attempt row arrives when the second attempt ends.
    assert len(attempts) == 0

    events = await _get_events(backend_pair, job_id)
    _assert_no_snooze_event_row(events)


async def test_snooze_past_deadline_transitions_to_failed(
    backend_pair: Backend,
) -> None:
    """enqueue with schedule_to_close → dispatch →
    mark_snoozed with 30s delay returns "failed" → row in failed,
    error_class='DeadlineExceeded',
    error_message='schedule_to_close reached before next dispatch',
    attempt row with outcome='failed'.
    """
    # Set schedule_to_close slightly ahead of now so that a 30s delay
    # exceeds it for both backends.
    deadline = _now_for(backend_pair) + timedelta(seconds=5)
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    await _force_job_state(backend_pair, job_id, schedule_to_close=deadline)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=30),
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result == "failed"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(
        row,
        status="failed",
        error_class="DeadlineExceeded",
        error_message="schedule_to_close reached before next dispatch",
        last_heartbeat_at_none=True,
    )

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(
        attempts,
        0,
        outcome="failed",
        error_class="DeadlineExceeded",
        error_message="schedule_to_close reached before next dispatch",
    )

    events = await _get_events(backend_pair, job_id)
    _assert_state_change_event(events, "running", "failed", error_class="DeadlineExceeded")


async def test_retry_after_consume_true_increments_attempt(
    backend_pair: Backend,
) -> None:
    """enqueue → dispatch (attempt=1) →
    mark_retry_after(consume_budget=True) returns "scheduled" → row
    attempt=1 (dispatch increments, not retry_after), status=scheduled,
    attempt row outcome='snoozed', error_class='RetryAfter'.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.attempt == 1

    result = await backend_pair.mark_retry_after(
        job_id,
        wid,
        timedelta(seconds=10),
        consume_budget=True,
        attempt=row.attempt,
        claim_epoch=row.claim_epoch,
    )
    assert result == "scheduled"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(row, status="scheduled", attempt=1, last_heartbeat_at_none=True)

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(attempts, 0, outcome="snoozed", error_class="RetryAfter")

    events = await _get_events(backend_pair, job_id)
    _assert_state_change_event(events, "running", "scheduled")


async def test_retry_after_consume_false_refunds_attempt(
    backend_pair: Backend,
) -> None:
    """same setup, consume_budget=False returns "scheduled" → the
    non-consuming deferral refunds the claim's increment: row attempt
    back to its pre-claim 0.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.attempt == 1

    result = await backend_pair.mark_retry_after(
        job_id,
        wid,
        timedelta(seconds=10),
        consume_budget=False,
        attempt=row.attempt,
        claim_epoch=row.claim_epoch,
    )
    assert result == "scheduled"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(row, status="scheduled", attempt=0, last_heartbeat_at_none=True)

    attempts = await backend_pair.get_attempts(job_id)
    # A non-consuming RetryAfter is a deferral, not an execution: no
    # attempt row, no event row.
    assert len(attempts) == 0

    events = await _get_events(backend_pair, job_id)
    _assert_no_snooze_event_row(events)


async def test_retry_after_exhausts_budget_transitions_to_failed(
    backend_pair: Backend,
) -> None:
    """max_attempts=3, retry_kind='transient', dispatch sets
    attempt=3, then mark_retry_after(consume_budget=True) returns
    "failed" → row in failed, error_class='MaxAttemptsExceeded'.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair, max_attempts=3, retry_kind="transient")

    # Force attempt=3 to simulate third dispatch without running two prior retries
    await _force_job_state(backend_pair, job_id, attempt=3)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_retry_after(
        job_id,
        wid,
        timedelta(seconds=10),
        consume_budget=True,
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result == "failed:MaxAttemptsExceeded"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(
        row,
        status="failed",
        error_class="MaxAttemptsExceeded",
        last_heartbeat_at_none=True,
    )

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(attempts, 0, outcome="failed", error_class="MaxAttemptsExceeded")

    events = await _get_events(backend_pair, job_id)
    _assert_state_change_event(events, "running", "failed", error_class="MaxAttemptsExceeded")


async def test_retry_after_indefinite_tier_ignores_max_attempts(
    backend_pair: Backend,
) -> None:
    """retry_kind='indefinite', attempt >= max_attempts → "scheduled",
    not "failed". Indefinite-tier jobs never exhaust their retry budget
    regardless of max_attempts. attempt is not incremented by
    mark_retry_after (dispatch increments attempt).
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair, max_attempts=3, retry_kind="indefinite")

    await _force_job_state(backend_pair, job_id, attempt=5)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_retry_after(
        job_id,
        wid,
        timedelta(seconds=10),
        consume_budget=True,
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result == "scheduled"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(row, status="scheduled", attempt=5, last_heartbeat_at_none=True)

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(attempts, 0, outcome="snoozed", error_class="RetryAfter")

    events = await _get_events(backend_pair, job_id)
    _assert_state_change_event(events, "running", "scheduled")


async def test_reservation_unavailable_produces_metadata_annotated_snooze(
    backend_pair: Backend,
) -> None:
    """An admission denial is "come back later", not a failed execution.

    A reservation denial reschedules the job with its annotation
    (``metadata['awaiting']``), refunds the claim's attempt increment so
    the retry budget is untouched, and leaves its whole durable record on
    the row: the aggregated denial counter, no attempt row and no event
    row. Both backends must agree - a capacity shortfall that spends
    budget would let a queue misconfiguration kill work that never
    got a slot.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    assert epoch_row.attempt == 1
    result = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=30),
        metadata_update={"awaiting": "reservation:gpu_pool"},
        outcome="reservation_denied",
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result == "scheduled"

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.metadata.get("awaiting") == "reservation:gpu_pool"

    # The denial never consumes retry budget: the claim's increment is
    # refunded exactly as an actor-requested deferral refunds it, so a
    # job denied a slot arbitrarily often still gets its full budget of
    # real executions once capacity frees.
    assert row.attempt == 0, "an admission denial consumed the job's retry budget"
    assert row.max_attempts == epoch_row.max_attempts, (
        "an admission denial widened the job's retry ceiling"
    )

    attempts = await backend_pair.get_attempts(job_id)
    # The denial is counted on the row's denial counter; no attempt row,
    # no event row.
    assert row.rate_limit_blocked_count == 1
    assert row.snooze_count == 0
    assert len(attempts) == 0

    events = await _get_events(backend_pair, job_id)
    _assert_no_snooze_event_row(events)


async def test_admission_denial_at_exhausted_budget_still_reschedules(
    backend_pair: Backend,
) -> None:
    """An admission denial can never by itself terminally fail a job.

    A job sitting at or beyond ``max_attempts`` that is denied a
    rate-limit slot is rescheduled, not failed: it never ran, so there is
    no execution to blame and ``MaxAttemptsExceeded`` would be a lie about
    what happened. Only the schedule-to-close deadline ends such a job.
    Both backends must agree, or a saturated bucket destroys work on one
    of them.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair, max_attempts=3, retry_kind="transient")
    # No schedule_to_close: budget exhaustion is the only candidate exit,
    # and it must not be taken.
    await _force_job_state(backend_pair, job_id, attempt=3, schedule_to_close=None)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=30),
        outcome="rate_limit_denied",
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result == "scheduled", (
        "an admission denial terminally failed a job that never got a slot"
    )

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.status == "scheduled"
    assert row.error_class is None
    # The claim's increment is refunded: the denial spends no budget.
    assert row.attempt == 2
    assert row.rate_limit_blocked_count == 1

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 0

    events = await _get_events(backend_pair, job_id)
    _assert_no_snooze_event_row(events)


async def test_admission_denial_past_schedule_to_close_fails_on_the_deadline(
    backend_pair: Backend,
) -> None:
    """Deadline expiry is the one terminal exit a denied job has.

    When the reschedule point would land past ``schedule_to_close`` the job
    fails through the normal deadline path - ``DeadlineExceeded``, never
    ``MaxAttemptsExceeded`` - so an operator reading the row learns the job
    ran out of time waiting for capacity rather than out of retries.
    """
    deadline = _now_for(backend_pair) + timedelta(seconds=5)
    job_id, wid = await _enqueue_dispatch_any(backend_pair, max_attempts=3, retry_kind="transient")
    await _force_job_state(backend_pair, job_id, attempt=3, schedule_to_close=deadline)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=30),
        outcome="rate_limit_denied",
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result == "failed"

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.status == "failed"
    assert row.error_class == "DeadlineExceeded"


async def test_mark_snoozed_idempotent_returns_noop(backend_pair: Backend) -> None:
    """Call mark_snoozed twice on the same (job_id, worker_id); second call
    returns "noop" without writing a second attempt row. Both backends
    agree.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result1 = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=30),
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result1 == "scheduled"

    # The second call presents the same (now stale) epoch the worker would
    # hold - the status fence turns it into "noop".
    result2 = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=30),
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result2 == "noop"

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 0


async def test_mark_retry_after_idempotent_returns_noop(
    backend_pair: Backend,
) -> None:
    """Same pattern for mark_retry_after. Both backends agree."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result1 = await backend_pair.mark_retry_after(
        job_id,
        wid,
        timedelta(seconds=10),
        consume_budget=True,
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result1 == "scheduled"

    # The second call presents the same (now stale) epoch - "noop".
    result2 = await backend_pair.mark_retry_after(
        job_id,
        wid,
        timedelta(seconds=10),
        consume_budget=True,
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result2 == "noop"

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1


# ── mark_interrupted (shutdown release) equivalence ──────────────────────
#
# A worker shutdown releases a running attempt it cannot finish: the
# claim's attempt increment is not refunded (the attempt started
# executing, so it is spent;, the row goes back to the fleet
# (pending at hold 0, scheduled behind the hold otherwise), no attempt row
# is written (an interruption is not an execution outcome), one
# 'interrupted' event records the transition, and interrupt_count carries
# the aggregate. An operator cancel in flight wins: the release's
# cancel_phase = 0 fence declines the row ("noop").


async def test_mark_interrupted_releases_pending_at_zero_hold(
    backend_pair: Backend,
) -> None:
    """hold=0 → 'pending' at the head of the order (no deferral floor - the
    row is genuinely free and the actor is gone), the spent attempt stands
    (no refund), interrupt_count = 1, no attempt rows, one interrupted
    event; the row is immediately re-claimable and re-dispatch advances the
    epoch past the one the interrupted handler holds."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.attempt == 1

    outcome = await backend_pair.mark_interrupted(
        job_id, wid, attempt=row.attempt, claim_epoch=row.claim_epoch, hold=timedelta(0)
    )
    assert outcome == "pending"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(row, status="pending", attempt=1)
    assert row.interrupt_count == 1

    # No deferral floor on a zero hold: the row is claimable now, without
    # advancing either backend's clock; at a fresh epoch (no refund).
    redispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=1, lock_lease=_LOCK_LEASE
    )
    assert len(redispatched) == 1
    assert redispatched[0].attempt == 2

    attempts = await backend_pair.get_attempts(job_id)
    assert attempts == [], "an interruption is not an execution outcome: no attempt row"

    events = await _get_events(backend_pair, job_id)
    interrupted = [
        e for e in events if e.kind == "state_change" and e.detail.get("reason") == "interrupted"
    ]
    assert len(interrupted) == 1
    assert interrupted[0].detail.get("to_state") == "pending"


async def test_mark_interrupted_holds_the_release_until_the_process_is_gone(
    backend_pair: Backend,
) -> None:
    """hold>0 → 'scheduled' behind the hold (a still-running actor's row must
    not be claimable until the releasing process is provably gone), the
    spent attempt standing; the row promotes and re-dispatches once the
    hold elapses."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    row = await backend_pair.get(job_id)
    assert row is not None

    outcome = await backend_pair.mark_interrupted(
        job_id, wid, attempt=row.attempt, claim_epoch=row.claim_epoch, hold=timedelta(seconds=30)
    )
    assert outcome == "scheduled"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(row, status="scheduled", attempt=1)
    assert row.interrupt_count == 1
    assert row.scheduled_at > _now_for(backend_pair), (
        "the held row's due time must be in the future - claimable only once "
        "the releasing process cannot touch it"
    )

    # While the hold holds, nothing is claimable.
    skipped = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=1, lock_lease=_LOCK_LEASE
    )
    assert skipped == []

    # The hold elapses; promotion rides the scheduled_to_pending tick like
    # every deferred row.
    await _advance_and_promote(backend_pair, _now_for(backend_pair) + timedelta(seconds=31))
    redispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=1, lock_lease=_LOCK_LEASE
    )
    assert len(redispatched) == 1
    assert redispatched[0].attempt == 2

    events = await _get_events(backend_pair, job_id)
    interrupted = [
        e for e in events if e.kind == "state_change" and e.detail.get("reason") == "interrupted"
    ]
    assert len(interrupted) == 1
    assert interrupted[0].detail.get("to_state") == "scheduled"
    assert float(interrupted[0].detail["hold_seconds"]) > 0  # type: ignore[arg-type]  # Why: the event carries the release's hold; PG emits numeric, the twin float.


async def test_mark_interrupted_operator_cancel_in_flight_wins(
    backend_pair: Backend,
) -> None:
    """A row carrying an operator cancel (cancel_phase >= 1) is declined:
    'noop', untouched - no refund, no interruption counted, no event. The
    operator's request owns the row's outcome, never the deploy's."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    await _force_job_state(
        backend_pair, job_id, cancel_phase=1, cancel_requested_at=_now_for(backend_pair)
    )

    row = await backend_pair.get(job_id)
    assert row is not None

    outcome = await backend_pair.mark_interrupted(
        job_id, wid, attempt=row.attempt, claim_epoch=row.claim_epoch, hold=timedelta(0)
    )
    assert outcome == "noop", (
        "the interrupt write must decline a row under an operator cancel - "
        "the deploy must not launder the operator's terminal request into a release"
    )

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.status == "running", "a declined release leaves the row untouched"
    assert row.locked_by_worker == wid
    assert row.attempt == 1, "a declined release moves nothing"
    assert row.interrupt_count == 0
    assert row.cancel_phase == 1, "the operator's audit columns are never wiped"

    events = await _get_events(backend_pair, job_id)
    assert not any(
        e.kind == "state_change" and e.detail.get("reason") == "interrupted" for e in events
    )


async def test_mark_interrupted_past_the_jobs_deadline_fails_on_it(
    backend_pair: Backend,
) -> None:
    """A hold that would outlive schedule_to_close fails the job on the
    deadline instead of parking it past its own terminal exit - the same
    shape every deferral arm honours."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    deadline = _now_for(backend_pair) + timedelta(seconds=5)
    await _force_job_state(backend_pair, job_id, schedule_to_close=deadline)

    row = await backend_pair.get(job_id)
    assert row is not None

    outcome = await backend_pair.mark_interrupted(
        job_id, wid, attempt=row.attempt, claim_epoch=row.claim_epoch, hold=timedelta(seconds=30)
    )
    assert outcome == "failed:DeadlineExceeded"

    row = await backend_pair.get(job_id)
    assert row is not None
    _assert_job_row(
        row,
        status="failed",
        error_class="DeadlineExceeded",
        error_message="schedule_to_close reached before next dispatch",
        last_heartbeat_at_none=True,
    )
    assert row.interrupt_count == 0, "the release never happened - the deadline arm owns it"

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(
        attempts,
        0,
        outcome="failed",
        error_class="DeadlineExceeded",
        error_message="schedule_to_close reached before next dispatch",
    )


async def test_mark_interrupted_fenced_out_by_a_stale_epoch_or_wrong_worker(
    backend_pair: Backend,
) -> None:
    """The same fence family as every release arm: a stale attempt epoch or
    a worker that does not hold the row reads back 'noop' and moves nothing."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    row = await backend_pair.get(job_id)
    assert row is not None

    # Stale epoch (the row already moved past it).
    outcome = await backend_pair.mark_interrupted(
        job_id, wid, attempt=row.attempt, claim_epoch=row.claim_epoch - 1, hold=timedelta(0)
    )
    assert outcome == "noop"

    # Wrong worker.
    outcome = await backend_pair.mark_interrupted(
        job_id, new_uuid(), attempt=row.attempt, claim_epoch=row.claim_epoch, hold=timedelta(0)
    )
    assert outcome == "noop"

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.status == "running" and row.locked_by_worker == wid
    assert row.attempt == 1 and row.interrupt_count == 0

    # And the landed release is itself not replayable at the same epoch:
    # the same fence values that landed "pending" match nothing once the
    # row has left running.
    outcome = await backend_pair.mark_interrupted(
        job_id, wid, attempt=row.attempt, claim_epoch=row.claim_epoch, hold=timedelta(0)
    )
    assert outcome == "pending"
    replayed = await backend_pair.mark_interrupted(
        job_id, wid, attempt=row.attempt, claim_epoch=row.claim_epoch, hold=timedelta(0)
    )
    assert replayed == "noop", (
        "a landed release cannot land twice at the same fence: the row "
        "left running, so the equality fence no longer matches"
    )
    row = await backend_pair.get(job_id)
    assert row is not None and row.interrupt_count == 1


# ── PG-compatible terminal-write equivalence tests ──────────────────────
#
# The helpers below bypass dispatch_batch (not yet implemented for PG) and
# create a running job directly, mirroring the chaos-test pattern. The
# tests exercise mark_succeeded, mark_failed_or_retry (terminal-fail
# branch), and mark_cancelled against both backends.


async def _pg_enqueue_dispatch(
    backend: Backend,
    *,
    actor: str = "actor_a",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: str = "transient",
) -> tuple[JobId, UUID]:
    """Create a running job on a PostgresBackend via direct SQL.

    Uses private attributes ``_worker_pool`` and ``_schema_name`` under
    ``type: ignore`` - same pattern as the chaos-test helpers. Returns
    (job_id, worker_id).
    """
    import asyncpg as _asyncpg

    worker_pool: _asyncpg.Pool = backend._worker_pool  # type: ignore[reportPrivateUsage] # Why: PG-path test helper; _worker_pool mirrors chaos-test pattern
    schema: str = backend._schema_name  # type: ignore[reportPrivateUsage] # Why: same

    worker_id = new_uuid()
    job_id = new_job_id()

    async with worker_pool.acquire() as conn:  # type: ignore[reportUnknownVariableType] # Why: asyncpg stubs yield PoolConnectionProxy | Unknown; runtime type is correct
        await conn.execute(
            f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) VALUES ($1, $2, $3, $4)',
            worker_id,
            "test-host",
            12345,
            [queue],
        )
        await conn.execute(
            f"""INSERT INTO \"{schema}\".jobs (
                id, actor, queue, payload, max_attempts, retry_kind,
                status, priority, attempt, scheduled_at,
                locked_by_worker, lock_expires_at, started_at, last_heartbeat_at
            ) VALUES (
                $1, $2, $3, $4::jsonb, $5, $6,
                'running', 0, 1, now(),
                $7, now() + interval '60 seconds', now(), now()
            )""",
            job_id,
            actor,
            queue,
            '{"key": "value"}',
            max_attempts,
            retry_kind,
            worker_id,
        )

    return job_id, worker_id


async def _enqueue_dispatch_any(
    backend: Backend,
    *,
    actor: str = "actor_a",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: str = "transient",
) -> tuple[JobId, UUID]:
    """Backend-agnostic helper: InMemory uses the standard enqueue+dispatch
    path; PG uses direct SQL insertion (dispatch_batch not yet implemented).
    """
    if isinstance(backend, InMemoryBackend):
        return await _enqueue_dispatch(
            backend,
            actor=actor,
            queue=queue,
            max_attempts=max_attempts,
            retry_kind=retry_kind,
        )
    return await _pg_enqueue_dispatch(
        backend,
        actor=actor,
        queue=queue,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
    )


async def test_mark_succeeded_transitions_row_and_emits_attempt(
    backend_pair: Backend,
) -> None:
    """mark_succeeded: running → succeeded; attempt row outcome='succeeded';
    locked_by_worker=None; last_heartbeat_at unchanged (not cleared by PG SQL).
    Both backends must agree on status, locked state, and attempt count.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_succeeded(
        job_id, wid, {"ok": True}, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )
    assert result is not None

    row = await backend_pair.get(job_id)
    assert row is not None
    # locked=True: mark_succeeded does not clear lock fields (PG SQL omits them)
    _assert_job_row(row, status="succeeded", locked=True)

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(attempts, 0, outcome="succeeded")

    # second call is idempotent - returns None, no second attempt row
    # (the stale epoch presentation is the worker's own no-op shape)
    result2 = await backend_pair.mark_succeeded(
        job_id, wid, {"ok": True}, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )
    assert result2 is None
    attempts2 = await backend_pair.get_attempts(job_id)
    assert len(attempts2) == 1


async def test_mark_failed_or_retry_terminal_branch(
    backend_pair: Backend,
) -> None:
    """mark_failed_or_retry(retry_delay=None): running → failed;
    attempt row outcome='failed'; row carries error fields.
    Both backends must agree.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    error_info = ErrorInfo(
        error_class="ValueError",
        error_message="something went wrong",
        error_traceback=None,
    )

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    row = await backend_pair.mark_failed_or_retry(
        job_id,
        wid,
        error_info,
        retry_delay=None,
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert row.status == "failed"
    # locked=True: mark_failed_or_retry does not clear lock fields (PG SQL omits them)
    _assert_job_row(
        row,
        status="failed",
        error_class="ValueError",
        error_message="something went wrong",
        locked=True,
    )

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(
        attempts,
        0,
        outcome="failed",
        error_class="ValueError",
        error_message="something went wrong",
    )


async def test_mark_cancelled_transitions_row_and_emits_attempt(
    backend_pair: Backend,
) -> None:
    """mark_cancelled: running → cancelled; attempt row outcome='cancelled'.
    Both backends must agree. Note: neither backend clears locked_by_worker
    on cancellation - it is preserved as a forensic marker.
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_cancelled(
        job_id, wid, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )
    assert result is not None

    row = await backend_pair.get(job_id)
    assert row is not None
    # locked=True: mark_cancelled does not clear lock fields (PG SQL omits them)
    _assert_job_row(row, status="cancelled", locked=True)

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    _assert_attempt_row(attempts, 0, outcome="cancelled")

    # second call is idempotent - returns None, no second attempt row
    # (the stale epoch presentation is the worker's own no-op shape)
    result2 = await backend_pair.mark_cancelled(
        job_id, wid, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )
    assert result2 is None
    attempts2 = await backend_pair.get_attempts(job_id)
    assert len(attempts2) == 1


# ── result_size_bytes equivalence ─────────────────────────────────


async def test_result_size_bytes_set_on_mark_succeeded(backend_pair: Backend) -> None:
    """mark_succeeded with a non-None result sets result_size_bytes
    to a positive integer reflecting the UTF-8 byte length of the serialized
    result. Verifies the A-5 code fix: InMemoryBackend.mark_succeeded now
    sets result_size_bytes (it is never None).
    """
    from taskq._json import dumps_str as _json_dumps

    result_payload: dict[str, object] = {"key": "value", "num": 42}
    # Use the same serializer the backend uses so byte counts match exactly.
    expected_size = len(_json_dumps(result_payload).encode("utf-8"))

    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    ok = await backend_pair.mark_succeeded(
        job_id, wid, result_payload, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )
    assert ok is not None

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.result_size_bytes is not None, (
        "result_size_bytes must not be None for non-None result"
    )
    assert row.result_size_bytes == expected_size
    assert row.result_size_bytes > 0


async def test_result_size_bytes_none_when_result_is_none(backend_pair: Backend) -> None:
    """mark_succeeded with result=None → result_size_bytes is None."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    await backend_pair.mark_succeeded(
        job_id, wid, None, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.result_size_bytes is None


# ── ownership mismatch raises WorkerOwnershipMismatch ─────────────


async def test_mark_failed_or_retry_ownership_mismatch_raises(backend_pair: Backend) -> None:
    """mark_failed_or_retry called with wrong worker_id raises
    WorkerOwnershipMismatch in both backends.
    """
    from taskq.exceptions import WorkerOwnershipMismatch

    job_id, correct_wid = await _enqueue_dispatch_any(backend_pair)
    wrong_wid = new_uuid()

    error_info = ErrorInfo(
        error_class="RuntimeError",
        error_message="test failure",
        error_traceback=None,
    )

    import pytest

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    with pytest.raises(WorkerOwnershipMismatch) as exc_info:
        await backend_pair.mark_failed_or_retry(
            job_id,
            wrong_wid,
            error_info,
            retry_delay=None,
            attempt=epoch_row.attempt,
            claim_epoch=epoch_row.claim_epoch,
        )
    exc = exc_info.value
    assert exc.job_id == job_id
    assert exc.expected == wrong_wid
    assert exc.actual == correct_wid


async def test_mark_succeeded_wrong_worker_returns_none(backend_pair: Backend) -> None:
    """mark_succeeded with wrong worker_id returns None (no mismatch raise)."""
    job_id, _ = await _enqueue_dispatch_any(backend_pair)
    wrong_wid = new_uuid()

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_succeeded(
        job_id, wrong_wid, None, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )
    # The row-returning writes answer None for a wrong worker (not an error path)
    assert result is None


# ── error_class consistency for crashed jobs ─────────────────────


async def test_reclaim_expired_locks_sets_worker_crashed_error_class(
    backend_pair: Backend,
) -> None:
    """after reclaim_expired_locks, jobs that can no longer retry
    carry 'WorkerCrashed' and the fired deadline's message on the jobs
    row and the AttemptRow - the row self-describes on both backends,
    so an operator never joins job_attempts to learn why a job crashed.
    """
    # Enqueue a job that has exhausted its retry budget (max_attempts=1)
    job_id, _wid = await _enqueue_dispatch_any(backend_pair, max_attempts=1)

    # Manually expire the lock by forcing lock_expires_at to the past
    expired_at = _now_for(backend_pair) - timedelta(seconds=1)
    await _force_job_state(backend_pair, job_id, lock_expires_at=expired_at)

    # Reclaim expired locks (the backend's own clock is the arbiter)
    reclaimed = await backend_pair.reclaim_expired_locks(
        cancel_grace=timedelta(seconds=30),
        cleanup_grace=timedelta(seconds=10),
    )
    assert reclaimed == 1

    row_after = await backend_pair.get(job_id)
    assert row_after is not None
    assert row_after.status == "crashed"
    assert row_after.error_class == "WorkerCrashed"
    assert row_after.error_message == "lock expired before worker reported terminal state"

    attempts = await backend_pair.get_attempts(job_id)
    assert len(attempts) == 1
    assert attempts[0].error_class == "WorkerCrashed"
    assert attempts[0].outcome == "crashed"


# ── InMemoryBackend.reclaim_expired_locks writes job_events row ──


async def test_reclaim_expired_locks_writes_job_events_row(
    backend_pair: Backend,
) -> None:
    """reclaim_expired_locks writes a job_events row with
    kind='state_change' and reason='lock_expired' for crashed jobs, matching
    the PostgresBackend.sweep_expired_locks pattern.
    """
    # max_attempts=1 → no retry available → crashes
    job_id, _wid = await _enqueue_dispatch_any(backend_pair, max_attempts=1)

    # Force lock_expires_at to the past
    expired_at = _now_for(backend_pair) - timedelta(seconds=1)
    await _force_job_state(backend_pair, job_id, lock_expires_at=expired_at)

    await backend_pair.reclaim_expired_locks(
        cancel_grace=timedelta(seconds=30),
        cleanup_grace=timedelta(seconds=10),
    )

    events = await _get_events(backend_pair, job_id)
    lock_expired_events = [
        e for e in events if e.kind == "state_change" and e.detail.get("reason") == "lock_expired"
    ]
    assert len(lock_expired_events) >= 1, (
        f"expected at least one state_change event with reason='lock_expired', got events: {events}"
    )
    evt = lock_expired_events[0]
    assert evt.detail.get("to_state") == "crashed"
    assert evt.detail.get("from_state") == "running"


async def test_reclaim_expired_locks_retryable_job_writes_events_row(
    backend_pair: Backend,
) -> None:
    """reclaim_expired_locks for a retryable job
    writes a job_events state_change running → pending with reason='lock_expired'.
    """
    # max_attempts=3 → has remaining budget → retries
    job_id, _wid = await _enqueue_dispatch_any(backend_pair, max_attempts=3)

    # Force lock_expires_at to the past
    expired_at = _now_for(backend_pair) - timedelta(seconds=1)
    await _force_job_state(backend_pair, job_id, lock_expires_at=expired_at)

    await backend_pair.reclaim_expired_locks(
        cancel_grace=timedelta(seconds=30),
        cleanup_grace=timedelta(seconds=10),
    )

    events = await _get_events(backend_pair, job_id)
    lock_expired_events = [
        e for e in events if e.kind == "state_change" and e.detail.get("reason") == "lock_expired"
    ]
    assert len(lock_expired_events) >= 1, (
        f"expected state_change event with reason='lock_expired' for retry path, got: {events}"
    )
    evt = lock_expired_events[0]
    assert evt.detail.get("from_state") == "running"
    assert evt.detail.get("to_state") == "pending"


# ── poll_reclaim_events equivalence ──────────────────────────────


async def test_poll_reclaim_events_equivalence(backend_pair: Backend) -> None:
    """poll_reclaim_events returns equivalent results from both backends
    after a crash-reclaim: same to_state, reason, from_state, and kind.
    Follows the existing convention of ignoring backend-specific fields
    like exact timestamps.
    """
    # max_attempts=1 → no retry → crashes
    job_id, _wid = await _enqueue_dispatch_any(backend_pair, max_attempts=1)

    # Force lock_expires_at to the past
    expired_at = _now_for(backend_pair) - timedelta(seconds=1)
    await _force_job_state(backend_pair, job_id, lock_expires_at=expired_at)

    await backend_pair.reclaim_expired_locks(
        cancel_grace=timedelta(seconds=30),
        cleanup_grace=timedelta(seconds=10),
    )

    events = await backend_pair.poll_reclaim_events(0, visibility_delay=timedelta(0))
    assert len(events) == 1
    evt = events[0]
    assert evt.kind == "state_change"
    assert evt.detail["to_state"] == "crashed"
    assert evt.detail["reason"] == "lock_expired"
    assert evt.detail["from_state"] == "running"
    assert evt.job_id == job_id


# ── mark_snoozed deadline boundary (delay == remaining_budget) ──


async def test_mark_snoozed_delay_exactly_equal_remaining_budget_fails(
    backend_pair: Backend,
) -> None:
    """mark_snoozed where the EFFECTIVE new_scheduled_at == schedule_to_close
    returns 'scheduled' (boundary: the > check rejects when new_scheduled >
    deadline, and == does not cross the > boundary).

    The effective delay is floored at MIN_DEFERRAL_INTERVAL, so the
    boundary is constructed from the floor: the clock sits exactly one
    floor below the deadline and the zero delay is floored up onto it.

    For InMemory: advance clock to deadline - MIN_DEFERRAL_INTERVAL so
    the floored delay lands exactly on schedule_to_close.
    For PG: schedule_to_close is in the future relative to server-side
    clock_timestamp(), so clock_timestamp() + effective delay(1s) <=
    schedule_to_close → snooze arm fires.
    """
    # Set schedule_to_close in the future relative to the backend's "now"
    deadline = _now_for(backend_pair) + timedelta(hours=12)
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    await _force_job_state(backend_pair, job_id, schedule_to_close=deadline)

    # For InMemory: place the clock one floor below the deadline so the
    # floored zero delay lands exactly on it (==).
    # For PG: no clock manipulation needed - server-side clock_timestamp()
    # < schedule_to_close by 12h.
    if isinstance(backend_pair, InMemoryBackend):
        backend_pair.advance_clock_to(deadline - MIN_DEFERRAL_INTERVAL)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=0),
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    # == boundary: effective new_scheduled_at == schedule_to_close → guard
    # is >, so not rejected
    assert result == "scheduled"


async def test_mark_snoozed_delay_exceeds_deadline_fails(
    backend_pair: Backend,
) -> None:
    """mark_snoozed where new_scheduled_at > schedule_to_close
    returns 'failed'. This is the strict > check.
    """
    # Deadline is 5s from now; delay is 30s → would exceed deadline
    deadline = _now_for(backend_pair) + timedelta(seconds=5)
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    await _force_job_state(backend_pair, job_id, schedule_to_close=deadline)

    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    result = await backend_pair.mark_snoozed(
        job_id,
        wid,
        timedelta(seconds=30),
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )
    assert result == "failed"


# ── write_cancel_request on terminal job returns False ────────────


async def test_write_cancel_request_on_succeeded_job_returns_false(
    backend_pair: Backend,
) -> None:
    """write_cancel_request on a terminal (succeeded) job returns
    False (idempotent no-op).
    """
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    await backend_pair.mark_succeeded(
        job_id, wid, None, attempt=epoch_row.attempt, claim_epoch=epoch_row.claim_epoch
    )

    result = await backend_pair.write_cancel_request(job_id, reason=None)
    assert result is False


async def test_write_cancel_request_on_failed_job_returns_false(
    backend_pair: Backend,
) -> None:
    """write_cancel_request on a terminal (failed) job returns False."""
    job_id, wid = await _enqueue_dispatch_any(backend_pair)
    error_info = ErrorInfo(
        error_class="RuntimeError",
        error_message="fail",
        error_traceback=None,
    )
    epoch_row = await backend_pair.get(job_id)
    assert epoch_row is not None
    await backend_pair.mark_failed_or_retry(
        job_id,
        wid,
        error_info,
        retry_delay=None,
        attempt=epoch_row.attempt,
        claim_epoch=epoch_row.claim_epoch,
    )

    result = await backend_pair.write_cancel_request(job_id, reason=None)
    assert result is False


# ── Dispatch equivalence ───────────────────────────────────────
#
# Parametric tests via backend_pair asserting both backends produce the same
# observable dispatch outcomes for non-concurrent scenarios. Only counts
# and field invariants are asserted - no per-row identity assertions across
# backends (determinism note: PG index scan order is not guaranteed to match
# in-memory sort order when candidates share identical (priority, scheduled_at)).


async def _dispatch_worker_id(backend: Backend) -> UUID:
    """Return a worker_id suitable for dispatch_batch on either backend."""
    if isinstance(backend, InMemoryBackend):
        return backend._worker_id  # type: ignore[reportPrivateUsage] # Why: _worker_id is the canonical worker identity for InMemoryBackend dispatch
    return new_uuid()


def _assert_dispatched_rows(
    rows: list[JobRow],
    *,
    count: int,
    worker_id: UUID,
    status: str = "running",
    attempt: int = 1,
) -> None:
    """Assert count and field invariants on dispatched rows."""
    assert len(rows) == count
    for r in rows:
        assert r.status == status
        assert r.attempt == attempt
        assert r.locked_by_worker == worker_id
        assert r.lock_expires_at is not None


# ── single-actor cap ──────────────────────────────────────────────


async def test_eq1_single_actor_cap(backend_pair: Backend) -> None:
    """register actor with max_concurrent=2, enqueue 5 jobs,
    dispatch with limit=10 → exactly 2 running on both backends."""
    await _set_actor_cap(backend_pair, actor="actor_a", max_concurrent=2)

    for _ in range(5):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=new_job_id(),
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
            )
        )

    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=10, lock_lease=_LOCK_LEASE
    )
    _assert_dispatched_rows(dispatched, count=2, worker_id=wid)

    all_jobs = await backend_pair.list_jobs(JobFilter(limit=100))
    pending = [r for r in all_jobs if r.status == "pending"]
    running = [r for r in all_jobs if r.status == "running"]
    assert len(running) == 2
    assert len(pending) == 3


# ── identity serialization ────────────────────────────────────────


async def test_eq2_identity_serialization(backend_pair: Backend) -> None:
    """enqueue 3 jobs with same (actor, identity_key), max_concurrent=10
    → exactly 1 running on both backends."""
    await _set_actor_cap(backend_pair, actor="actor_a", max_concurrent=10)

    shared_ikey = IdentityKey("idem-key-1")
    for _ in range(3):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=new_job_id(),
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                identity_key=shared_ikey,
            )
        )

    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=10, lock_lease=_LOCK_LEASE
    )
    _assert_dispatched_rows(dispatched, count=1, worker_id=wid)
    assert dispatched[0].identity_key == shared_ikey

    all_jobs = await backend_pair.list_jobs(JobFilter(limit=100))
    running = [r for r in all_jobs if r.status == "running"]
    pending = [r for r in all_jobs if r.status == "pending"]
    assert len(running) == 1
    assert len(pending) == 2


# ── multi-identity, same actor ────────────────────────────────────


async def test_eq3_multi_identity_same_actor(backend_pair: Backend) -> None:
    """enqueue 3 jobs with different identity_keys, max_concurrent=10
    → all 3 dispatch on both backends."""
    await _set_actor_cap(backend_pair, actor="actor_a", max_concurrent=10)

    ikeys = [IdentityKey(f"idem-{i}") for i in range(3)]
    for ikey in ikeys:
        await backend_pair.enqueue(
            EnqueueArgs(
                id=new_job_id(),
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                identity_key=ikey,
            )
        )

    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=10, lock_lease=_LOCK_LEASE
    )
    _assert_dispatched_rows(dispatched, count=3, worker_id=wid)

    dispatched_ikeys = {r.identity_key for r in dispatched}
    assert len(dispatched_ikeys) == 3


# ── unbounded actor ───────────────────────────────────────────────


async def test_eq4_unbounded_actor(backend_pair: Backend) -> None:
    """register max_concurrent=None, enqueue 50 jobs, dispatch limit=20
    → 20 dispatched on both backends."""
    await _set_actor_cap(backend_pair, actor="actor_a", max_concurrent=None)

    for _ in range(50):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=new_job_id(),
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
            )
        )

    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=20, lock_lease=_LOCK_LEASE
    )
    _assert_dispatched_rows(dispatched, count=20, worker_id=wid)


# ── empty queues ──────────────────────────────────────────────────


async def test_eq5_empty_queues(backend_pair: Backend) -> None:
    """dispatch with queues=["nonexistent"] → empty result on both
    backends."""
    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid,
        queues=["nonexistent"],
        limit=10,
        lock_lease=_LOCK_LEASE,
    )
    assert dispatched == []


# ── schedule_to_close filter ──────────────────────────────────────


async def test_eq6_schedule_to_close_filter(backend_pair: Backend) -> None:
    """enqueue one job with schedule_to_close in the past, another with
    no deadline → only the un-deadlined job dispatches on both backends."""
    await _set_actor_cap(backend_pair, actor="actor_a", max_concurrent=10)

    deadlined_id = new_job_id()
    await backend_pair.enqueue(
        EnqueueArgs(
            id=deadlined_id,
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            schedule_to_close=_START - timedelta(hours=10),
        )
    )

    open_id = new_job_id()
    await backend_pair.enqueue(
        EnqueueArgs(
            id=open_id,
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
        )
    )

    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=10, lock_lease=_LOCK_LEASE
    )
    _assert_dispatched_rows(dispatched, count=1, worker_id=wid)
    assert dispatched[0].id == open_id
    assert dispatched[0].schedule_to_close is None


# ── per-actor row-count cap (actor_rank) ──────────────────────────


async def test_eq7_per_actor_row_count_cap(backend_pair: Backend) -> None:
    """register actor A with max_concurrent=2, enqueue 10 jobs for A
    (no other actors), dispatch limit=20 → exactly 2 dispatch. The
    actor_rank window function caps the per-batch dispatch count to
    max_concurrent - in_flight even when the boolean gate alone would let
    all 10 pass."""
    await _set_actor_cap(backend_pair, actor="A", max_concurrent=2)

    for _ in range(10):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=new_job_id(),
                actor="A",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
            )
        )

    wid = await _dispatch_worker_id(backend_pair)
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid, queues=["default"], limit=20, lock_lease=_LOCK_LEASE
    )
    _assert_dispatched_rows(dispatched, count=2, worker_id=wid)


# ── Indefinite-tier equivalence: enqueue → fail → re-dispatch → succeed ──


async def test_indefinite_tier_fail_retry_succeed(backend_pair: Backend) -> None:
    """Indefinite-tier cross-backend equivalence: enqueue a job with
    schedule_to_close in the future, dispatch, fail via mark_failed_or_retry
    with a retry delay, re-dispatch, and succeed. Validates both
    backends produce consistent row state across the indefinite retry cycle."""
    from taskq.backend._protocol import ErrorInfo as _ErrorInfo
    from taskq.retry import RetryPolicy as _RetryPolicy

    # Set schedule_to_close in the future so the job doesn't deadline
    deadline = _now_for(backend_pair) + timedelta(hours=2)
    job_id, wid = await _enqueue_dispatch_any(
        backend_pair,
        retry_kind="indefinite",
    )
    await _force_job_state(backend_pair, job_id, schedule_to_close=deadline)

    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.attempt == 1
    assert row.status == "running"

    error_info = _ErrorInfo(
        error_class="RuntimeError",
        error_message="temporary failure",
        error_traceback=None,
    )
    policy = _RetryPolicy(kind="indefinite", time_budget=timedelta(hours=2), jitter=0.0)
    from taskq.retry import compute_backoff as _compute_backoff

    # The decision payload is a delay - the backend's own clock derives
    # scheduled_at from it (single arbiter).
    retry_delay = _compute_backoff(policy, 1)
    row_after = await backend_pair.mark_failed_or_retry(
        job_id, wid, error_info, retry_delay, attempt=row.attempt, claim_epoch=row.claim_epoch
    )
    assert row_after.status == "scheduled"
    assert row_after.attempt == 1

    # Advance/promote: force scheduled_at to the past for PG, advance fake
    # clock for InMemory, then call scheduled_to_pending.
    await _advance_and_promote(
        backend_pair, _now_for(backend_pair) + retry_delay + timedelta(seconds=1)
    )
    dispatched = await backend_pair.dispatch_batch(
        worker_id=wid,
        queues=["default"],
        limit=1,
        lock_lease=_LOCK_LEASE,
    )
    assert len(dispatched) == 1
    assert dispatched[0].attempt == 2
    assert dispatched[0].status == "running"

    await backend_pair.mark_succeeded(
        job_id,
        wid,
        {"ok": True},
        attempt=dispatched[0].attempt,
        claim_epoch=dispatched[0].claim_epoch,
    )
    row = await backend_pair.get(job_id)
    assert row is not None
    assert row.status == "succeeded"
    assert row.attempt == 2


# ── multi-status and unfinished meta-filter equivalence ────────────────


_ALL_STATUSES: tuple[JobStatus, ...] = (
    "pending",
    "scheduled",
    "running",
    "succeeded",
    "failed",
    "cancelled",
    "crashed",
    "abandoned",
)


@pytest_asyncio.fixture
async def all_statuses_seeded(backend_pair: Backend) -> dict[str, JobId]:
    """Enqueue one job per JobStatus value (all 8) for ``actor_a`` with
    descending priorities, force non-pending statuses via
    ``_force_job_state``, and return a mapping of status string → JobId.

    Priorities are unique and descending (70 … 0) so the default
    ``list_jobs`` ordering (priority DESC, scheduled_at ASC, id ASC) is
    deterministic across both backends.
    """
    ids: dict[str, JobId] = {}
    for i, status in enumerate(_ALL_STATUSES):
        priority = (len(_ALL_STATUSES) - 1 - i) * 10
        jid = new_job_id()
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=priority,
            )
        )
        ids[status] = jid
        if status != "pending":
            await _force_job_state(backend_pair, jid, status=status)
    return ids


async def test_eq_multi_status_filter(
    backend_pair: Backend,
    all_statuses_seeded: dict[str, JobId],
) -> None:
    """Query with status=['pending', 'running'] - both backends must
    return exactly the pending and running job ids.
    """
    ids = all_statuses_seeded
    rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", status=["pending", "running"], limit=100)
    )
    returned_ids = {r.id for r in rows}
    assert returned_ids == {ids["pending"], ids["running"]}


async def test_eq_active_true_filter(
    backend_pair: Backend,
    all_statuses_seeded: dict[str, JobId],
) -> None:
    """Query with unfinished=True - both backends must return exactly the
    non-terminal job ids (pending, scheduled, running).
    """
    ids = all_statuses_seeded
    rows = await backend_pair.list_jobs(JobFilter(actor="actor_a", unfinished=True, limit=100))
    returned_ids = {r.id for r in rows}
    assert returned_ids == {ids[s] for s in ACTIVE_STATUSES}


async def test_eq_full_state_coverage_status_and_active(
    backend_pair: Backend,
    all_statuses_seeded: dict[str, JobId],
) -> None:
    """For every one of the 8 JobStatus values, a single-status filter
    returns exactly that one job. unfinished=True returns the 3 non-terminal
    ids; unfinished=False returns the 5 terminal ids.
    """
    ids = all_statuses_seeded

    for status in _ALL_STATUSES:
        rows = await backend_pair.list_jobs(JobFilter(actor="actor_a", status=status, limit=100))
        assert {r.id for r in rows} == {ids[status]}, (
            f"single-status filter for {status!r} returned wrong ids"
        )

    active_rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", unfinished=True, limit=100)
    )
    assert {r.id for r in active_rows} == {ids[s] for s in ACTIVE_STATUSES}

    terminal_rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", unfinished=False, limit=100)
    )
    assert {r.id for r in terminal_rows} == {ids[s] for s in TERMINAL_STATUSES}


async def test_eq_status_filter_empty_sequence(
    backend_pair: Backend,
    all_statuses_seeded: dict[str, JobId],
) -> None:
    """An empty status sequence (status=[] or status=()) matches no jobs
    on either backend, even though 8 jobs are present for actor_a.
    """
    ids = all_statuses_seeded
    assert len(ids) == len(_ALL_STATUSES)  # sanity: 8 jobs seeded

    rows_list = await backend_pair.list_jobs(JobFilter(actor="actor_a", status=[], limit=100))
    assert rows_list == []

    rows_tuple = await backend_pair.list_jobs(JobFilter(actor="actor_a", status=(), limit=100))
    assert rows_tuple == []


async def test_eq_status_filter_full_sequence(
    backend_pair: Backend,
    all_statuses_seeded: dict[str, JobId],
) -> None:
    """A full status sequence (all 8 JobStatus values) behaves like no
    status filter - returns all 8 seeded job ids for actor_a.
    """
    ids = all_statuses_seeded
    rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", status=list(_ALL_STATUSES), limit=100)
    )
    returned_ids = {r.id for r in rows}
    assert returned_ids == set(ids.values())


async def test_eq_multi_status_cursor_pagination(backend_pair: Backend) -> None:
    """Cursor-paginate a multi-status filter across both backends and
    assert a complete, non-overlapping, correctly-ordered traversal.

    Enqueues 5 jobs with distinct priorities for ``actor_a``, forces a
    mix of statuses so that ``status=['pending', 'running']`` matches a
    strict subset (4 of 5 - the succeeded job at priority 30 is
    excluded), then pages through with ``limit=2``. The combined pages
    must contain every matching id exactly once in
    ``priority DESC, scheduled_at ASC, id ASC`` order - proving PG and
    in-memory produce identical, correct paginated results for a
    multi-status predicate.
    """
    priorities = [50, 40, 30, 20, 10]
    statuses = ["running", "pending", "succeeded", "running", "pending"]
    ids = [new_job_id() for _ in range(5)]

    for jid, pri, st in zip(ids, priorities, statuses, strict=True):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=pri,
            )
        )
        if st != "pending":
            await _force_job_state(backend_pair, jid, status=st)

    # Matching subset: priorities 50, 40, 20, 10 (succeeded at 30 excluded)
    expected_ids = [ids[i] for i, s in enumerate(statuses) if s in ("pending", "running")]

    # Page through with limit=2
    collected: list[JobRow] = []
    cursor: str | None = None
    for _ in range(10):
        page = await backend_pair.list_jobs(
            JobFilter(actor="actor_a", status=["pending", "running"], limit=2, cursor=cursor)
        )
        if not page:
            break
        collected.extend(page)
        cursor = encode_cursor(page[-1].priority, page[-1].scheduled_at, page[-1].id)

    # Every matching id appears exactly once, in correct global order
    returned_ids = [r.id for r in collected]
    assert returned_ids == expected_ids
    assert len(returned_ids) == len(set(returned_ids))


async def test_eq_status_filter_duplicate_statuses(
    backend_pair: Backend,
    all_statuses_seeded: dict[str, JobId],
) -> None:
    """Duplicate statuses in the sequence are harmless - the result is the
    same union (in the same order) as the deduplicated form on both
    backends."""
    ids = all_statuses_seeded
    rows = await backend_pair.list_jobs(
        JobFilter(
            actor="actor_a",
            status=["running", "pending", "running", "pending"],
            limit=100,
        )
    )
    # Seeded priorities: pending=70, running=50 - exact order, not just set.
    assert [r.id for r in rows] == [ids["pending"], ids["running"]]


async def test_eq_zero_limit_returns_no_rows(backend_pair: Backend) -> None:
    """``limit=0`` returns no rows on both backends - PG ``LIMIT 0`` and
    the in-memory slice agree."""
    await backend_pair.enqueue(
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
        )
    )
    rows = await backend_pair.list_jobs(JobFilter(actor="actor_a", limit=0))
    assert rows == []


async def test_list_jobs_rejects_invalid_schema_identifier() -> None:
    """``_list_jobs`` interpolates the schema into SQL, so per the
    defence-in-depth invariant (docs/architecture.md §Identifier
    validation) it must re-validate the identifier at the call site and
    raise ``ValueError`` *before* touching the pool - passing ``None`` as
    the pool proves no database access happens first.
    """
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await _list_jobs(None, "0bad;DROP TABLE jobs", JobFilter())  # type: ignore[arg-type]  # Why: validation must precede pool use


async def test_cancel_where_rejects_invalid_schema_identifier() -> None:
    """``_cancel_where`` interpolates the schema into raw SQL, so per the
    defence-in-depth invariant (docs/architecture.md §Identifier
    validation) it must re-validate the identifier at the call site and
    raise ``ValueError`` *before* touching the pool - passing ``None`` as
    the pool proves no database access happens first.
    """
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await _cancel_where(
            None,  # type: ignore[arg-type]  # Why: validation must precede pool use
            "0bad;DROP TABLE jobs",
            JobFilter(),
            None,
        )


# ── order_by tie-break parity ────────────────────────────────────────


async def test_eq_order_by_created_at_desc_ties_break_id_desc(backend_pair: Backend) -> None:
    """PG orders ``created_at DESC, id DESC``. Rows tied on ``created_at``
    must break by ``id DESC`` on both backends.

    The tiebreaker runs WITH the primary column, not against it: a keyset
    cursor is a row-wise tuple comparison, which can only express a page
    seam when every column of the tuple sorts the same way.  ``id`` is
    UUIDv7 and therefore time-ordered, so ``id DESC`` under
    ``created_at DESC`` is also the more natural order -- newest first all
    the way down -- and it is what lets this ordering page at all.
    """
    ids = [new_job_id() for _ in range(4)]
    for jid in ids:
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
            )
        )
    tie_time = _START + timedelta(hours=1)
    for jid in ids:
        await _force_job_state(backend_pair, jid, created_at=tie_time)

    rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", order_by=JobSortField.CREATED_AT_DESC, limit=10)
    )
    assert [r.id for r in rows] == sorted(ids, reverse=True)


async def test_eq_order_by_finished_at_desc_ties_break_id_desc(backend_pair: Backend) -> None:
    """PG orders ``finished_at DESC NULLS last, id DESC``. Ties among
    finished rows *and* among unfinished (NULL) rows must break by
    ``id DESC`` on both backends -- with the primary column, so the seam
    stays a single row-wise comparison (see the CREATED_AT_DESC case)."""
    finished_ids = [new_job_id() for _ in range(2)]
    unfinished_ids = [new_job_id() for _ in range(2)]
    for jid in (*finished_ids, *unfinished_ids):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
            )
        )
    tie_time = _START + timedelta(hours=1)
    for jid in finished_ids:
        await _force_job_state(backend_pair, jid, finished_at=tie_time)

    rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", order_by=JobSortField.FINISHED_AT_DESC, limit=10)
    )
    assert [r.id for r in rows] == [
        *sorted(finished_ids, reverse=True),
        *sorted(unfinished_ids, reverse=True),
    ]


# ── cursor pagination: ties and mid-pagination mutation ────────────────


async def test_eq_cursor_pagination_ties_on_default_sort_key(backend_pair: Backend) -> None:
    """Jobs tied on ``(priority, scheduled_at)`` sort by ``id ASC`` and
    paginate without skips or duplicates - the cursor's id tie-breaker
    works identically on both backends."""
    ids = [new_job_id() for _ in range(5)]
    for jid in ids:
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=0,
            )
        )
    expected = sorted(ids)

    collected: list[JobId] = []
    cursor: str | None = None
    for _ in range(10):
        page = await backend_pair.list_jobs(JobFilter(actor="actor_a", limit=2, cursor=cursor))
        if not page:
            break
        collected.extend(r.id for r in page)
        cursor = encode_cursor(page[-1].priority, page[-1].scheduled_at, page[-1].id)

    assert collected == expected
    assert len(collected) == len(set(collected))


async def test_eq_cursor_stable_when_rows_change_status_mid_pagination(
    backend_pair: Backend,
) -> None:
    """Keyset cursors stay consistent when rows change status between page
    fetches: a row that stops matching drops out of later pages, a row
    that keeps matching under a new status still appears, and stable rows
    are neither skipped nor duplicated - identically on both backends."""
    priorities = [50, 40, 30, 20, 10]
    ids = [new_job_id() for _ in range(5)]
    for jid, pri in zip(ids, priorities, strict=True):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=pri,
            )
        )

    page1 = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", status=["pending", "running"], limit=2)
    )
    assert [r.id for r in page1] == ids[:2]  # priorities 50, 40

    # Mid-pagination mutations: p30 keeps matching under a new status
    # (running), p20 stops matching (succeeded).
    await _force_job_state(backend_pair, ids[2], status="running")
    await _force_job_state(backend_pair, ids[3], status="succeeded")

    cursor = encode_cursor(page1[-1].priority, page1[-1].scheduled_at, page1[-1].id)
    page2 = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", status=["pending", "running"], limit=2, cursor=cursor)
    )
    # p30 (now running) and p10 (still pending); p20 dropped out.
    assert [r.id for r in page2] == [ids[2], ids[4]]

    cursor2 = encode_cursor(page2[-1].priority, page2[-1].scheduled_at, page2[-1].id)
    page3 = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", status=["pending", "running"], limit=2, cursor=cursor2)
    )
    assert page3 == []


# ── unfinished meta-filter: cursor pagination and non-default order_by ──


async def test_eq_active_true_cursor_pagination(backend_pair: Backend) -> None:
    """Cursor-paginate ``unfinished=True`` across both backends: exactly the
    non-terminal jobs are returned, in keyset order, with no skips or
    duplicates; terminal jobs never leak through."""
    priorities = [10, 8, 5, 3, 1]
    statuses = ["pending", "scheduled", "running", "pending", "scheduled"]
    ids = [new_job_id() for _ in range(5)]
    for jid, pri, st in zip(ids, priorities, statuses, strict=True):
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=pri,
            )
        )
        if st != "pending":
            await _force_job_state(backend_pair, jid, status=st)

    # Terminal jobs that must never appear in unfinished=True results.
    for st in ("succeeded", "failed", "cancelled"):
        jid = new_job_id()
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                priority=99,
            )
        )
        await _force_job_state(backend_pair, jid, status=st)

    collected: list[JobRow] = []
    cursor: str | None = None
    for _ in range(10):
        page = await backend_pair.list_jobs(
            JobFilter(actor="actor_a", unfinished=True, limit=2, cursor=cursor)
        )
        if not page:
            break
        collected.extend(page)
        cursor = encode_cursor(page[-1].priority, page[-1].scheduled_at, page[-1].id)

    returned_ids = [r.id for r in collected]
    assert returned_ids == ids
    assert len(returned_ids) == len(set(returned_ids))


async def test_eq_active_true_with_created_at_desc(backend_pair: Backend) -> None:
    """``unfinished=True`` combined with ``order_by=CREATED_AT_DESC`` returns
    only non-terminal jobs, newest-created first, identically on both
    backends - terminal jobs are excluded entirely, not just re-sorted."""
    t0 = _START
    oldest_active = new_job_id()
    middle_active = new_job_id()
    newest_active = new_job_id()
    old_terminal = new_job_id()
    new_terminal = new_job_id()
    created_map = {
        oldest_active: t0,
        middle_active: t0 + timedelta(minutes=10),
        newest_active: t0 + timedelta(minutes=20),
        old_terminal: t0 + timedelta(minutes=5),
        new_terminal: t0 + timedelta(minutes=15),
    }
    status_map = {
        oldest_active: "pending",
        middle_active: "running",
        newest_active: "scheduled",
        old_terminal: "succeeded",
        new_terminal: "failed",
    }
    for jid, created_at in created_map.items():
        await backend_pair.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
            )
        )
        await _force_job_state(backend_pair, jid, created_at=created_at, status=status_map[jid])

    rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", unfinished=True, order_by=JobSortField.CREATED_AT_DESC, limit=10)
    )
    assert [r.id for r in rows] == [newest_active, middle_active, oldest_active]


# ── enqueue_batch_fast: no conflict arbiter - duplicates abort the batch ──


async def test_enqueue_batch_fast_intra_batch_duplicate_aborts_entire_batch(
    backend_pair: Backend,
) -> None:
    """D7 parity pin: COPY has no ON CONFLICT arbiter, so a duplicate
    ``idempotency_key`` WITHIN one batch violates the unique index and
    aborts the ENTIRE batch - all-or-nothing, nothing written, and both
    backends surface the typed ``DuplicateIdempotencyKeyError`` (the
    classification fix; the raw ``asyncpg.UniqueViolationError`` is the
    unguarded shape).
    An InMemory mirror that silently deduplicates item-by-item and
    returns a count that includes rows PG would never have written
    (count=2 for a batch whose every row PG would have rejected)."""
    key = f"dup-intra-{new_uuid()}"
    args_list = [
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            idempotency_key=key,
        ),
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            idempotency_key=key,
        ),
    ]

    with pytest.raises(DuplicateIdempotencyKeyError):
        await backend_pair.enqueue_batch_fast(args_list)

    # All-or-nothing: no row from the batch survived.
    rows = await backend_pair.list_jobs(JobFilter(actor="actor_a", limit=100))
    assert all(r.idempotency_key != key for r in rows), (
        "the aborted batch must leave no rows behind"
    )


async def test_enqueue_batch_fast_existing_key_aborts_entire_batch(
    backend_pair: Backend,
) -> None:
    """D7 parity pin, cross-call shape: a batch-fast item whose
    ``(idempotency_scope, idempotency_key)`` already exists from an earlier
    write aborts the whole batch on PG (COPY cannot dedupe) with the typed
    ``DuplicateIdempotencyKeyError``; the InMemory mirror must agree
    instead of silently returning the stored row's count."""
    key = f"dup-existing-{new_uuid()}"
    first = EnqueueArgs(
        id=new_job_id(),
        actor="actor_a",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        idempotency_key=key,
    )
    await backend_pair.enqueue(first)

    batch = [
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            idempotency_key=f"{key}-fresh",
        ),
        # Reuses the stored key under the same scope.
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            idempotency_key=key,
        ),
    ]
    with pytest.raises(DuplicateIdempotencyKeyError):
        await backend_pair.enqueue_batch_fast(batch)

    # All-or-nothing: the fresh item must not have been written either.
    rows = await backend_pair.list_jobs(JobFilter(actor="actor_a", limit=100))
    keys = {r.idempotency_key for r in rows}
    assert key in keys  # the earlier, valid write survives
    assert f"{key}-fresh" not in keys, "the aborted batch must leave no rows behind"


async def test_enqueue_batch_fast_count_is_items_written(backend_pair: Backend) -> None:
    """D7 parity pin, count semantics: on success the count is exactly the
    number of items - this path never deduplicates, so the count never
    includes pre-existing rows (the InMemory mirror includes them and
    is wrong)."""
    args_list = [
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={"i": i},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
        )
        for i in range(3)
    ]
    count = await backend_pair.enqueue_batch_fast(args_list)
    assert count == 3


async def test_single_enqueue_cap_preflight_precedes_retirement_refusal(
    backend_pair: Backend,
) -> None:
    """A capped single enqueue reports its cap before reaching the INSERT fence."""
    await backend_pair.set_queue_retiring("retiring_q", True)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="actor_a",
        queue="retiring_q",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        max_pending=0,
    )

    with pytest.raises(MaxPendingExceededError):
        await backend_pair.enqueue(args)

    assert await backend_pair.get(args.id) is None


async def test_single_enqueue_terminal_batch_preflight_precedes_retirement_refusal(
    backend_pair: Backend,
) -> None:
    """A terminal batch refuses membership before the INSERT fence runs."""
    from taskq.exceptions import BatchIdExistsError

    batch_id = new_uuid()
    await backend_pair.create_batch(batch_id, "default", 0, None, None, None)
    await backend_pair.complete_batch(batch_id)
    await backend_pair.set_queue_retiring("default", True)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="actor_a",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        metadata={"batch_id": str(batch_id)},
    )

    with pytest.raises(BatchIdExistsError):
        await backend_pair.enqueue(args)

    assert await backend_pair.get(args.id) is None


async def test_single_enqueue_singleton_preflight_precedes_retirement_refusal(
    backend_pair: Backend,
) -> None:
    """A singleton preflight reports the existing row before the INSERT fence."""
    from taskq.exceptions import SingletonCollisionError

    existing = EnqueueArgs(
        id=new_job_id(),
        actor="actor_a",
        queue="singleton_q",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        metadata={"singleton": True},
    )
    await backend_pair.enqueue(existing)
    await backend_pair.set_queue_retiring("singleton_q", True)
    duplicate = EnqueueArgs(
        id=new_job_id(),
        actor="actor_a",
        queue="singleton_q",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        metadata={"singleton": True},
    )

    with pytest.raises(SingletonCollisionError):
        await backend_pair.enqueue(duplicate)

    assert await backend_pair.get(duplicate.id) is None


@pytest.mark.parametrize("method_name", ["enqueue_batch", "enqueue_batch_fast"])
@pytest.mark.parametrize("retiring_first", [False, True], ids=["duplicate_first", "retiring_first"])
async def test_batch_retirement_preserves_row_order_against_other_violations(
    backend_pair: Backend,
    method_name: str,
    retiring_first: bool,
) -> None:
    """The first defective row determines the error on both batch tiers."""
    from asyncpg import UniqueViolationError

    from taskq.exceptions import QueueRetiringError

    existing = await backend_pair.enqueue(
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
        )
    )
    await backend_pair.set_queue_retiring("retiring_q", True)
    duplicate = EnqueueArgs(
        id=existing.id,
        actor="actor_a",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    retiring = EnqueueArgs(
        id=new_job_id(),
        actor="actor_b",
        queue="retiring_q",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    batch = [retiring, duplicate] if retiring_first else [duplicate, retiring]

    with pytest.raises(QueueRetiringError if retiring_first else UniqueViolationError):
        await getattr(backend_pair, method_name)(batch)

    assert await backend_pair.get(retiring.id) is None


async def test_enqueue_batch_fast_multi_defect_batch_raises_payload_validation(
    backend_pair: Backend,
) -> None:
    """D7 parity pin, defect-ordering: a batch carrying both a NUL-bearing
    payload and a duplicate (scope, key) pair must raise the same typed
    error on both backends - PayloadValidationError, because PG's fast
    path serializes every item in the build loop (NUL guard) before the
    pre-COPY cap count and long before the COPY's duplicate violation.
    The InMemory mirror checks duplicates in the same order as PG, never
    first — a mirror that checks duplicates first raises
    DuplicateIdempotencyKeyError in memory where PG raises
    PayloadValidationError on PG - a multi-defect batch could pass app
    tests and break on the first real enqueue."""
    from taskq.exceptions import PayloadValidationError

    key = f"dup-multi-defect-{new_uuid()}"
    args_list = [
        # The NUL-bearing item: on PG the build loop's item_jsonb_param
        # rejects the whole batch before anything is written.
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={"text": "bad\x00nul"},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
        ),
        # The duplicate pair: would abort the COPY on PG if the batch ever
        # reached it - the ordering pin is that it must not be reached.
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            idempotency_key=key,
        ),
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            idempotency_key=key,
        ),
    ]

    with pytest.raises(PayloadValidationError):
        await backend_pair.enqueue_batch_fast(args_list)

    # All-or-nothing: no row from the batch survived on either backend.
    rows = await backend_pair.list_jobs(JobFilter(actor="actor_a", limit=100))
    assert all(r.idempotency_key != key for r in rows), (
        "the rejected batch must leave no rows behind"
    )


async def test_enqueue_batch_fast_multi_defect_batch_raises_cap_before_duplicate(
    backend_pair: Backend,
) -> None:
    """D7 parity pin, cap-vs-duplicate ordering under the per-actor
    partition: a batch whose sole actor is over cap is refused as a whole
    group before the COPY ever sees the duplicate violation - the caller
    sees BatchMaxPendingExceededError naming the actor and every item
    index, and the duplicate pair is never reached (it is also
    cap-discounted on both tiers, consuming no capacity, so the cap
    verdict depends only on the fresh items). PG's fast path runs the
    pre-COPY cap partition before the COPY; the mirror checks in the
    same order."""
    from taskq.exceptions import BatchMaxPendingExceededError

    key = f"dup-cap-order-{new_uuid()}"
    args_list = [
        # Three fresh items against a cap of 2: the cap verdict is decided
        # by these, regardless of the duplicate below.
        *(
            EnqueueArgs(
                id=new_job_id(),
                actor="actor_a",
                queue="default",
                payload={"i": i},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START,
                max_pending=2,
            )
            for i in range(3)
        ),
        # The duplicate pair: cap-discounted, but would abort the COPY if
        # the batch reached it - the pin is that the cap refusal comes
        # first on both backends.
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            max_pending=2,
            idempotency_key=key,
        ),
        EnqueueArgs(
            id=new_job_id(),
            actor="actor_a",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_START,
            max_pending=2,
            idempotency_key=key,
        ),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as excinfo:
        await backend_pair.enqueue_batch_fast(args_list)

    err = excinfo.value
    assert err.admitted_count == 0, "every item belongs to the over-cap actor"
    assert set(err.refused_indices) == {"actor_a"}
    assert sorted(err.refused_indices["actor_a"]) == [0, 1, 2, 3, 4]

    rows = await backend_pair.list_jobs(JobFilter(actor="actor_a", limit=100))
    assert all(r.idempotency_key != key for r in rows), (
        "the refused batch must leave no rows behind"
    )


# ── keyset pagination under every ordering ─────────────────────────────
#
# The assertion that matters is completeness, not shape: page the whole
# set with a limit smaller than it and require the concatenated pages to
# equal the unpaged listing element for element.  That catches an
# off-by-one at a seam (a duplicate), a tiebreaker that is not part of
# the sort key (a dropped row) and a cursor whose order disagrees with
# the ORDER BY (a reordering) in one comparison.
#
# The seed is deliberately degenerate: half the rows share one
# ``created_at`` (PG's ``now()`` is the transaction timestamp, so a batch
# enqueue stamps them identically), two share one ``finished_at``, and
# most have ``finished_at is NULL`` -- the nulls last range that a naive
# tuple comparison against a NULL cursor value silently drops.

_ORDER_BYS: tuple[JobSortField | None, ...] = (
    None,
    JobSortField.SCHEDULED_AT_ASC,
    JobSortField.CREATED_AT_DESC,
    JobSortField.FINISHED_AT_DESC,
)

_PAGE_LIMIT = 3
_SEEDED_JOBS = 8


async def _seed_for_ordering(backend: Backend) -> list[JobId]:
    """Seed ``_SEEDED_JOBS`` jobs whose every sort column has ties."""
    ids = [new_job_id() for _ in range(_SEEDED_JOBS)]
    for i, jid in enumerate(ids):
        await backend.enqueue(
            EnqueueArgs(
                id=jid,
                actor="actor_a",
                queue="default",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_START + timedelta(minutes=i // 2),
                priority=i % 3,
            )
        )
    tie = _START + timedelta(hours=1)
    for i, jid in enumerate(ids):
        overrides: dict[str, object] = {
            # Half the rows collapse onto one instant: the id tiebreaker
            # alone has to carry the ordering there.
            "created_at": tie if i < _SEEDED_JOBS // 2 else tie + timedelta(minutes=i),
        }
        if i % 3 == 0:
            overrides["finished_at"] = tie + timedelta(minutes=i % 2)
        await _force_job_state(backend, jid, **overrides)
    return ids


async def _page_all(backend: Backend, order_by: JobSortField | None, *, limit: int) -> list[JobId]:
    from taskq.backend._cursor import encode_job_cursor

    seen: list[JobId] = []
    cursor: str | None = None
    for _ in range(_SEEDED_JOBS + 2):  # bounded: a non-advancing cursor must not hang
        page = await backend.list_jobs(
            JobFilter(actor="actor_a", limit=limit, cursor=cursor, order_by=order_by)
        )
        if not page:
            break
        seen.extend(r.id for r in page)
        cursor = encode_job_cursor(page[-1], order_by)
    return seen


@pytest.mark.parametrize("order_by", _ORDER_BYS)
async def test_eq_every_ordering_pages_over_the_whole_set(
    backend_pair: Backend, order_by: JobSortField | None
) -> None:
    ids = await _seed_for_ordering(backend_pair)

    unpaged = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", limit=_SEEDED_JOBS * 2, order_by=order_by)
    )
    seen = await _page_all(backend_pair, order_by, limit=_PAGE_LIMIT)

    assert len(seen) == len(set(seen)), "a job was returned on two pages"
    assert set(seen) == set(ids), "a job was never returned on any page"
    assert seen == [r.id for r in unpaged], "paging reordered the result"


@pytest.mark.parametrize("order_by", _ORDER_BYS)
async def test_eq_paging_is_stable_when_the_sort_column_is_one_value(
    backend_pair: Backend, order_by: JobSortField | None
) -> None:
    """Collapse every sort column to a single value: the id tiebreaker is
    then the entire ordering, which is where a tiebreaker running against
    the primary column stops being expressible as a cursor."""
    ids = await _seed_for_ordering(backend_pair)
    flat = _START + timedelta(hours=2)
    for jid in ids:
        await _force_job_state(
            backend_pair,
            jid,
            created_at=flat,
            scheduled_at=flat,
            finished_at=flat,
            priority=5,
        )

    unpaged = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", limit=_SEEDED_JOBS * 2, order_by=order_by)
    )
    seen = await _page_all(backend_pair, order_by, limit=_PAGE_LIMIT)

    assert len(seen) == len(set(seen))
    assert seen == [r.id for r in unpaged]


async def test_eq_finished_at_paging_covers_the_null_range(backend_pair: Backend) -> None:
    """``finished_at DESC NULLS last`` puts the unfinished rows after every
    finished one.  A page turn whose seam is a NULL cursor value must keep
    walking that range instead of comparing against NULL and dropping it."""
    ids = await _seed_for_ordering(backend_pair)

    seen = await _page_all(backend_pair, JobSortField.FINISHED_AT_DESC, limit=_PAGE_LIMIT)

    rows = await backend_pair.list_jobs(
        JobFilter(actor="actor_a", limit=_SEEDED_JOBS * 2, order_by=JobSortField.FINISHED_AT_DESC)
    )
    unfinished = [r.id for r in rows if r.finished_at is None]
    assert unfinished, "seed must contain finished_at IS NULL rows"
    assert set(seen) == set(ids)
    assert set(unfinished) <= set(seen), "the NULL range was never paged into"


# ── singleton Layer 2 (the jobs_singleton_uniq constraint twin) ──────


async def test_eq_singleton_layer2_refuses_when_preflight_misses(
    backend_pair: Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both backends refuse the second singleton INSERT when the Layer 1
    preflight misses, with the same outcome shape: one enqueue wins, the
    other raises SingletonCollisionError carrying blocking_job_id=None and
    retry_after=None (the Layer 2 catch shape, not a dedup return and not
    the preflight's blocking-id shape).

    Layer 1 is neutralized per backend the way each backend exposes the
    preflight seam: PG's ``_sql.singleton_preflight`` is rewritten to a
    WHERE FALSE query (the race window the constraint exists for), the
    memory twin's ``_singleton_preflight_row`` is patched to None. What
    must survive the neutralization is Layer 2 - PG's jobs_singleton_uniq
    partial unique index converting its UniqueViolationError at INSERT
    time, and the memory backend's insert-time re-check of the same
    predicate. A backend without the Layer 2 twin admits both inserts
    here; this test is the cross-backend pin that neither does.
    """
    from taskq.exceptions import SingletonCollisionError

    actor = "eq_singleton_layer2_actor"
    if isinstance(backend_pair, InMemoryBackend):
        backend_pair.register_actor_config(actor=actor)
        monkeypatch.setattr(backend_pair, "_singleton_preflight_row", lambda args: None)
    else:
        schema: str = backend_pair._schema_name  # type: ignore[reportPrivateUsage] # Why: PG-path preflight seam, mirrors test_singleton's monkeypatch of the same template
        monkeypatch.setattr(
            backend_pair,
            "_sql",
            replace(
                backend_pair._sql,  # type: ignore[reportPrivateUsage]
                singleton_preflight=(
                    f'SELECT id, schedule_to_close FROM "{schema}".jobs '
                    f"WHERE actor = $1 AND FALSE LIMIT 1"
                ),
            ),
        )

    async def _enqueue() -> str:
        try:
            await backend_pair.enqueue(
                EnqueueArgs(
                    id=new_job_id(),
                    actor=actor,
                    queue="default",
                    payload={},
                    max_attempts=3,
                    retry_kind="transient",
                    # None = immediate: the backend stamps the clock and
                    # decides status in the same statement, so the row is
                    # live (the index predicate's statuses) on either
                    # backend.
                    scheduled_at=None,
                    metadata={"singleton": True},
                )
            )
            return "enqueued"
        except SingletonCollisionError as exc:
            assert exc.blocking_job_id is None
            assert exc.retry_after is None
            assert exc.actor == actor
            return "refused"

    results = await asyncio.gather(_enqueue(), _enqueue())
    assert results.count("enqueued") == 1
    assert results.count("refused") == 1
