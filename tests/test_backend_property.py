"""Property tests for backend dispatch and terminal-write behaviour.

Hypothesis strategies generate arbitrary enqueue/dispatch/terminal/list
sequences. :func:`test_property_operation_sequence_memory` replays them
against a fresh ``InMemoryBackend`` per example;
:func:`test_property_operation_sequence_postgres` replays the same
operation shape against a real ``PostgresBackend``, truncating the schema
and re-registering the actors inside every example so no generated run
inherits the previous one's rows.

Both tests drive the backends exclusively through the public protocol
surface (``enqueue``/``dispatch_batch``/``mark_succeeded``/``get``/
``get_attempts``/``list_jobs``) and share one invariant set: every claim
round draws from a disjoint job set, claimed rows come back running under
the claiming worker's fence, the first terminal write on a live claim
succeeds, a second terminal write on the same job no-ops, and a final
full-width round never re-claims a running or terminal job.

The dispatch-ordering property asserts the claimed SET - the top
``limit`` jobs under ``(pending_rank, -priority, scheduled_at, id)`` -
matching the contract pinned in ``tests/test_in_memory_dispatch_parity.py``:
``UPDATE ... RETURNING`` owes no row order, so selection, not sequence,
is the observable.
"""

from datetime import UTC, datetime, timedelta
from typing import NamedTuple
from uuid import UUID

import asyncpg
import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

from taskq._ids import new_job_id, new_uuid
from taskq.backend import EnqueueArgs, JobFilter
from taskq.backend._cursor import encode_job_cursor
from taskq.backend._protocol import Backend, JobId, JobRow
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.pg import reset_schema

# ── Constants ──────────────────────────────────────────────────────────

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LOCK_LEASE = timedelta(seconds=60)
# Page bound for public reads; far above any generated job population.
_READ_LIMIT = 100

_ACTOR_NAMES = ["actor_a", "actor_b"]
_RETRY_KINDS = ["transient", "indefinite", "non_retryable"]

# ── Strategies ─────────────────────────────────────────────────────────

enqueue_args_strategy = st.builds(
    lambda actor, priority, max_attempts, retry_kind, scheduled_at: EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue="default",
        payload={"generated": True},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=scheduled_at,
        priority=priority,
    ),
    actor=st.sampled_from(_ACTOR_NAMES),
    priority=st.integers(min_value=0, max_value=10),
    max_attempts=st.integers(min_value=1, max_value=5),
    retry_kind=st.sampled_from(_RETRY_KINDS),
    # Every job is enqueued at or before the backend clock's now (the
    # memory backend's FakeClock sits at _START, PG compares against the
    # real wall clock), so dispatch eligibility is strategy-controlled,
    # never clock luck - and the scheduled_at tiebreak in the fairness
    # ordering is actually exercised.
    scheduled_at=st.integers(min_value=0, max_value=120).map(
        lambda seconds: _START - timedelta(seconds=seconds)
    ),
)

_operation_strategy = st.one_of(
    # ("enqueue", EnqueueArgs)
    st.tuples(st.just("enqueue"), enqueue_args_strategy),
    # ("dispatch", limit: int)
    st.tuples(st.just("dispatch"), st.integers(min_value=1, max_value=10)),
    # ("terminal_succeed", job_index: int)
    st.tuples(
        st.just("terminal_succeed"),
        st.integers(min_value=0, max_value=9),
    ),
    # ("list_jobs", limit)
    st.tuples(
        st.just("list_jobs"),
        st.integers(min_value=1, max_value=10),
    ),
)

_operation_sequence_memory = st.lists(_operation_strategy, min_size=1, max_size=20)
_postgres_operation_sequence = st.lists(_operation_strategy, min_size=1, max_size=8)

# Random sequences need not contain a successful claim and terminal write.
# Pin one complete round trip so those oracles execute on every run.
_CLAIM_AND_SUCCEED_SEQUENCE: list[tuple[str, object]] = [
    (
        "enqueue",
        EnqueueArgs(
            id=JobId(UUID("018f2f7a-9a4b-7c8d-9e0f-123456789abc")),
            actor="actor_a",
            queue="default",
            payload={"generated": True},
            max_attempts=1,
            retry_kind="transient",
            scheduled_at=_START,
        ),
    ),
    ("dispatch", 1),
    ("terminal_succeed", 0),
    ("dispatch", 1),
]


class ClaimFence(NamedTuple):
    """The claimed row's public fence fields a terminal write must present."""

    worker_id: UUID
    attempt: int
    claim_epoch: int


# ── Shared oracles ─────────────────────────────────────────────────────


def _list_ordering_key(row: JobRow) -> tuple[int, datetime, JobId]:
    """The default ``list_jobs`` ordering key: priority DESC, scheduled_at ASC, id ASC."""
    return (-row.priority, row.scheduled_at, row.id)


def _expected_claimed_set(jobs: list[EnqueueArgs], limit: int) -> set[JobId]:
    """The top-*limit* job ids under the dispatch fairness ordering.

    ``pending_rank`` is each job's per-actor rank under
    ``(-priority, scheduled_at, id)``; the claimed set is the top ``limit``
    jobs by ``(pending_rank, -priority, scheduled_at, id)``. On a fresh
    backend no actor has ever claimed, so the claim-recency rotation
    tiebreak is inert and this ordering is total.
    """
    by_actor: dict[str, list[EnqueueArgs]] = {}
    for args in jobs:
        by_actor.setdefault(args.actor, []).append(args)

    ranked: list[tuple[int, int, datetime, JobId]] = []
    for actor_jobs in by_actor.values():
        actor_jobs.sort(key=lambda a: (-a.priority, a.scheduled_at, a.id))
        for rank, args in enumerate(actor_jobs, 1):
            ranked.append((rank, -args.priority, args.scheduled_at, args.id))
    ranked.sort()
    return {job_id for _, _, _, job_id in ranked[:limit]}


def _fresh_memory_backend() -> InMemoryBackend:
    """A fresh in-memory backend with the strategy's actors registered.

    Dispatch candidates come FROM the actor_config registry on both
    backends (PG's per_actor_capacity CTE), so an unregistered actor's
    jobs would silently never claim.
    """
    backend = InMemoryBackend(clock=FakeClock(_START))
    for actor in _ACTOR_NAMES:
        backend.register_actor_config(actor=actor)
    return backend


async def _claim_round(backend: Backend, limit: int, claimed: dict[JobId, UUID]) -> None:
    """One dispatch round with a fresh worker id, recording its claims.

    Asserts the round's rows are first-time claims under the claiming
    worker's fence: claimed sets stay disjoint across rounds, so no job is
    ever dispatched twice.
    """
    pending = await backend.list_jobs(
        JobFilter(status="pending", queue="default", limit=_READ_LIMIT)
    )
    worker_id = new_uuid()
    rows = await backend.dispatch_batch(worker_id, ["default"], limit, _LOCK_LEASE)
    assert len(rows) == min(limit, len(pending)), (
        f"dispatch claimed {len(rows)} jobs with {len(pending)} due pending jobs "
        f"and a round limit of {limit}"
    )
    for row in rows:
        assert row.id not in claimed, f"job {row.id} was dispatched twice"
        assert row.status == "running"
        assert row.locked_by_worker == worker_id
        claimed[row.id] = worker_id


async def _run_operations(
    backend: Backend, ops: list[tuple[str, object]]
) -> tuple[dict[JobId, UUID], dict[JobId, ClaimFence]]:
    """Replay a generated operation sequence through the public backend API.

    Asserts the per-round invariants (disjoint claimed sets, claimed rows
    running under the claiming worker's fence, cursor pages never repeat
    or go back) and returns every job's claiming worker plus the claim
    fence of each job whose terminal write succeeded, for the callers'
    no-double-dispatch and terminal-idempotency oracles.
    """
    claimed: dict[JobId, UUID] = {}
    succeeded_fences: dict[JobId, ClaimFence] = {}

    for op_name, op_arg in ops:
        if op_name == "enqueue":
            assert isinstance(op_arg, EnqueueArgs)
            await backend.enqueue(op_arg)

        elif op_name == "dispatch":
            assert isinstance(op_arg, int)
            await _claim_round(backend, op_arg, claimed)

        elif op_name == "terminal_succeed":
            assert isinstance(op_arg, int)
            running = await backend.list_jobs(
                JobFilter(status="running", queue="default", limit=_READ_LIMIT)
            )
            if not running:
                continue
            target = running[op_arg % len(running)]
            assert target.locked_by_worker is not None
            fence = ClaimFence(target.locked_by_worker, target.attempt, target.claim_epoch)
            done = await backend.mark_succeeded(
                target.id,
                fence.worker_id,
                {"ok": True},
                attempt=fence.attempt,
                claim_epoch=fence.claim_epoch,
            )
            assert done, "first terminal write on a live claim must succeed"
            succeeded_fences[target.id] = fence

        elif op_name == "list_jobs":
            assert isinstance(op_arg, int)
            page = await backend.list_jobs(JobFilter(limit=op_arg, queue="default"))
            if page:
                cursor = encode_job_cursor(page[-1], None)
                next_page = await backend.list_jobs(
                    JobFilter(limit=op_arg, cursor=cursor, queue="default")
                )
                seam = _list_ordering_key(page[-1])
                for row in next_page:
                    assert _list_ordering_key(row) > seam, (
                        "cursor pagination repeated or went back past the seam"
                    )

    return claimed, succeeded_fences


async def _assert_final_round_is_clean(backend: Backend, claimed: dict[JobId, UUID]) -> None:
    """A final full-width dispatch round must claim no running or terminal job.

    Every still-running row must also still answer to the worker that
    claimed it.
    """
    all_rows = await backend.list_jobs(JobFilter(queue="default", limit=_READ_LIMIT))
    await _claim_round(backend, max(len(all_rows), 1), claimed)
    for row in all_rows:
        if row.status == "running":
            assert row.locked_by_worker is not None
            assert claimed.get(row.id) == row.locked_by_worker, (
                f"running job {row.id} answers to {row.locked_by_worker}, "
                f"not the worker that claimed it ({claimed.get(row.id)})"
            )


# ── Operation-sequence properties ─────────────────────────────────────


@example(ops=_CLAIM_AND_SUCCEED_SEQUENCE)
@settings(max_examples=25, deadline=None)
@given(ops=_operation_sequence_memory)
async def test_property_operation_sequence_memory(ops: list[tuple[str, object]]) -> None:
    """Every generated operation sequence keeps the backend's invariants.

    Each example gets a fresh backend, so state never accumulates across
    generated inputs.
    """
    backend = _fresh_memory_backend()
    claimed, succeeded_fences = await _run_operations(backend, ops)
    await _assert_final_round_is_clean(backend, claimed)

    # Final oracle: succeeded jobs are succeeded, and a second terminal
    # write no-ops - it returns False and appends no attempt row.
    for job_id, fence in succeeded_fences.items():
        row = await backend.get(job_id)
        assert row is not None
        assert row.status == "succeeded"
        attempts_before = len(await backend.get_attempts(job_id))
        second_ok = await backend.mark_succeeded(
            job_id,
            fence.worker_id,
            {"idempotent": True},
            attempt=fence.attempt,
            claim_epoch=fence.claim_epoch,
        )
        assert second_ok is False, "second mark_succeeded on terminal job must return False"
        assert len(await backend.get_attempts(job_id)) == attempts_before, (
            "second mark_succeeded must not append an attempt row"
        )
        assert await backend.get(job_id) == row, (
            "second mark_succeeded must leave the public job row unchanged"
        )


@pytest.mark.integration
# Why: the function-scoped clean_jobs_app is not reset between examples, so
# each example resets the schema and re-registers the actors itself before
# replaying its sequence — the isolation the health check would otherwise
# demand the fixture provide.
@example(ops=_CLAIM_AND_SUCCEED_SEQUENCE)
@settings(
    max_examples=5,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(ops=_postgres_operation_sequence)
async def test_property_operation_sequence_postgres(
    ops: list[tuple[str, object]],
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """The same operation-sequence property against real PostgreSQL.

    Every example truncates the schema and re-registers the actors before
    replaying the sequence, so repeated or shrunken examples never inherit
    the previous one's rows. State is observed exclusively through public
    ``list_jobs`` reads.
    """
    backend = clean_jobs_app.backend

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await reset_schema(conn, module_pg_schema.schema_name, actors=_ACTOR_NAMES)
    finally:
        await conn.close()

    claimed, succeeded_fences = await _run_operations(backend, ops)
    await _assert_final_round_is_clean(backend, claimed)

    # Final oracle: exactly the jobs whose terminal write succeeded show up
    # as succeeded, and a second terminal write no-ops - it returns False
    # and leaves the first write's result in place.
    succeeded_rows = await backend.list_jobs(
        JobFilter(status="succeeded", queue="default", limit=_READ_LIMIT)
    )
    assert {row.id for row in succeeded_rows} == set(succeeded_fences)
    rows_before = {row.id: row for row in succeeded_rows}
    for row in succeeded_rows:
        assert row.result == {"ok": True}, "first terminal write must persist its result"
        fence = succeeded_fences[row.id]
        second_ok = await backend.mark_succeeded(
            row.id,
            fence.worker_id,
            {"idempotent": True},
            attempt=fence.attempt,
            claim_epoch=fence.claim_epoch,
        )
        assert second_ok is False, "second mark_succeeded on terminal job must return False"
    succeeded_after = await backend.list_jobs(
        JobFilter(status="succeeded", queue="default", limit=_READ_LIMIT)
    )
    assert {row.id: row for row in succeeded_after} == rows_before, (
        "second mark_succeeded must leave the public job row unchanged"
    )


# ── dispatch claimed-set invariant ────────────────────────────────────


@settings(max_examples=25, deadline=None)
@given(
    jobs=st.lists(enqueue_args_strategy, min_size=2, max_size=15),
    limit=st.integers(min_value=1, max_value=10),
)
async def test_property_dispatch_sort_order(
    jobs: list[EnqueueArgs],
    limit: int,
) -> None:
    """dispatch_batch must claim exactly the top-``limit`` set under the
    ``(pending_rank, -priority, scheduled_at, id)`` fairness ordering,
    whichever order the rows were enqueued in - the same selection
    contract ``tests/test_in_memory_dispatch_parity.py`` pins. The row
    order ``dispatch_batch`` hands back is not part of the contract
    (``UPDATE ... RETURNING`` gives no order guarantee), so only the
    claimed set is asserted.
    """
    backend = _fresh_memory_backend()

    for args in jobs:
        await backend.enqueue(args)

    dispatched = await backend.dispatch_batch(
        new_uuid(),
        queues=["default"],
        limit=limit,
        lock_lease=_LOCK_LEASE,
    )

    claimed_ids = {row.id for row in dispatched}
    assert claimed_ids == _expected_claimed_set(jobs, limit), (
        "dispatch_batch claimed a different set than the top-"
        f"{limit} jobs under the (pending_rank, -priority, scheduled_at, id) "
        f"fairness ordering: claimed {claimed_ids!r}"
    )
