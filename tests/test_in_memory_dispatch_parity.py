# ruff: noqa: S608  # Why: schema is fixture-derived (module_pg_schema), not user input; every value is $-bound.

"""InMemoryBackend must be observably equivalent to PostgresBackend at the
dispatch seam - same inputs, same rows, same order.

The existing equivalence guards (``test_in_memory_read_isolation`` /
``test_in_memory_seam_registry``) only pin ALIASING and method presence:
they check that a returned row is a fresh object and that every protocol
method exists. Neither observes what ``dispatch_batch`` actually SELECTS.
Three semantic divergences were found that way - all silent, because the
in-memory mirror was the greener of the two - and all three are now fixed
and behaviourally pinned by the tests in this file:

1. An EMPTY ``queues`` list. InMemory filtered with ``not queues or
   row.queue in queues``, so ``[]`` meant "match ALL". PG builds the
   candidate set with ``CROSS JOIN LATERAL unnest(queues)``, and an empty
   array yields zero rows - the CROSS JOIN annihilates every candidate, so
   ``[]`` means "match NOTHING". A suite that dispatched with ``[]`` saw
   work flow in memory while a real worker polls forever claiming nothing.

2. A NULL ``fairness_key`` under ``round_robin``. InMemory synthesised a
   SINGLETON partition per unkeyed job (``f"__null__{r.id}"``), so every
   unkeyed job ranked 1 and crowded to the front of the interleave. PG uses
   ``PARTITION BY COALESCE(j2.fairness_key, '__null__')`` - one shared
   partition, ranking 1, 2, 3…, which deliberately de-prioritises the
   unkeyed cohort behind the keyed ones. ``fairness_key`` is None by
   default, so this was the common case, and the in-memory shape was
   exactly the round-robin starvation the mode exists to prevent.

3. ``cancel_where`` returned ids in the mirror's default priority-first
   ``_list_jobs`` ordering while PG returns them UUID-ascending
   (``array_agg(id ORDER BY id)`` over ``ORDER BY id`` windows).

PG is production: these tests assert the PG result and flag InMemory as
the backend that diverged. The dispatch pins drive the same job set (same
ids, same ``fairness_key``s, same ``scheduled_at``) through both backends
and compare WHICH jobs a bounded ``dispatch_batch`` claims. The comparison
is on the claimed SET, not on the RETURNING sequence: ``UPDATE … RETURNING``
gives no row order guarantee, so selection - which jobs a limited batch
admits and which it defers - is the observable both backends owe each
other, and it is exactly what each divergence changed. The registry in
``tests/test_backend_semantic_parity_registry.py`` walks the two backends'
shared surface so the next divergence fails on arrival.

The same equivalence is owed at the claim-time routing seam: a re-pended
row keeps its historical label and routes through the actor's current
assignment, so both backends must project the same claim-scoped
``claimed_routing_queue`` (and leave it ``None`` on every non-claim read)
while damping a holder actor's re-pended claims on a saturated
assignment-queue cap.
"""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._protocol import (
    Backend,
    CancelPhase,
    EnqueueArgs,
    ErrorInfo,
    IdentityKey,
    JobFilter,
    JobId,
    JobRow,
)
from taskq.constants import (
    normalize_fairness_key,
    queue_partition_bucket_name,
    wake_channel,
)
from taskq.dlq import DeadLetterFilter
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.testing._runner import (
    set_queue_max_concurrent_per_key as set_queue_max_concurrent_per_key_in_memory,
)
from taskq.testing._runner import set_queue_mode
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker.queue_ops import (
    get_queue,
    set_queue_max_concurrent_per_key,
)
from tests._dlq_fixtures import ensure_worker, fresh_worker_id
from tests._dlq_fixtures import failed_job as pg_failed_job
from tests._dlq_memory import failed_job as memory_failed_job
from tests._dlq_memory import make_backend as make_memory_dlq_backend

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=30)

# Every job is enqueued with an explicit past ``scheduled_at`` so neither
# backend's clock domain can decide eligibility: PG compares against
# ``statement_timestamp()`` and InMemory against its own ``FakeClock``,
# and both see this instant as comfortably past.
_SCHEDULED_AT = datetime(2025, 1, 1, tzinfo=UTC)
_IN_MEMORY_NOW = datetime(2026, 1, 1, tzinfo=UTC)


def _args(
    *,
    job_id: JobId,
    actor: str,
    queue: str,
    fairness_key: str | None = None,
    queue_override: str | None = None,
    identity_key: str | None = None,
    max_attempts: int = 3,
    scheduled_at: datetime = _SCHEDULED_AT,
    priority: int = 0,
) -> EnqueueArgs:
    """Identical enqueue input for both backends - the same explicit id is
    the join key the parity comparison is built on."""
    return EnqueueArgs(
        id=job_id,
        actor=actor,
        queue=queue,
        payload={},
        max_attempts=max_attempts,
        retry_kind="transient",
        scheduled_at=scheduled_at,
        fairness_key=fairness_key,
        queue_override=queue_override,
        identity_key=IdentityKey(identity_key) if identity_key is not None else None,
        priority=priority,
    )


async def _setup_pg_queue(
    conn: "asyncpg.Connection",
    schema: str,
    queue: str,
    mode: str,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '
        "ON CONFLICT (name) DO UPDATE SET mode = $2",
        queue,
        mode,
    )


async def _ensure_pg_actor(
    conn: "asyncpg.Connection", schema: str, actor: str, *, queue: str = "default"
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, queue, metadata) '
        "VALUES ($1, NULL, $2, $3::jsonb) "
        "ON CONFLICT (actor) DO UPDATE SET max_concurrent = NULL",
        actor,
        queue,
        "{}",
    )


def _ids(rows: list[JobRow]) -> list[JobId]:
    return [r.id for r in rows]


def _claimed(rows: list[JobRow], names: dict[JobId, str]) -> set[str]:
    """The SET of jobs a bounded dispatch claimed. ``UPDATE … RETURNING``
    has no row-order guarantee, so selection - not sequence - is the
    observable both backends must agree on."""
    return {names.get(r.id, str(r.id)) for r in rows}


async def _make_in_memory(
    args_list: list[EnqueueArgs],
    *,
    round_robin_queues: tuple[str, ...] = (),
) -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    # Dispatch candidates come FROM the actor_config registry on both
    # backends (PG's per_actor_capacity CTE - every caller of this helper
    # seeds the PG side's actor_config via _ensure_pg_actor): the twin's
    # registry must carry the same actors, or "no actors registered" would
    # read as "no filter" - the exact mirror-greener-than-production shape
    # the dispatch-parity pins police.
    for actor in {args.actor for args in args_list}:
        backend.register_actor_config(actor=actor)
    for queue in round_robin_queues:
        set_queue_mode(backend, queue, "round_robin")
    for args in args_list:
        await backend.enqueue(args)
    return backend


# ── Divergence 1: an empty ``queues`` list ────────────────────────────


async def test_claim_cursor_bounds_selection_identically_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """The claim cursor (backend/_claim_cursor.py) is a SELECTION change to
    the dispatch seam on both backends, so it owes the registry the same
    answer: a below-cursor row strands on both (the bounded-stranding
    state), and the round-robin exemption un-strands on both.

    The twin must mirror the opt-in bound exactly, or one backend would
    reach a row the other defers to a jitter reset.
    """
    import uuid_utils

    from taskq.backend._dispatch import invalidate_queue_state_caches

    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_claim_cursor"

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, queue, metadata) '
            "VALUES ($1, NULL, $2, '{}') ON CONFLICT (actor) DO UPDATE SET max_concurrent = NULL",
            actor,
            "default",
        )

    # Round 1: three monotone rows; both backends claim all three and
    # arm their cursors at the newest id. The cursor is opt-in (the
    # settings default is 0): the pin enables it on both backends - the
    # twin's knob mirrors the setting's.
    args_list = [_args(job_id=new_job_id(), actor=actor, queue="default") for _ in range(3)]
    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list)
    clean_jobs_app.deps.settings.claim_cursor_reset_seconds = 3600.0
    mem_backend._claim_cursor_reset_seconds = 3600.0

    pg_rows = await pg_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert len(pg_rows) == 3 and len(mem_rows) == 3

    # The skewed insert: one row per backend whose uuid7 mints below the
    # cursors the rounds just armed.
    from datetime import datetime as _dt

    def _skewed() -> EnqueueArgs:
        from uuid import UUID as _UUID

        minted = uuid_utils.uuid7(  # noqa: TID251  # Why: the skewed-mint needs the explicit-timestamp uuid7 form (a behind-the-worker clock); new_job_id() is the now-minting seam.
            nanoseconds=int(_dt.now(UTC).timestamp() * 1e9) - 60_000_000_000
        )
        return EnqueueArgs(
            id=_UUID(bytes=minted.bytes),
            actor=actor,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_SCHEDULED_AT,
        )

    pg_skew = _skewed()
    mem_skew = _skewed()
    await pg_backend.enqueue(pg_skew)
    await mem_backend.enqueue(mem_skew)

    # Round 2, cursors live: both backends must strand the below-cursor
    # row (claim nothing) - the bounded state the jitter reset heals.
    pg_round2 = await pg_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    mem_round2 = await mem_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert pg_round2 == [] and mem_round2 == [], (
        "the backends diverged on the claim cursor's bounded-stranding "
        f"state: PG claimed {len(pg_round2)} row(s), InMemory claimed "
        f"{len(mem_round2)} row(s); both must defer the below-cursor row "
        "to the jitter reset"
    )

    # The rr exemption un-strands on both: flip the mode on each backend
    # the way each backend's writers do (the queues table + the seam
    # invalidation for PG; set_queue_mode for the twin), and the
    # below-cursor row claims on both.
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await conn.execute(
            f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '
            "ON CONFLICT (name) DO UPDATE SET mode = $2",
            "default",
            "round_robin",
        )
    invalidate_queue_state_caches()
    set_queue_mode(mem_backend, "default", "round_robin")

    pg_round3 = await pg_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    mem_round3 = await mem_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert len(pg_round3) == 1 and len(mem_round3) == 1, (
        "the backends diverged on the round-robin exemption: PG claimed "
        f"{len(pg_round3)} row(s), InMemory claimed {len(mem_round3)} "
        "row(s); the below-cursor row must claim on both under RR rounds"
    )


# ── Divergence 1: an empty ``queues`` list ────────────────────────────


async def test_empty_queues_list_dispatches_identically_in_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """``dispatch_batch(queues=[])`` must select the same rows in both
    backends.

    PG's ``CROSS JOIN LATERAL unnest((SELECT queues FROM params))``
    produces zero rows for an empty array, annihilating the candidate set:
    an empty queue list claims NOTHING. InMemory's ``not queues or
    row.queue in queues`` reads the same input as "no filter" and claims
    EVERYTHING - so the mirror dispatches work a real worker never would.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_empty_queues"

    args_list = [_args(job_id=new_job_id(), actor=actor, queue="default") for _ in range(3)]

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await _setup_pg_queue(conn, schema, "default", "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor)

    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list)

    pg_rows = await pg_backend.dispatch_batch(new_uuid(), [], 10, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(new_uuid(), [], 10, _LEASE)

    assert _ids(pg_rows) == [], (
        "PostgresBackend (production) diverged from its own documented "
        f"semantics: an empty queues list should annihilate the candidate "
        f"set via CROSS JOIN LATERAL unnest, but it dispatched {len(pg_rows)} row(s)."
    )
    assert sorted(_ids(mem_rows)) == sorted(_ids(pg_rows)), (
        "InMemoryBackend diverged from PostgresBackend at dispatch_batch("
        f"queues=[]): PG dispatched {len(pg_rows)} row(s) and InMemory "
        f"dispatched {len(mem_rows)}. PG treats an empty queue list as "
        "MATCH NOTHING (CROSS JOIN LATERAL unnest of an empty array yields "
        "zero rows, src/taskq/backend/_dispatch_sql.py:100); InMemory treats "
        "it as MATCH ALL (`not queues or row.queue in queues`, "
        "src/taskq/testing/_dispatch.py:44). The mirror is greener than "
        "production: tests see jobs flow while a real worker claims nothing."
    )


@pytest.mark.parametrize(
    "identity_keys",
    [
        pytest.param((None, None), id="identity-less"),
        pytest.param(("dup-identity-0", "dup-identity-1"), id="identity-keyed"),
    ],
)
async def test_duplicate_queue_names_claim_identical_unique_jobs(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
    identity_keys: tuple[str | None, str | None],
) -> None:
    """A duplicated queue list must not duplicate candidates or reduce the
    unique jobs a bounded round claims on either backend."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_duplicate_queues"
    queue = "parity_duplicate_queue"

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await _setup_pg_queue(conn, schema, queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=queue)

    args_list = [
        _args(job_id=new_job_id(), actor=actor, queue=queue, identity_key=key)
        for key in identity_keys
    ]
    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list)
    names = {args.id: f"job-{idx}" for idx, args in enumerate(args_list)}
    expected = set(names.values())

    pg_rows = await pg_backend.dispatch_batch(new_uuid(), [queue, queue], 2, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(new_uuid(), [queue, queue], 2, _LEASE)

    assert _claimed(pg_rows, names) == expected, (
        "PostgresBackend did not claim every unique job from a duplicated queue "
        f"list: claimed {_claimed(pg_rows, names)}; duplicate candidates consumed "
        "the round limit instead of being deduplicated"
    )
    assert len(pg_rows) == 2, "the round must return each claimed job once"
    assert _claimed(mem_rows, names) == expected, (
        "InMemoryBackend did not claim every unique job from a duplicated queue "
        f"list: claimed {_claimed(mem_rows, names)}"
    )
    assert len(mem_rows) == 2, "the round must return each claimed job once"
    assert _claimed(mem_rows, names) == _claimed(pg_rows, names)


# ── Divergence 2: NULL fairness_key under round_robin ─────────────────


async def test_null_fairness_key_round_robin_selection_matches_pg(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """Unkeyed (NULL ``fairness_key``) jobs must share one partition in
    both backends, so they rank 1, 2, 3… behind the keyed cohorts.

    Job set for a single actor on one ``round_robin`` queue: three unkeyed
    jobs with the oldest ``scheduled_at``, then one job each for keys "a"
    and "b". PG's ``PARTITION BY COALESCE(fairness_key, '__null__')`` gives
    fairness_rank 1, 2, 3 to the unkeyed cohort, so a ``limit=3`` batch
    admits one job per cohort - null-1, key-a, key-b - and defers null-2 /
    null-3 to a later round. InMemory's per-job synthetic partition
    (``f"__null__{r.id}"``) ranks ALL THREE unkeyed jobs at 1, so the same
    bounded batch is consumed entirely by the unkeyed cohort and the keyed
    cohorts get nothing: round-robin starvation of exactly the kind the
    mode exists to prevent, and ``fairness_key`` is None by default.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_null_fk"
    queue = "rr_parity"

    names: dict[JobId, str] = {}
    args_list: list[EnqueueArgs] = []

    def _add(name: str, fairness_key: str | None, offset_seconds: int) -> None:
        job_id = new_job_id()
        names[job_id] = name
        args_list.append(
            EnqueueArgs(
                id=job_id,
                actor=actor,
                queue=queue,
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_SCHEDULED_AT + timedelta(seconds=offset_seconds),
                fairness_key=fairness_key,
            )
        )

    # Distinct scheduled_at values make the intended order total and
    # id-independent, so the comparison pins semantics, not UUID luck.
    _add("null-1", None, 0)
    _add("null-2", None, 1)
    _add("null-3", None, 2)
    _add("key-a", "a", 3)
    _add("key-b", "b", 4)

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await _setup_pg_queue(conn, schema, queue, "round_robin")
        await _ensure_pg_actor(conn, schema, actor)

    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list, round_robin_queues=(queue,))

    # limit=3 is the discriminating window: exactly one slot per cohort if
    # the '__null__' partition is shared, all three to the unkeyed cohort
    # if it is not.
    pg_rows = await pg_backend.dispatch_batch(new_uuid(), [queue], 3, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(new_uuid(), [queue], 3, _LEASE)

    pg_claimed = _claimed(pg_rows, names)
    mem_claimed = _claimed(mem_rows, names)

    # PG is the production oracle: one shared '__null__' partition means
    # only null-1 holds fairness_rank 1, alongside key-a and key-b.
    assert pg_claimed == {"null-1", "key-a", "key-b"}, (
        "PostgresBackend (production) did not produce the documented "
        "COALESCE(fairness_key, '__null__') single-partition selection; "
        f"claimed {sorted(pg_claimed)}. The parity oracle itself is wrong - "
        "re-derive it before trusting the InMemory comparison below."
    )
    assert mem_claimed == pg_claimed, (
        "InMemoryBackend diverged from PostgresBackend at the round-robin "
        f"fairness seam: with limit=3 PG claimed {sorted(pg_claimed)} and "
        f"InMemory claimed {sorted(mem_claimed)}. PG puts every NULL "
        "fairness_key job in ONE shared partition (PARTITION BY "
        "COALESCE(j2.fairness_key, '__null__'), "
        "src/taskq/backend/_dispatch_sql.py:221) so unkeyed jobs rank "
        "1, 2, 3… and yield their surplus slots to the keyed cohorts; "
        "InMemory gives each unkeyed job its OWN singleton partition "
        '(f"__null__{r.id}", src/taskq/testing/_dispatch.py:60) so every '
        "unkeyed job ranks 1 and consumes the whole bounded batch. "
        "fairness_key is None by default, so the mirror starves keyed "
        "cohorts in the most common configuration there is."
    )


# ── Divergence 3: cancel_where id ordering ────────────────────────────


def _anti_correlated_pending_pair() -> tuple[JobId, JobId]:
    """A ``(low-priority id, high-priority id)`` pair with low < high.

    UUIDv7 ids are time-ordered, so a freshly drawn pair arrives in this
    order almost always; drawing until it does turns the relation into a
    construction guarantee rather than UUID luck. The caller asserts it
    as the precondition the whole pin rests on.
    """
    for _ in range(1000):
        low_id, high_id = new_job_id(), new_job_id()
        if low_id < high_id:
            return low_id, high_id
    raise AssertionError("no id pair with low < high after 1000 draws")


async def test_cancel_where_id_ordering_matches_pg(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """``cancel_where`` must return ``cancelled_ids`` in the same order on
    both backends: job-id ascending.

    Unlike ``dispatch_batch`` - whose ``UPDATE … RETURNING`` carries no
    row-order guarantee, which is why the two pins above compare claimed
    SETS - the PG bulk cancel returns ids from ``array_agg(id ORDER BY
    id)`` over driving windows that are themselves ``ORDER BY id``
    (src/taskq/backend/_cancel_bulk.py:206), so the tuple's ORDER is the
    contract. InMemory delegates to ``_list_jobs(order_by=None)``, whose
    default ordering is ``priority DESC, scheduled_at, id`` - so whenever
    priority order and id order disagree, the mirror returns the same ids
    in a different order.

    The seed makes them disagree by construction: job B (priority 1)
    holds the smaller UUID and job A (priority 9) the larger, so the
    default ordering returns (A, B) while the id ordering returns (B, A).
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_cancel_order"

    b_id, a_id = _anti_correlated_pending_pair()
    # Precondition: priority order (A first, 9 > 1) and id order (B
    # first) disagree - without it both backends return equal tuples and
    # the pin proves nothing.
    assert b_id < a_id

    args_list = [
        EnqueueArgs(
            id=b_id,
            actor=actor,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_SCHEDULED_AT,
            priority=1,
        ),
        EnqueueArgs(
            id=a_id,
            actor=actor,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_SCHEDULED_AT,
            priority=9,
        ),
    ]

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await _setup_pg_queue(conn, schema, "default", "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor)

    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list)

    pg_result = await pg_backend.cancel_where(JobFilter(actor=actor), reason="parity")
    mem_result = await mem_backend.cancel_where(JobFilter(actor=actor), reason="parity")

    # PG is the production oracle: both seeded jobs come back, smaller id
    # first - the UUID-ascending order array_agg(id ORDER BY id) owes.
    assert pg_result.cancelled_ids == (b_id, a_id), (
        "PostgresBackend (production) did not produce the documented "
        "array_agg(id ORDER BY id) UUID-ascending cancel result: expected "
        f"({b_id}, {a_id}), got {list(pg_result.cancelled_ids)}. The "
        "parity oracle itself is wrong - re-derive it before trusting "
        "the InMemory comparison below."
    )
    assert mem_result.cancelled_ids == pg_result.cancelled_ids, (
        "InMemoryBackend diverged from PostgresBackend at the cancel_where "
        f"id-order seam: PG returned {list(pg_result.cancelled_ids)} "
        "(UUID-ascending - array_agg(id ORDER BY id) over ORDER BY id "
        "windows, src/taskq/backend/_cancel_bulk.py:206) and InMemory "
        f"returned {list(mem_result.cancelled_ids)} (the default "
        "priority-first _list_jobs ordering, src/taskq/testing/"
        "_cancel_bulk.py). The same ids in a different order is a "
        "different answer: any caller correlating cancelled_ids against "
        "its own bookkeeping sees the mirror agree with production only "
        "when the sort keys happen to coincide."
    )


async def test_cancel_where_cap_selects_the_same_rows_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """Under ``max_affected`` the mirror must select the same rows PostgreSQL does.

    A cap turns selection ORDER into a behavioural contract rather than a
    detail: PostgreSQL drains the pending/scheduled arm before it stamps any
    running row, so a one-row allowance cancels the queued job and leaves the
    running one untouched. A mirror that ordered by anything else (the list's
    default priority-first ordering, say) would cancel the WRONG job under the
    same cap, and no set-equality assertion over an uncapped call can see it.

    The seed makes the orders disagree: the running job holds the smaller id
    and the higher priority, so priority order, id order, and arm order all
    point at different rows first.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_cancel_cap"

    running_id, pending_id = _anti_correlated_pending_pair()
    args_list = [
        EnqueueArgs(
            id=running_id,
            actor=actor,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_SCHEDULED_AT,
            priority=9,
        ),
        EnqueueArgs(
            id=pending_id,
            actor=actor,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=_SCHEDULED_AT,
            priority=1,
        ),
    ]

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await _setup_pg_queue(conn, schema, "default", "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor)
    for args in args_list:
        await pg_backend.enqueue(args)
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same runtime-only WorkerDeps access.
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'running', locked_by_worker = $1 "  # Why: schema is a fixture identifier; the ids are $N binds.
            "WHERE id = $2",
            new_uuid(),
            running_id,
        )

    mem_backend = await _make_in_memory(args_list)
    # The mirror exposes no seam that marks a row claimed without dispatching,
    # so the parity pins seed its store directly.
    mem_backend._jobs[running_id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: no public seam marks a row claimed without a dispatch round.
        mem_backend._jobs[running_id],  # pyright: ignore[reportPrivateUsage]  # Why: same direct row seed.
        status="running",
        locked_by_worker=new_uuid(),
    )

    pg_result = await pg_backend.cancel_where(
        JobFilter(actor=actor), reason="parity", max_affected=1
    )
    mem_result = await mem_backend.cancel_where(
        JobFilter(actor=actor), reason="parity", max_affected=1
    )

    assert pg_result.cancelled_ids == (pending_id,), (
        "PostgresBackend (production oracle) must spend the one-row allowance on the "
        f"queued job; it cancelled {list(pg_result.cancelled_ids)} instead"
    )
    assert pg_result.cap_reached is True
    assert mem_result.cancelled_ids == pg_result.cancelled_ids, (
        "InMemoryBackend selected a different job under the same cap: PG cancelled "
        f"{list(pg_result.cancelled_ids)} and the mirror cancelled "
        f"{list(mem_result.cancelled_ids)}. The cap makes the arm order part of the "
        "contract (src/taskq/testing/_cancel_bulk.py must select in "
        "src/taskq/backend/_cancel_bulk.py's order)"
    )
    assert mem_result.cancelled_directly == pg_result.cancelled_directly
    assert mem_result.cancel_requested == pg_result.cancel_requested
    assert mem_result.cap_reached is True


async def test_list_cancel_candidates_selects_the_same_eligible_set_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """The bulk-cancel review probe must select the same eligible set on both
    backends.

    ``list_cancel_candidates`` is the read half of the review-then-write pair:
    the admin binds its confirmation to the ids this probe returns, so a
    mirror that answered with a different set would certify reviews
    production would not honour - or hide work the write would cancel. The
    seed spans every eligibility class: pending, scheduled, a claimed
    running row, an already-cancelling running row, and a terminal row the
    filter matches but no write arm may touch.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_cancel_candidates"

    pending_id, scheduled_id, running_id, cancelling_id, done_id = (new_job_id() for _ in range(5))
    # A scheduled_at past both clocks' now (real time and the FakeClock's
    # 2026-01-01) lands the row 'scheduled'; a past one lands it 'pending'.
    future = datetime.now(UTC) + timedelta(hours=1)
    args_list = [
        EnqueueArgs(
            id=job_id,
            actor=actor,
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=(future if job_id == scheduled_id else _SCHEDULED_AT),
        )
        for job_id in (pending_id, scheduled_id, running_id, cancelling_id, done_id)
    ]

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same runtime-only WorkerDeps access.
        await _setup_pg_queue(conn, schema, "default", "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor)

    for args in args_list:
        await pg_backend.enqueue(args)
    # The direct row updates must run AFTER the enqueues they rewrite.
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same runtime-only WorkerDeps access.
        await conn.execute(
            f'UPDATE "{schema}".jobs SET status = $1, locked_by_worker = $2 WHERE id = $3',
            "running",
            new_uuid(),
            running_id,
        )
        await conn.execute(
            f'UPDATE "{schema}".jobs SET status = $1, locked_by_worker = $2, '
            "cancel_phase = 1, cancel_requested_at = statement_timestamp() WHERE id = $3",
            "running",
            new_uuid(),
            cancelling_id,
        )
        await conn.execute(
            f'UPDATE "{schema}".jobs SET status = $1, '
            "finished_at = statement_timestamp() WHERE id = $2",
            "succeeded",
            done_id,
        )

    mem_backend = await _make_in_memory(args_list)
    # The mirror exposes no seam that marks a row claimed or terminal without
    # dispatching, so the parity pin seeds its store directly.
    mem_backend._jobs[running_id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: no public seam marks a row claimed without a dispatch round.
        mem_backend._jobs[running_id],  # pyright: ignore[reportPrivateUsage]  # Why: same direct row seed.
        status="running",
        locked_by_worker=new_uuid(),
    )
    mem_backend._jobs[cancelling_id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: same direct row seed as the running row.
        mem_backend._jobs[cancelling_id],  # pyright: ignore[reportPrivateUsage]  # Why: same direct row seed.
        status="running",
        locked_by_worker=new_uuid(),
        cancel_phase=CancelPhase.COOPERATIVE,
        cancel_requested_at=_IN_MEMORY_NOW,
    )
    mem_backend._jobs[done_id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: same direct row seed as the running row.
        mem_backend._jobs[done_id],  # pyright: ignore[reportPrivateUsage]  # Why: same direct row seed.
        status="succeeded",
        finished_at=_IN_MEMORY_NOW,
    )

    eligible = {pending_id, scheduled_id, running_id}
    pg_ids = await pg_backend.list_cancel_candidates(JobFilter(actor=actor), limit=10)
    assert set(pg_ids) == eligible, (
        "PostgresBackend (production oracle) did not select exactly the "
        f"pending/scheduled/running rows: got {sorted(pg_ids)}, expected "
        f"{sorted(eligible)}. Re-derive the oracle before trusting the "
        "InMemory comparison below."
    )
    mem_ids = await mem_backend.list_cancel_candidates(JobFilter(actor=actor), limit=10)
    assert set(mem_ids) == set(pg_ids), (
        "InMemoryBackend's bulk-cancel review probe selected a different "
        f"eligible set than PostgresBackend: PG {sorted(pg_ids)}, mirror "
        f"{sorted(mem_ids)}. The admin would bind its confirmation to a set "
        "the write would not honour (or hide work it would cancel)."
    )

    # The probe's own bound is respected on both backends: a caller probing
    # at cap + 1 reads the cap, never the whole match set.
    pg_bounded = await pg_backend.list_cancel_candidates(JobFilter(actor=actor), limit=2)
    mem_bounded = await mem_backend.list_cancel_candidates(JobFilter(actor=actor), limit=2)
    assert len(pg_bounded) == 2
    assert len(mem_bounded) == 2


# ── The assignment-routing discriminator ─────────────────────────────


async def test_handback_of_a_never_claimed_row_switches_to_assignment_routing_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A re-pended row must switch from label routing to assignment routing
    on both backends - and the switch must be visible even for a row that
    was never claimed.

    The row below is cancelled while pending and handed back by an operator
    retry, so ``started_at`` stays NULL forever: a discriminator built on
    the started_at proxy still reads it as producer-placed and routes it by
    its (stale) label - the exact strand the ``assignment_routed`` marker
    exists to close. The observable contract, on each backend: before the
    hand-back a consumer of the actor's assignment queue claims nothing
    (producer placement governs the never-claimed row); after it, a
    consumer of the row's label queue claims nothing and a consumer of the
    actor's current assignment claims the row.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_repend_switch"
    label_queue = "parity_label_q"
    assignment_queue = "parity_assignment_q"

    job_id = new_job_id()
    args = _args(job_id=job_id, actor=actor, queue=label_queue)

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await _setup_pg_queue(conn, schema, label_queue, "strict_fifo")
        await _setup_pg_queue(conn, schema, assignment_queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=assignment_queue)

    await pg_backend.enqueue(args)
    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    mem_backend.register_actor_config(actor=actor, queue=assignment_queue)
    await mem_backend.enqueue(args)

    # Producer placement governs while the row has never been handed back:
    # the assignment queue's consumer must not claim the labelled row (a
    # router that ignored the label would claim it here).
    pg_before = await pg_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    mem_before = await mem_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    assert pg_before == [], (
        "PostgresBackend (production) claimed a producer-placed row via the "
        f"actor's assignment queue before any re-pend: {_ids(pg_before)}. "
        "The parity oracle itself is wrong - re-derive it before trusting "
        "the InMemory comparison."
    )
    assert _ids(mem_before) == _ids(pg_before), (
        "InMemoryBackend diverged before the hand-back: a producer-placed row "
        "must route by its own label, so the assignment queue's consumer "
        f"claims nothing; PG claimed {_ids(pg_before)}, InMemory claimed "
        f"{_ids(mem_before)}."
    )

    # The hand-back: cancelled while pending, then re-pended by an operator
    # retry. started_at stays NULL on both backends - only the marker can
    # tell this row's origin apart from a producer placement.
    pg_cancel = await pg_backend.cancel_where(JobFilter(actor=actor), reason="parity")
    mem_cancel = await mem_backend.cancel_where(JobFilter(actor=actor), reason="parity")
    assert pg_cancel.cancelled_ids == (job_id,)
    assert mem_cancel.cancelled_ids == pg_cancel.cancelled_ids
    assert await pg_backend.retry_job(job_id) is True
    assert await mem_backend.retry_job(job_id) is True

    # After the hand-back the label no longer routes the row…
    pg_by_label = await pg_backend.dispatch_batch(new_uuid(), [label_queue], 10, _LEASE)
    mem_by_label = await mem_backend.dispatch_batch(new_uuid(), [label_queue], 10, _LEASE)
    assert pg_by_label == [], (
        "PostgresBackend (production) routed a re-pended row by its stale "
        f"label: {_ids(pg_by_label)}. The parity oracle itself is wrong - "
        "re-derive it before trusting the InMemory comparison."
    )
    assert _ids(mem_by_label) == _ids(pg_by_label), (
        "InMemoryBackend diverged at the discriminator: a re-pended row must "
        "NOT be claimable by its label queue's consumers - PG claimed "
        f"{_ids(pg_by_label)} on the label queue, InMemory claimed "
        f"{_ids(mem_by_label)}. This row was never claimed, so started_at "
        "is NULL: a started_at-proxy discriminator routes it by the label "
        "here, which is exactly the strand the assignment_routed marker "
        "exists to close."
    )

    # …and the actor's current assignment does.
    pg_by_assignment = await pg_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    mem_by_assignment = await mem_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    assert _ids(pg_by_assignment) == [job_id], (
        "PostgresBackend (production) must route the re-pended row to the "
        f"actor's current assignment queue; claimed {_ids(pg_by_assignment)}. "
        "The parity oracle itself is wrong - re-derive it before trusting "
        "the InMemory comparison."
    )
    assert _ids(mem_by_assignment) == _ids(pg_by_assignment), (
        "InMemoryBackend diverged at the assignment-routed arm: the re-pended "
        f"row must be claimable by the assignment queue's consumers - PG "
        f"claimed {_ids(pg_by_assignment)}, InMemory claimed "
        f"{_ids(mem_by_assignment)}."
    )


# ── Queue pause: the gate and its read seam ────────────────────────────


async def test_paused_queues_seam_answers_identically_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """``paused_queues`` selects a subset of the caller's list, so it owes
    the two backends the same answer: the paused set is exactly the queues
    whose pause state each backend's write seam recorded.

    PG reads ``queues.paused_at``; the twin reads its pause set. The
    comparison is on the returned SET, which is all a caller can observe.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    queue_paused = "pq_paused"
    queue_running = "pq_running"
    queue_unconfigured = "pq_unconfigured"

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, queue_paused, "strict_fifo")
        await _setup_pg_queue(conn, schema, queue_running, "strict_fifo")

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    await pg_backend.set_queue_paused(queue_paused, True)
    await mem_backend.set_queue_paused(queue_paused, True)

    queues = [queue_paused, queue_running, queue_unconfigured]
    pg_paused = await pg_backend.paused_queues(queues)
    mem_paused = await mem_backend.paused_queues(queues)

    assert pg_paused == {queue_paused}, (
        "PostgresBackend (production) reported the wrong paused set: "
        f"{sorted(pg_paused)}. Only the queue whose row carries paused_at "
        "may appear."
    )
    assert mem_paused == pg_paused, (
        "InMemoryBackend diverged on paused_queues: PG reported "
        f"{sorted(pg_paused)}, InMemory {sorted(mem_paused)}. An unconfigured "
        "queue is never paused, and a resumed queue must not linger in the "
        "twin's pause set."
    )

    await pg_backend.set_queue_paused(queue_paused, False)
    await mem_backend.set_queue_paused(queue_paused, False)
    assert await pg_backend.paused_queues(queues) == set()
    assert await mem_backend.paused_queues(queues) == set()


async def test_retiring_queues_seam_answers_identically_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """``retiring_queues`` selects a subset of the caller's list, so both
    backends owe the same answer: exactly the queues whose retirement state
    each write seam recorded."""
    pg_backend = clean_jobs_app.backend
    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    retiring = "rq_retiring"
    running = "rq_running"
    unconfigured = "rq_unconfigured"

    await pg_backend.set_queue_retiring(retiring, True)
    await mem_backend.set_queue_retiring(retiring, True)

    queues = [retiring, running, unconfigured]
    pg_retiring = await pg_backend.retiring_queues(queues)
    mem_retiring = await mem_backend.retiring_queues(queues)
    assert pg_retiring == {retiring}
    assert mem_retiring == pg_retiring

    await pg_backend.set_queue_retiring(retiring, False)
    await mem_backend.set_queue_retiring(retiring, False)
    assert await pg_backend.retiring_queues(queues) == set()
    assert await mem_backend.retiring_queues(queues) == set()


async def test_in_memory_resume_wakes_exactly_the_resumed_queues_subscribers() -> None:
    """The twin's resume sets the wake event of the subscribers polling that
    queue - the wake half PostgreSQL emits through the queue-control
    notification when the pause row clears.

    Without it a test that pauses and resumes an in-memory queue leaves its
    dispatch loop parked on the idle wait until the next scheduled poll, which
    is the one behaviour the PG seam's own resume is pinned to avoid
    (tests/test_queue_control_trigger_pg.py). A pause is not a wake: it only
    stops claims.
    """
    queue = "pause_wake_q"
    other_queue = "pause_other_q"
    backend = await _make_in_memory(
        [_args(job_id=new_job_id(), actor="pause_wake_actor", queue=queue)]
    )

    async with (
        backend.subscribe_wake(queues=[queue]) as resumed_wake,
        backend.subscribe_wake(queues=[other_queue]) as other_wake,
    ):
        await backend.set_queue_paused(queue, True)
        assert not resumed_wake.is_set(), "a pause stopped claims but woke a poller as if resumed"

        await backend.set_queue_paused(queue, False)
        assert resumed_wake.is_set(), (
            "the twin's resume did not wake the queue's pollers; a paused-then-resumed "
            "in-memory queue would wait out a full poll interval before draining"
        )
    assert not other_wake.is_set(), (
        "the resume woke a subscriber that does not poll the resumed queue; the wake "
        "must carry the PG notification's queue filter"
    )


async def test_redrive_wake_targets_only_the_effective_route_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A redriven clone wakes only its effective route, never its placement label."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    label_queue = "default"
    target_queue = "parity_redrive_override_target"
    pg_worker = fresh_worker_id()
    await ensure_worker(pg_backend, pg_worker)

    pg_job_id = await pg_failed_job(pg_backend, pg_worker, queue_override=target_queue)
    pg_entry = next(
        entry
        for entry in (
            await pg_backend.list_dead_letters(DeadLetterFilter(), limit=100, cursor=None)
        ).entries
        if entry.source_job_id == pg_job_id
    )
    memory_backend = make_memory_dlq_backend()
    memory_job_id, _ = await memory_failed_job(memory_backend, queue_override=target_queue)
    memory_entry = next(
        entry
        for entry in (await memory_backend.list_dead_letters(DeadLetterFilter(), limit=100)).entries
        if entry.source_job_id == memory_job_id
    )

    listener = await asyncio.wait_for(asyncpg.connect(module_pg_schema.pg_dsn), timeout=10)
    pg_payloads: list[str] = []
    pg_target_wake = asyncio.Event()

    def on_notify(_conn: object, _pid: int, _channel: str, payload: str) -> None:
        pg_payloads.append(payload)
        if payload == target_queue:
            pg_target_wake.set()

    try:
        await listener.add_listener(wake_channel(schema), on_notify)
        pg_outcome = await pg_backend.redrive_dead_letter(pg_entry.dead_letter_id)
        assert pg_outcome.status == "redriven"
        await asyncio.wait_for(pg_target_wake.wait(), timeout=2)
    finally:
        await listener.close()

    assert target_queue in pg_payloads
    assert label_queue not in pg_payloads, (
        f"PostgreSQL redrive woke the placement label instead of only the target: {pg_payloads}"
    )

    async with (
        memory_backend.subscribe_wake(queues=[target_queue]) as memory_target_wake,
        memory_backend.subscribe_wake(queues=[label_queue]) as memory_label_wake,
    ):
        memory_outcome = await memory_backend.redrive_dead_letter(memory_entry.dead_letter_id)
        assert memory_outcome.status == "redriven"
        assert memory_target_wake.is_set()
        assert not memory_label_wake.is_set(), (
            "the twin redrive wake woke the placement-label subscriber instead of "
            "only the override target"
        )


async def test_paused_assignment_queue_withholds_repended_rows_on_either_backend(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """Pause gates the actor's assignment, not merely the row's label."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_paused_assignment"
    assignment_queue = "pause_assignment_off"
    job_id = new_job_id()
    args = _args(job_id=job_id, actor=actor, queue="retired_label")

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, assignment_queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=assignment_queue)

    await pg_backend.enqueue(args)
    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    mem_backend.register_actor_config(actor=actor, queue=assignment_queue)
    await mem_backend.enqueue(args)
    await pg_backend.cancel_where(JobFilter(actor=actor), reason="parity")
    await mem_backend.cancel_where(JobFilter(actor=actor), reason="parity")
    assert await pg_backend.retry_job(job_id) is True
    assert await mem_backend.retry_job(job_id) is True
    await pg_backend.set_queue_paused(assignment_queue, True)
    await mem_backend.set_queue_paused(assignment_queue, True)

    pg_paused = await pg_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    mem_paused = await mem_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    assert pg_paused == []
    assert mem_paused == []

    await pg_backend.set_queue_paused(assignment_queue, False)
    await mem_backend.set_queue_paused(assignment_queue, False)
    pg_resumed = await pg_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    mem_resumed = await mem_backend.dispatch_batch(new_uuid(), [assignment_queue], 10, _LEASE)
    assert _ids(pg_resumed) == [job_id], "the fixture must prove the row was claimable on resume"
    assert _ids(mem_resumed) == _ids(pg_resumed)


async def test_paused_round_robin_queue_does_not_disable_a_running_strict_cursor(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A paused queue's mode must not change the running queue's cursor semantics."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_paused_mode_cursor"
    running_queue = "pause_mode_running_strict"
    paused_queue = "pause_mode_paused_rr"
    older_id, newer_id = _anti_correlated_pending_pair()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, running_queue, "strict_fifo")
        await _setup_pg_queue(conn, schema, paused_queue, "round_robin")
        await _ensure_pg_actor(conn, schema, actor)

    newer = _args(job_id=newer_id, actor=actor, queue=running_queue)
    await pg_backend.enqueue(newer)
    mem_backend = await _make_in_memory([newer], round_robin_queues=(paused_queue,))
    clean_jobs_app.deps.settings.claim_cursor_reset_seconds = 3600.0
    mem_backend._claim_cursor_reset_seconds = 3600.0

    assert _ids(await pg_backend.dispatch_batch(new_uuid(), [running_queue], 10, _LEASE)) == [
        newer_id
    ]
    assert _ids(await mem_backend.dispatch_batch(new_uuid(), [running_queue], 10, _LEASE)) == [
        newer_id
    ]
    await pg_backend.set_queue_paused(paused_queue, True)
    await mem_backend.set_queue_paused(paused_queue, True)
    # The premise, read back: pausing is an UPSERT on an existing row, and its
    # DO UPDATE arm must touch only the pause columns. A pause that reset the
    # mode would make every assertion below pass while proving nothing about a
    # paused round-robin queue.
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        paused_row = await get_queue(conn, paused_queue, schema=schema)
    assert paused_row is not None and paused_row.mode == "round_robin", (
        f"pausing cleared the queue's round-robin mode: {paused_row!r}"
    )
    assert mem_backend._queues.get(paused_queue) == "round_robin", (  # pyright: ignore[reportPrivateUsage]  # Why: the twin stores modes in its private map; the parity premise is that the pause left it untouched.
        "the in-memory twin's pause changed the queue's mode"
    )

    # This row sorts below the cursor the first claim armed. Strict FIFO
    # defers it until the cursor resets; an erroneous round-robin round
    # ignores that bound and claims it immediately.
    older = _args(job_id=older_id, actor=actor, queue=running_queue)
    await pg_backend.enqueue(older)
    await mem_backend.enqueue(older)
    queues = [running_queue, paused_queue]
    pg_rows = await pg_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)

    assert pg_rows == [], "PostgreSQL must retain the running strict queue's cursor bound"
    assert _ids(mem_rows) == _ids(pg_rows), (
        "InMemory let the paused round-robin queue disable the running strict "
        f"queue's cursor: PostgreSQL claimed {_ids(pg_rows)}, InMemory {_ids(mem_rows)}"
    )


async def test_paused_queue_cursor_does_not_bound_a_running_queue(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A mixed round's cursor bound comes only from claimable queues."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_paused_cursor_bound"
    paused_queue = "pause_cursor_bound_off"
    running_queue = "pause_cursor_bound_on"
    running_id, paused_id = _anti_correlated_pending_pair()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, paused_queue, "strict_fifo")
        await _setup_pg_queue(conn, schema, running_queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor)

    args_list = [
        _args(job_id=running_id, actor=actor, queue=running_queue),
        _args(job_id=paused_id, actor=actor, queue=paused_queue),
    ]
    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list)
    clean_jobs_app.deps.settings.claim_cursor_reset_seconds = 3600.0
    mem_backend._claim_cursor_reset_seconds = 3600.0

    # Arm a high cursor on the queue that is about to pause. The running
    # queue's older id must remain visible when both names are polled.
    assert _ids(await pg_backend.dispatch_batch(new_uuid(), [paused_queue], 10, _LEASE)) == [
        paused_id
    ]
    assert _ids(await mem_backend.dispatch_batch(new_uuid(), [paused_queue], 10, _LEASE)) == [
        paused_id
    ]
    await pg_backend.set_queue_paused(paused_queue, True)
    await mem_backend.set_queue_paused(paused_queue, True)

    queues = [paused_queue, running_queue]
    pg_rows = await pg_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)

    assert _ids(pg_rows) == [running_id]
    assert _ids(mem_rows) == _ids(pg_rows), (
        "InMemory let the paused queue's cursor hide a running queue's older "
        f"row: PostgreSQL claimed {_ids(pg_rows)}, InMemory {_ids(mem_rows)}"
    )


async def test_assignment_routed_claim_does_not_advance_a_paused_labels_cursor(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A paused label earns no cursor when its row claims by assignment.

    Advancing that cursor would defer the label's older producer-placed rows
    after resume, even though no consumer polled the label while it was
    paused. Both backends must therefore admit the older row on resume.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_paused_label_cursor"
    paused_label = "pause_cursor_label"
    assignment_queue = "pause_cursor_assignment"
    older_id, routed_id = _anti_correlated_pending_pair()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, paused_label, "strict_fifo")
        await _setup_pg_queue(conn, schema, assignment_queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=assignment_queue)

    routed = _args(job_id=routed_id, actor=actor, queue=paused_label)
    await pg_backend.enqueue(routed)
    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    mem_backend.register_actor_config(actor=actor, queue=assignment_queue)
    await mem_backend.enqueue(routed)

    # Hand back only the newer row. Its stale label remains paused_label, but
    # assignment routing now claims it through assignment_queue.
    assert (await pg_backend.cancel_where(JobFilter(actor=actor), reason="parity")).cancelled_ids
    assert await pg_backend.retry_job(routed_id) is True
    assert (await mem_backend.cancel_where(JobFilter(actor=actor), reason="parity")).cancelled_ids
    assert await mem_backend.retry_job(routed_id) is True

    older = _args(job_id=older_id, actor=actor, queue=paused_label)
    await pg_backend.enqueue(older)
    await mem_backend.enqueue(older)
    await pg_backend.set_queue_paused(paused_label, True)
    await mem_backend.set_queue_paused(paused_label, True)
    clean_jobs_app.deps.settings.claim_cursor_reset_seconds = 3600.0
    mem_backend._claim_cursor_reset_seconds = 3600.0

    queues = [paused_label, assignment_queue]
    pg_routed = await pg_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)
    mem_routed = await mem_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)
    assert _ids(pg_routed) == [routed_id]
    assert _ids(mem_routed) == _ids(pg_routed)

    await pg_backend.set_queue_paused(paused_label, False)
    await mem_backend.set_queue_paused(paused_label, False)
    pg_resumed = await pg_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)
    mem_resumed = await mem_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)

    assert _ids(pg_resumed) == [older_id], (
        "PostgreSQL must not advance a paused label's cursor when the claim "
        "arrived through the actor's running assignment queue"
    )
    assert _ids(mem_resumed) == _ids(pg_resumed), (
        "InMemory advanced the paused label's cursor on an assignment-routed "
        "claim, stranding the label's older row after resume; PostgreSQL "
        f"claimed {_ids(pg_resumed)}, InMemory claimed {_ids(mem_resumed)}"
    )


async def test_paused_queue_claims_nothing_on_either_backend(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A paused queue stops new claims on both backends, and every other
    queue in the round keeps claiming.

    The paused gate is a SELECTION change at the dispatch seam, which is
    exactly the class this registry guards: a twin that still walked the
    paused queue's rows would report work a real worker never claims.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_pause_claims"
    paused_queue = "pause_gate_off"
    running_queue = "pause_gate_on"

    names: dict[JobId, str] = {}
    args_list: list[EnqueueArgs] = []
    for queue in (paused_queue, running_queue):
        for index in range(2):
            name = f"{queue}-{index}"
            job_id = new_job_id()
            names[job_id] = name
            args_list.append(_args(job_id=job_id, actor=actor, queue=queue))

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, paused_queue, "strict_fifo")
        await _setup_pg_queue(conn, schema, running_queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor)

    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list)

    await pg_backend.set_queue_paused(paused_queue, True)
    await mem_backend.set_queue_paused(paused_queue, True)

    queues = [paused_queue, running_queue]
    pg_rows = await pg_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(new_uuid(), queues, 10, _LEASE)

    assert _claimed(pg_rows, names) == {f"{running_queue}-0", f"{running_queue}-1"}, (
        "PostgresBackend (production) claimed from a paused queue or skipped "
        f"the running one: {sorted(_claimed(pg_rows, names))}. The pause gate "
        "is the parity oracle, so re-derive it before trusting the twin."
    )
    assert _claimed(mem_rows, names) == _claimed(pg_rows, names), (
        "InMemoryBackend diverged at the paused-queue gate: PG claimed "
        f"{sorted(_claimed(pg_rows, names))}, InMemory "
        f"{sorted(_claimed(mem_rows, names))}. A paused queue stops new "
        "claims on both backends; a twin that still dispatches its rows is "
        "greener than production."
    )


# ── Claim-time routing queue: projection, labels, and the routing cap ──
#
# A re-pended (``assignment_routed``) row keeps its historical placement
# label and routes through the actor's current assignment. Both backends owe
# the same claim-scoped ``claimed_routing_queue`` projection for it and for a
# producer-placed row, and both owe the same claim-time damping of a holder
# actor's re-pended rows on a saturated assignment-queue cap.


async def _claim_rows(
    backend: Backend,
    args_list: list[EnqueueArgs],
    *,
    queue: str,
    worker_id: UUID,
) -> list[JobRow]:
    """Enqueue *args_list* and claim them from *queue* - the state a worker
    leaves behind before its rows either finish or are handed back."""
    for args in args_list:
        await backend.enqueue(args)
    claimed = await backend.dispatch_batch(worker_id, [queue], len(args_list), _LEASE)
    assert {row.id for row in claimed} == {args.id for args in args_list}, (
        "setup: the claim round must take every seeded row"
    )
    return claimed


async def _hand_back(
    backend: Backend,
    rows: list[JobRow],
    *,
    worker_id: UUID,
    label_queue: str,
) -> None:
    """Return *rows* to the pending pool through the production re-pend
    seam: each keeps *label_queue* and now routes by the actor's assignment."""
    for row in rows:
        outcome = await backend.mark_retry_after(
            row.id, worker_id, timedelta(0), attempt=row.attempt, claim_epoch=row.claim_epoch
        )
        assert outcome == "scheduled", (
            f"setup: the hand-back must reschedule the row, got {outcome}"
        )
        stored = await backend.get(row.id)
        assert stored is not None and stored.status == "pending"
        assert stored.queue == label_queue, "a re-pend keeps the historical placement label"
        assert stored.assignment_routed, "a re-pend routes by the actor's current assignment"


async def test_claim_routing_queue_projection_matches_pg(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """``dispatch_batch`` projects the same claim-time routing queue on both
    backends, and neither stores it.

    A moved actor's re-pended rows carry the retired label and route through
    the new assignment; a producer-placed row routes by its own label, which
    for a post-move stray is neither the label nor the assignment. Both
    backends must agree on the claimed set, on each row's untouched ``queue``,
    on each row's ``claimed_routing_queue``, and on leaving the projection
    ``None`` on ``get``/``list`` - the claim-scoped half of the contract.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_routing_projection"
    label_queue = "parity_routing_label"
    target_queue = "parity_routing_target"
    stray_queue = "parity_routing_stray"
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        for queue in (label_queue, target_queue, stray_queue):
            await _setup_pg_queue(conn, schema, queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=label_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    mem_backend.register_actor_config(actor=actor, queue=label_queue)

    # The rows that will become the moved tail: claimed while the actor still
    # lived on the label queue, so they are running when the move lands.
    moved_args = [_args(job_id=new_job_id(), actor=actor, queue=label_queue) for _ in range(2)]
    pg_running = await _claim_rows(pg_backend, moved_args, queue=label_queue, worker_id=pg_worker)
    mem_running = await _claim_rows(
        mem_backend, moved_args, queue=label_queue, worker_id=mem_worker
    )

    # The move: PostgreSQL through the operator seam, the twin through the
    # registry row that is its stored actor_config assignment.
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await move_actor_queue(conn, actor, target_queue, schema=schema)
    finally:
        if not conn.is_closed():
            await conn.close()
    mem_backend.register_actor_config(actor=actor, queue=target_queue)

    await _hand_back(pg_backend, pg_running, worker_id=pg_worker, label_queue=label_queue)
    await _hand_back(mem_backend, mem_running, worker_id=mem_worker, label_queue=label_queue)

    placed_args = [_args(job_id=new_job_id(), actor=actor, queue=target_queue) for _ in range(2)]
    stray_args = [_args(job_id=new_job_id(), actor=actor, queue=stray_queue) for _ in range(2)]
    for args in placed_args + stray_args:
        await pg_backend.enqueue(args)
        await mem_backend.enqueue(args)

    # A producer-placed row routes by its own label; the moved tail routes
    # through the assignment, which is where the two projections diverge.
    routing = {args.id: args.queue for args in moved_args + placed_args + stray_args}
    expected_routing = {
        **{args.id: target_queue for args in moved_args + placed_args},
        **{args.id: stray_queue for args in stray_args},
    }
    all_ids = set(routing)
    queues = [target_queue, stray_queue]
    pg_claimed = await pg_backend.dispatch_batch(new_uuid(), queues, 20, _LEASE)
    mem_claimed = await mem_backend.dispatch_batch(new_uuid(), queues, 20, _LEASE)

    pg_by_id = {row.id: row for row in pg_claimed}
    assert set(pg_by_id) == all_ids, (
        "PostgreSQL (production) did not claim the moved tail beside the "
        f"producer-placed rows: claimed {sorted(map(str, pg_by_id))}. The "
        "parity oracle itself is wrong - re-derive it before trusting the "
        "InMemory comparison."
    )
    for job_id, row in pg_by_id.items():
        assert row.queue == routing[job_id], (
            "PostgreSQL (production) rewrote a row's historical placement label"
        )
        assert row.claimed_routing_queue == expected_routing[job_id], (
            "PostgreSQL (production) projected the wrong claim-time routing "
            f"queue for {job_id}: expected {expected_routing[job_id]!r}, got "
            f"{row.claimed_routing_queue!r}"
        )

    mem_by_id = {row.id: row for row in mem_claimed}
    assert set(mem_by_id) == set(pg_by_id), (
        "InMemoryBackend and PostgresBackend selected different rows from the "
        f"same moved-actor job set: PG claimed {len(pg_by_id)} row(s), "
        f"InMemory claimed {len(mem_by_id)}"
    )
    for job_id, pg_row in pg_by_id.items():
        mem_row = mem_by_id[job_id]
        assert (mem_row.queue, mem_row.claimed_routing_queue) == (
            pg_row.queue,
            pg_row.claimed_routing_queue,
        ), (
            "InMemoryBackend diverged on the claim-time routing projection for "
            f"{job_id}: PG returned (queue={pg_row.queue!r}, "
            f"claimed_routing_queue={pg_row.claimed_routing_queue!r}), InMemory "
            f"returned (queue={mem_row.queue!r}, "
            f"claimed_routing_queue={mem_row.claimed_routing_queue!r}). A "
            "re-pended row routes through the actor's assignment while a "
            "producer-placed row routes by its own label"
        )

    # The projection is claim-scoped: no non-claim read may fabricate it, and
    # no read may have rewritten the historical label.
    for job_id, pg_row in pg_by_id.items():
        pg_read = await pg_backend.get(job_id)
        mem_read = await mem_backend.get(job_id)
        assert pg_read is not None and mem_read is not None
        assert pg_read.queue == pg_row.queue
        assert pg_read.claimed_routing_queue is None, (
            "PostgreSQL (production) fabricated a routing queue on a non-claim "
            "read; get() is not claim-scoped"
        )
        assert mem_read.claimed_routing_queue is None, (
            "InMemoryBackend stored the claim-time routing projection: get() "
            f"returned {mem_read.claimed_routing_queue!r} for {job_id}, so a "
            "pending re-pended row reads back as routed before any claim"
        )
        assert mem_read.queue == pg_read.queue

    pg_listed = await pg_backend.list_jobs(JobFilter(actor=actor, limit=20))
    mem_listed = await mem_backend.list_jobs(JobFilter(actor=actor, limit=20))
    assert len(pg_listed) == len(all_ids)
    assert all(row.claimed_routing_queue is None for row in pg_listed)
    assert all(row.claimed_routing_queue is None for row in mem_listed), (
        "InMemoryBackend's list_jobs fabricated a claim-time routing projection"
    )


@pytest.mark.parametrize("mode", ["strict_fifo", "round_robin"])
async def test_saturated_routing_queue_cap_damps_repended_claims_identically(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
    mode: str,
) -> None:
    """A holder actor's re-pended rows are damped on its assignment queue's
    saturated cap on both backends, and released identically.

    The holder's rows route through ``target_queue`` while carrying the
    retired label; one of them holds the target's only cap slot. Neither
    backend may claim the holder's tail while that slot is live, both must
    still claim a non-holder actor's re-pended rows on the same queue, and
    both must claim the damped tail once the slot frees. Both dispatch
    variants carry the fold, so the pin runs under each.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    holder = "parity_routing_cap_holder"
    healthy = "parity_routing_cap_healthy"
    label_queue = f"parity_cap_label_{mode}"
    target_queue = f"parity_cap_target_{mode}"
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        for queue in (label_queue, target_queue):
            await _setup_pg_queue(conn, schema, queue, mode)
        # The holder still lives on the label queue when it takes the cap
        # slot; the healthy actor is already assigned to the target.
        await _ensure_pg_actor(conn, schema, holder, queue=label_queue)
        await _ensure_pg_actor(conn, schema, healthy, queue=target_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    for queue in (label_queue, target_queue):
        set_queue_mode(mem_backend, queue, mode)
    mem_backend.register_actor_config(actor=holder, queue=label_queue)
    mem_backend.register_actor_config(actor=healthy, queue=target_queue)

    holder_args = [_args(job_id=new_job_id(), actor=holder, queue=label_queue) for _ in range(3)]
    healthy_args = [_args(job_id=new_job_id(), actor=healthy, queue=label_queue) for _ in range(2)]
    pg_holder_running = await _claim_rows(
        pg_backend, holder_args, queue=label_queue, worker_id=pg_worker
    )
    mem_holder_running = await _claim_rows(
        mem_backend, holder_args, queue=label_queue, worker_id=mem_worker
    )
    pg_healthy_running = await _claim_rows(
        pg_backend, healthy_args, queue=label_queue, worker_id=pg_worker
    )
    mem_healthy_running = await _claim_rows(
        mem_backend, healthy_args, queue=label_queue, worker_id=mem_worker
    )

    # The target's only cap slot is held by one of the holder's running rows.
    cap_bucket = queue_concurrency_reservation_name(target_queue)
    pg_cap = ConcurrencyReservation(
        name=cap_bucket,
        slots=1,
        lease=timedelta(minutes=10),
        schema=schema,
    )
    pg_pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; the real WorkerDeps pool is what the reservation statements run on.
    await pg_cap.ensure_slots(pg_pool)
    pg_slot = await pg_cap.acquire(
        pg_holder_running[0].id,
        pg_worker,
        pg_pool,
    )
    mem_table = mem_backend.slot_table
    mem_table.ensure_slots(cap_bucket, 1)
    mem_slot = mem_table.acquire(
        cap_bucket,
        mem_holder_running[0].id,
        mem_worker,
        timedelta(minutes=10),
        _IN_MEMORY_NOW,
    )
    assert mem_slot >= 0

    # The move lands while the holder's rows run, then both populations are
    # handed back: every row routes through the target from here on while
    # still carrying the retired label.
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await move_actor_queue(conn, holder, target_queue, schema=schema)
    finally:
        if not conn.is_closed():
            await conn.close()
    mem_backend.register_actor_config(actor=holder, queue=target_queue)
    await _hand_back(pg_backend, pg_holder_running, worker_id=pg_worker, label_queue=label_queue)
    await _hand_back(mem_backend, mem_holder_running, worker_id=mem_worker, label_queue=label_queue)
    await _hand_back(pg_backend, pg_healthy_running, worker_id=pg_worker, label_queue=label_queue)
    await _hand_back(
        mem_backend, mem_healthy_running, worker_id=mem_worker, label_queue=label_queue
    )

    holder_ids = {args.id for args in holder_args}
    healthy_ids = {args.id for args in healthy_args}
    pg_claimed = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
    mem_claimed = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)

    assert {row.id for row in pg_claimed} == healthy_ids, (
        "PostgreSQL (production) claimed a holder actor's re-pended row into "
        "its saturated assignment-queue cap, or skipped the non-holder "
        "actor's: the repend_capacity fold must damp the holder on the "
        "routing queue only"
    )
    assert {row.id for row in mem_claimed} == {row.id for row in pg_claimed}, (
        "InMemoryBackend diverged from PostgresBackend on the re-pended "
        f"queue-cap damper: PG claimed {len(pg_claimed)} row(s), InMemory "
        f"claimed {len(mem_claimed)}. A holder actor sitting at its "
        "assignment queue's cap must be damped there in both backends, and "
        "a non-holder actor sharing the queue must still take first claims"
    )
    for rows in (pg_claimed, mem_claimed):
        for row in rows:
            assert row.queue == label_queue, "a re-pended row keeps its historical label"
            assert row.claimed_routing_queue == target_queue, (
                "a claimed re-pended row must project its claim-time routing queue"
            )

    # Capacity frees: both backends claim the damped tail, no inversion.
    await pg_cap.release(pg_slot, pg_worker, pg_pool)
    assert mem_table.release(cap_bucket, mem_slot, mem_worker)
    pg_after = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
    mem_after = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
    assert {row.id for row in pg_after} == holder_ids
    assert {row.id for row in mem_after} == {row.id for row in pg_after}, (
        "InMemoryBackend diverged from PostgresBackend after the cap slot "
        f"freed: PG claimed {len(pg_after)} damped row(s), InMemory claimed "
        f"{len(mem_after)}"
    )


@pytest.mark.parametrize("mode", ["strict_fifo", "round_robin"])
async def test_partial_routing_queue_headroom_bounds_repended_claims_identically(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
    mode: str,
) -> None:
    """One free slot admits one oversampled re-pended candidate window.

    The holder remains running with one of two routing-queue slots occupied.
    Its four pending re-pended rows share one fairness cohort, so both backends
    must admit exactly ``headroom * dispatch_oversample`` (two), neither clamp
    partial capacity to zero nor claim the whole tail.
    """
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_routing_partial_holder"
    label_queue = f"parity_partial_label_{mode}"
    target_queue = f"parity_partial_target_{mode}"
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        for queue in (label_queue, target_queue):
            await _setup_pg_queue(conn, schema, queue, mode)
        await _ensure_pg_actor(conn, schema, actor, queue=label_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    for queue in (label_queue, target_queue):
        set_queue_mode(mem_backend, queue, mode)
    mem_backend.register_actor_config(actor=actor, queue=label_queue)

    args_list = [_args(job_id=new_job_id(), actor=actor, queue=label_queue) for _ in range(5)]
    pg_running = await _claim_rows(pg_backend, args_list, queue=label_queue, worker_id=pg_worker)
    mem_running = await _claim_rows(mem_backend, args_list, queue=label_queue, worker_id=mem_worker)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await move_actor_queue(conn, actor, target_queue, schema=schema)
    finally:
        if not conn.is_closed():
            await conn.close()
    mem_backend.register_actor_config(actor=actor, queue=target_queue)
    await _hand_back(pg_backend, pg_running, worker_id=pg_worker, label_queue=label_queue)
    await _hand_back(mem_backend, mem_running, worker_id=mem_worker, label_queue=label_queue)

    # Reclaim the moved tail through its assignment, then leave one row running
    # as the cap holder and hand the other four back for the measured round.
    pg_routed = await pg_backend.dispatch_batch(pg_worker, [target_queue], 10, _LEASE)
    mem_routed = await mem_backend.dispatch_batch(mem_worker, [target_queue], 10, _LEASE)
    assert (
        {row.id for row in pg_routed}
        == {row.id for row in mem_routed}
        == {args.id for args in args_list}
    )
    holder_id = args_list[0].id
    await _hand_back(
        pg_backend,
        [row for row in pg_routed if row.id != holder_id],
        worker_id=pg_worker,
        label_queue=label_queue,
    )
    await _hand_back(
        mem_backend,
        [row for row in mem_routed if row.id != holder_id],
        worker_id=mem_worker,
        label_queue=label_queue,
    )

    cap_bucket = queue_concurrency_reservation_name(target_queue)
    pg_cap = ConcurrencyReservation(
        name=cap_bucket,
        slots=2,
        lease=timedelta(minutes=10),
        schema=schema,
    )
    pg_pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]  # Why: the real WorkerDeps pool is what the reservation statements run on.
    await pg_cap.ensure_slots(pg_pool)
    pg_slot = await pg_cap.acquire(holder_id, pg_worker, pg_pool)
    mem_table = mem_backend.slot_table
    mem_table.ensure_slots(cap_bucket, 2)
    mem_slot = mem_table.acquire(
        cap_bucket,
        holder_id,
        mem_worker,
        timedelta(minutes=10),
        _IN_MEMORY_NOW,
    )
    assert mem_slot >= 0

    pg_claimed = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
    mem_claimed = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)

    assert len(pg_claimed) == 2, (
        "PostgreSQL must bound the holder's one-cohort re-pended window to "
        "one free slot times the default oversample of two"
    )
    assert {row.id for row in mem_claimed} == {row.id for row in pg_claimed}
    for rows in (pg_claimed, mem_claimed):
        assert all(row.queue == label_queue for row in rows)
        assert all(row.claimed_routing_queue == target_queue for row in rows)

    await pg_cap.release(pg_slot, pg_worker, pg_pool)
    assert mem_table.release(cap_bucket, mem_slot, mem_worker)


async def test_saturated_partition_damps_claims_identically(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A round-robin queue's per-partition budget damps the same rows on both
    backends: one tenant at its cap is claimed nothing while a sibling
    partition of the same queue flows, and both backends release it alike."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    queue = "parity_partition_q"
    actor = "parity_partition_actor"
    tenant_a = "tenant_a"
    cap = 2
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await _setup_pg_queue(conn, schema, queue, "round_robin")
        await set_queue_max_concurrent_per_key(conn, queue, cap, schema=schema)
        await _ensure_pg_actor(conn, schema, actor, queue=queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    set_queue_mode(mem_backend, queue, "round_robin")
    set_queue_max_concurrent_per_key_in_memory(mem_backend, queue, cap)
    mem_backend.register_actor_config(actor=actor, queue=queue)

    # Drive tenant A to its cap on both backends through the production
    # paths: the bucket is materialised empty, its first claims are admitted
    # (an empty bucket is full headroom), and each claimed job takes a slot.
    bucket = queue_partition_bucket_name(queue, normalize_fairness_key(tenant_a))
    pg_pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]  # Why: the real WorkerDeps pool is what the reservation statements run on.
    pg_partition = ConcurrencyReservation(
        name=bucket,
        slots=cap,
        lease=timedelta(minutes=10),
        schema=schema,
        keyed=True,
    )
    await pg_partition.ensure_slots(pg_pool)
    mem_table = mem_backend.slot_table
    mem_table.ensure_slots(bucket, cap, keyed=True)

    holders = [
        _args(job_id=new_job_id(), actor=actor, queue=queue, fairness_key=tenant_a)
        for _ in range(cap)
    ]
    pg_holders = await _claim_rows(pg_backend, holders, queue=queue, worker_id=pg_worker)
    mem_holders = await _claim_rows(mem_backend, holders, queue=queue, worker_id=mem_worker)
    pg_slots = [await pg_partition.acquire(row.id, pg_worker, pg_pool) for row in pg_holders]
    for row in mem_holders:
        assert (
            mem_table.acquire(bucket, row.id, mem_worker, timedelta(minutes=10), _IN_MEMORY_NOW)
            >= 0
        )

    damped = [
        _args(job_id=new_job_id(), actor=actor, queue=queue, fairness_key=tenant_a)
        for _ in range(3)
    ]
    healthy = [
        _args(job_id=new_job_id(), actor=actor, queue=queue, fairness_key="tenant_b")
        for _ in range(2)
    ]
    for args in damped + healthy:
        await pg_backend.enqueue(args)
        await mem_backend.enqueue(args)

    pg_claimed = await pg_backend.dispatch_batch(new_uuid(), [queue], 10, _LEASE)
    mem_claimed = await mem_backend.dispatch_batch(new_uuid(), [queue], 10, _LEASE)

    assert {row.id for row in pg_claimed} == {args.id for args in healthy}, (
        "PostgreSQL claimed a capped tenant's row, or suppressed a partition "
        "with budget left: the claim-time partition damper must key on "
        "(queue, fairness key)"
    )
    assert {row.id for row in mem_claimed} == {row.id for row in pg_claimed}, (
        "InMemoryBackend diverged from PostgresBackend on the partition "
        f"damper: InMemory claimed {len(mem_claimed)} row(s) where PG claimed "
        f"{len(pg_claimed)}"
    )

    # One unit of tenant A's budget frees: both backends admit the same bounded
    # slice of its backlog (headroom one, default oversample two).
    await pg_partition.release(pg_slots[0], pg_worker, pg_pool)
    assert mem_table.release(bucket, 0, mem_worker)
    pg_after = await pg_backend.dispatch_batch(new_uuid(), [queue], 10, _LEASE)
    mem_after = await mem_backend.dispatch_batch(new_uuid(), [queue], 10, _LEASE)
    assert {row.id for row in pg_after} == {args.id for args in damped[:2]}, (
        "PostgreSQL must bound the freed partition to its one free slot times "
        "the default oversample"
    )
    assert {row.id for row in mem_after} == {row.id for row in pg_after}, (
        "InMemoryBackend diverged from PostgresBackend after the partition's "
        f"budget freed: PG claimed {len(pg_after)}, InMemory {len(mem_after)}"
    )


# ── Durable override routing parity ────────────────────────────────────


async def _override_claim_only_from_target(
    backend: Backend,
    *,
    job_id: JobId,
    worker_id: UUID,
    label_queue: str,
    target_queue: str,
) -> JobRow:
    """The row is invisible to the label queue and claims on the override target."""
    label_rows = await backend.dispatch_batch(worker_id, [label_queue], 10, _LEASE)
    assert label_rows == [], (
        f"{type(backend).__name__} claimed an override row through its placement "
        f"label {label_queue!r}: {[str(row.id) for row in label_rows]}"
    )
    claimed = await backend.dispatch_batch(worker_id, [target_queue], 10, _LEASE)
    assert [row.id for row in claimed] == [job_id], (
        f"{type(backend).__name__} did not claim the override row on {target_queue!r}: "
        f"claimed {[str(row.id) for row in claimed]}"
    )
    row = claimed[0]
    assert row.queue == label_queue
    assert row.queue_override == target_queue
    assert row.claimed_routing_queue == target_queue
    stored = await backend.get(job_id)
    assert stored is not None
    assert (stored.queue, stored.queue_override) == (label_queue, target_queue)
    assert stored.claimed_routing_queue is None, (
        "a non-claim read must not fabricate the claim-time routing projection"
    )
    return row


async def _promote_scheduled_due(
    backend: Backend,
    schema: str,
    job_id: JobId,
    *,
    pg_pool: object,
) -> int:
    if isinstance(backend, InMemoryBackend):
        backend.advance_clock_to(backend._clock.now() + timedelta(minutes=5))  # pyright: ignore[reportPrivateUsage]  # Why: parity helper drives the fake clock explicitly.
        return await backend.scheduled_to_pending()
    async with pg_pool.acquire() as conn:  # type: ignore[attr-defined]  # Why: test helper takes the real asyncpg pool on the PG path.
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET scheduled_at = clock_timestamp() - interval '5 seconds' "  # Why: fixture-owned schema identifier; id is bound.
            "WHERE id = $1 AND status = 'scheduled'",
            job_id,
        )
    return await backend.scheduled_to_pending()


async def _make_pending_due(
    backend: Backend,
    schema: str,
    job_id: JobId,
    *,
    pg_pool: object,
) -> None:
    if isinstance(backend, InMemoryBackend):
        backend.advance_clock_to(backend._clock.now() + timedelta(minutes=5))  # pyright: ignore[reportPrivateUsage]  # Why: parity helper drives the fake clock explicitly.
        return
    async with pg_pool.acquire() as conn:  # type: ignore[attr-defined]  # Why: test helper takes the real asyncpg pool on the PG path.
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET scheduled_at = clock_timestamp() - interval '5 seconds' "  # Why: fixture-owned schema identifier; id is bound.
            "WHERE id = $1",
            job_id,
        )


async def _expire_running_lock(
    backend: Backend,
    schema: str,
    job_id: JobId,
    *,
    pg_pool: object,
) -> None:
    if isinstance(backend, InMemoryBackend):
        row = backend._jobs[job_id]  # pyright: ignore[reportPrivateUsage]  # Why: parity helper simulates an expired lease on the twin's store.
        backend._jobs[job_id] = replace(  # pyright: ignore[reportPrivateUsage]  # Why: same.
            row,
            lock_expires_at=backend._clock.now() - timedelta(seconds=1),  # pyright: ignore[reportPrivateUsage]  # Why: injected clock is the twin's arbiter.
        )
        return
    async with pg_pool.acquire() as conn:  # type: ignore[attr-defined]  # Why: test helper takes the real asyncpg pool on the PG path.
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET lock_expires_at = clock_timestamp() - interval '5 seconds' "  # Why: fixture-owned schema identifier; id is bound.
            "WHERE id = $1",
            job_id,
        )


async def test_override_row_routes_to_target_across_requeue_lifecycle(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A durable override pins routing across every re-pend/requeue path on both backends."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    pg_pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim.
    actor = "parity_override_lifecycle"
    home_queue = "parity_override_lifecycle_home"
    target_queue = "parity_override_lifecycle_gpu"
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with pg_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: real WorkerDeps pool.
        for queue in (home_queue, target_queue):
            await _setup_pg_queue(conn, schema, queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=home_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    mem_backend.register_actor_config(actor=actor, queue=home_queue)

    job_id = new_job_id()
    enqueue = _args(
        job_id=job_id,
        actor=actor,
        queue=home_queue,
        queue_override=target_queue,
        max_attempts=20,
    )
    await pg_backend.enqueue(enqueue)
    await mem_backend.enqueue(enqueue)

    async def claim_both() -> tuple[JobRow, JobRow]:
        pg_row = await _override_claim_only_from_target(
            pg_backend,
            job_id=job_id,
            worker_id=pg_worker,
            label_queue=home_queue,
            target_queue=target_queue,
        )
        mem_row = await _override_claim_only_from_target(
            mem_backend,
            job_id=job_id,
            worker_id=mem_worker,
            label_queue=home_queue,
            target_queue=target_queue,
        )
        return pg_row, mem_row

    error = ErrorInfo(error_class="ValueError", error_message="boom", error_traceback=None)

    pg_row, mem_row = await claim_both()

    # Failure retry through the retryable-failure writer, then promotion.
    for backend, worker, row in (
        (pg_backend, pg_worker, pg_row),
        (mem_backend, mem_worker, mem_row),
    ):
        await backend.mark_failed_or_retry(
            job_id,
            worker,
            error,
            timedelta(0),
            attempt=row.attempt,
            claim_epoch=row.claim_epoch,
        )
    await _promote_scheduled_due(pg_backend, schema, job_id, pg_pool=pg_pool)
    await _promote_scheduled_due(mem_backend, schema, job_id, pg_pool=pg_pool)
    pg_row, mem_row = await claim_both()

    # Crash/lease reclaim.
    await _expire_running_lock(pg_backend, schema, job_id, pg_pool=pg_pool)
    await _expire_running_lock(mem_backend, schema, job_id, pg_pool=pg_pool)
    assert (
        await pg_backend.reclaim_expired_locks(
            cancel_grace=timedelta(0), cleanup_grace=timedelta(0)
        )
        >= 1
    )
    assert (
        await mem_backend.reclaim_expired_locks(
            cancel_grace=timedelta(0), cleanup_grace=timedelta(0)
        )
        >= 1
    )
    await _make_pending_due(pg_backend, schema, job_id, pg_pool=pg_pool)
    await _make_pending_due(mem_backend, schema, job_id, pg_pool=pg_pool)
    pg_row, mem_row = await claim_both()

    # Admission denial / snooze.
    for backend, worker, row in (
        (pg_backend, pg_worker, pg_row),
        (mem_backend, mem_worker, mem_row),
    ):
        outcome = await backend.mark_snoozed(
            job_id,
            worker,
            timedelta(seconds=30),
            outcome="rate_limit_denied",
            attempt=row.attempt,
            claim_epoch=row.claim_epoch,
        )
        assert outcome == "scheduled"
    await _promote_scheduled_due(pg_backend, schema, job_id, pg_pool=pg_pool)
    await _promote_scheduled_due(mem_backend, schema, job_id, pg_pool=pg_pool)
    pg_row, mem_row = await claim_both()

    # Shutdown release.
    for backend, worker, row in (
        (pg_backend, pg_worker, pg_row),
        (mem_backend, mem_worker, mem_row),
    ):
        outcome = await backend.mark_interrupted(
            job_id,
            worker,
            attempt=row.attempt,
            claim_epoch=row.claim_epoch,
            hold=timedelta(0),
        )
        assert outcome == "pending"
    pg_row, mem_row = await claim_both()

    # Operator retry of a terminal failure.
    for backend, worker, row in (
        (pg_backend, pg_worker, pg_row),
        (mem_backend, mem_worker, mem_row),
    ):
        await backend.mark_failed_or_retry(
            job_id,
            worker,
            error,
            None,
            attempt=row.attempt,
            claim_epoch=row.claim_epoch,
        )
        assert await backend.retry_job(job_id) is True
    await claim_both()


@pytest.mark.parametrize("mode", ["strict_fifo", "round_robin"])
async def test_override_rows_obey_target_queue_pause_not_home_queue(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
    mode: str,
) -> None:
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = f"parity_override_pause_{mode}"
    home_queue = f"parity_override_pause_home_{mode}"
    target_queue = f"parity_override_pause_target_{mode}"
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        for queue in (home_queue, target_queue):
            await _setup_pg_queue(conn, schema, queue, mode)
        await _ensure_pg_actor(conn, schema, actor, queue=home_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    for queue in (home_queue, target_queue):
        set_queue_mode(mem_backend, queue, mode)
    mem_backend.register_actor_config(actor=actor, queue=home_queue)

    first_id, second_id = new_job_id(), new_job_id()
    first_enqueue = _args(
        job_id=first_id,
        actor=actor,
        queue=home_queue,
        queue_override=target_queue,
    )
    await pg_backend.enqueue(first_enqueue)
    await mem_backend.enqueue(first_enqueue)

    # A paused home queue must not block the override target.
    await pg_backend.set_queue_paused(home_queue, True)
    await mem_backend.set_queue_paused(home_queue, True)
    pg_first = await _override_claim_only_from_target(
        pg_backend,
        job_id=first_id,
        worker_id=pg_worker,
        label_queue=home_queue,
        target_queue=target_queue,
    )
    mem_first = await _override_claim_only_from_target(
        mem_backend,
        job_id=first_id,
        worker_id=mem_worker,
        label_queue=home_queue,
        target_queue=target_queue,
    )
    assert (pg_first.queue_override, mem_first.queue_override) == (
        target_queue,
        target_queue,
    )

    # Pausing the target stops the next override row independently of the home queue.
    second_enqueue = _args(
        job_id=second_id,
        actor=actor,
        queue=home_queue,
        queue_override=target_queue,
    )
    await pg_backend.enqueue(second_enqueue)
    await mem_backend.enqueue(second_enqueue)
    await pg_backend.set_queue_paused(target_queue, True)
    await mem_backend.set_queue_paused(target_queue, True)
    await pg_backend.set_queue_paused(home_queue, False)
    await mem_backend.set_queue_paused(home_queue, False)
    for backend, worker in ((pg_backend, pg_worker), (mem_backend, mem_worker)):
        assert await backend.dispatch_batch(worker, [home_queue], 10, _LEASE) == []
        assert await backend.dispatch_batch(worker, [target_queue], 10, _LEASE) == []

    await pg_backend.set_queue_paused(target_queue, False)
    await mem_backend.set_queue_paused(target_queue, False)
    await _override_claim_only_from_target(
        pg_backend,
        job_id=second_id,
        worker_id=pg_worker,
        label_queue=home_queue,
        target_queue=target_queue,
    )
    await _override_claim_only_from_target(
        mem_backend,
        job_id=second_id,
        worker_id=mem_worker,
        label_queue=home_queue,
        target_queue=target_queue,
    )


@pytest.mark.parametrize("mode", ["strict_fifo", "round_robin"])
async def test_override_rows_obey_target_queue_cap_not_home_queue_cap(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
    mode: str,
) -> None:
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    pg_pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]
    actor = f"parity_override_cap_{mode}"
    home_queue = f"parity_override_cap_home_{mode}"
    target_queue = f"parity_override_cap_target_{mode}"
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with pg_pool.acquire() as conn:  # type: ignore[union-attr]
        for queue in (home_queue, target_queue):
            await _setup_pg_queue(conn, schema, queue, mode)
        await _ensure_pg_actor(conn, schema, actor, queue=home_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    for queue in (home_queue, target_queue):
        set_queue_mode(mem_backend, queue, mode)
    mem_backend.register_actor_config(actor=actor, queue=home_queue)

    first_id, second_id = new_job_id(), new_job_id()
    for job_id in (first_id, second_id):
        enqueue = _args(
            job_id=job_id,
            actor=actor,
            queue=home_queue,
            queue_override=target_queue,
        )
        await pg_backend.enqueue(enqueue)
        await mem_backend.enqueue(enqueue)

    target_bucket = queue_concurrency_reservation_name(target_queue)
    home_bucket = queue_concurrency_reservation_name(home_queue)
    pg_target_cap = ConcurrencyReservation(
        name=target_bucket, slots=1, lease=timedelta(minutes=10), schema=schema
    )
    await pg_target_cap.ensure_slots(pg_pool)  # type: ignore[arg-type]
    mem_table = mem_backend.slot_table
    mem_table.ensure_slots(target_bucket, 1)

    pg_holder = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 1, _LEASE)
    mem_holder = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 1, _LEASE)
    assert [row.id for row in mem_holder] == [row.id for row in pg_holder]
    holder_id = pg_holder[0].id
    remaining_id = second_id if holder_id == first_id else first_id

    pg_slot = await pg_target_cap.acquire(holder_id, pg_worker, pg_pool)  # type: ignore[arg-type]
    mem_slot = mem_table.acquire(
        target_bucket, holder_id, mem_worker, timedelta(minutes=10), _IN_MEMORY_NOW
    )
    assert mem_slot >= 0

    # A saturated target-queue cap dams the remaining override row on both backends.
    assert await pg_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE) == []
    assert await mem_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE) == []

    await pg_target_cap.release(pg_slot, pg_worker, pg_pool)  # type: ignore[arg-type]
    assert mem_table.release(target_bucket, mem_slot, mem_worker)

    # Saturation on the actor's HOME queue cap must not dam the target-queue row.
    pg_home_cap = ConcurrencyReservation(
        name=home_bucket, slots=1, lease=timedelta(minutes=10), schema=schema
    )
    await pg_home_cap.ensure_slots(pg_pool)  # type: ignore[arg-type]
    pg_home_slot = await pg_home_cap.acquire(holder_id, pg_worker, pg_pool)  # type: ignore[arg-type]
    mem_table.ensure_slots(home_bucket, 1)
    mem_home_slot = mem_table.acquire(
        home_bucket, holder_id, mem_worker, timedelta(minutes=10), _IN_MEMORY_NOW
    )
    assert mem_home_slot >= 0
    try:
        pg_claimed = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
        mem_claimed = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
        assert [row.id for row in pg_claimed] == [remaining_id]
        assert [row.id for row in mem_claimed] == [remaining_id]
        assert all(row.claimed_routing_queue == target_queue for row in pg_claimed + mem_claimed)
    finally:
        await pg_home_cap.release(pg_home_slot, pg_worker, pg_pool)  # type: ignore[arg-type]
        assert mem_table.release(home_bucket, mem_home_slot, mem_worker)


async def test_override_rows_obey_target_queue_partition_budget_not_home_partition(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    pg_pool = clean_jobs_app.deps.worker_pool  # type: ignore[union-attr]
    actor = "parity_override_partition"
    home_queue = "parity_override_partition_home"
    target_queue = "parity_override_partition_gpu"
    tenant = "tenant_gpu"
    pg_worker = new_uuid()
    mem_worker = new_uuid()

    async with pg_pool.acquire() as conn:  # type: ignore[union-attr]
        for queue in (home_queue, target_queue):
            await _setup_pg_queue(conn, schema, queue, "round_robin")
            await set_queue_max_concurrent_per_key(conn, queue, 1, schema=schema)
        await _ensure_pg_actor(conn, schema, actor, queue=home_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    for queue in (home_queue, target_queue):
        set_queue_mode(mem_backend, queue, "round_robin")
        set_queue_max_concurrent_per_key_in_memory(mem_backend, queue, 1)
    mem_backend.register_actor_config(actor=actor, queue=home_queue)

    holder_id, remaining_id = new_job_id(), new_job_id()
    for job_id in (holder_id, remaining_id):
        enqueue = _args(
            job_id=job_id,
            actor=actor,
            queue=home_queue,
            queue_override=target_queue,
            fairness_key=tenant,
        )
        await pg_backend.enqueue(enqueue)
        await mem_backend.enqueue(enqueue)

    pg_holder = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 1, _LEASE)
    mem_holder = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 1, _LEASE)
    assert [row.id for row in mem_holder] == [row.id for row in pg_holder]
    claimed_holder = pg_holder[0].id
    still_pending = remaining_id if claimed_holder == holder_id else holder_id

    target_bucket = queue_partition_bucket_name(target_queue, normalize_fairness_key(tenant))
    home_bucket = queue_partition_bucket_name(home_queue, normalize_fairness_key(tenant))
    pg_partition = ConcurrencyReservation(
        name=target_bucket,
        slots=1,
        lease=timedelta(minutes=10),
        schema=schema,
        keyed=True,
    )
    await pg_partition.ensure_slots(pg_pool)  # type: ignore[arg-type]
    pg_slot = await pg_partition.acquire(claimed_holder, pg_worker, pg_pool)  # type: ignore[arg-type]
    mem_table = mem_backend.slot_table
    mem_table.ensure_slots(target_bucket, 1, keyed=True)
    mem_slot = mem_table.acquire(
        target_bucket, claimed_holder, mem_worker, timedelta(minutes=10), _IN_MEMORY_NOW
    )
    assert mem_slot >= 0

    assert await pg_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE) == []
    assert await mem_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE) == []

    await pg_partition.release(pg_slot, pg_worker, pg_pool)  # type: ignore[arg-type]
    assert mem_table.release(target_bucket, mem_slot, mem_worker)

    # Saturated partition on the actor's home queue must not dam the target queue.
    pg_home_partition = ConcurrencyReservation(
        name=home_bucket,
        slots=1,
        lease=timedelta(minutes=10),
        schema=schema,
        keyed=True,
    )
    await pg_home_partition.ensure_slots(pg_pool)  # type: ignore[arg-type]
    pg_home_slot = await pg_home_partition.acquire(claimed_holder, pg_worker, pg_pool)  # type: ignore[arg-type]
    mem_table.ensure_slots(home_bucket, 1, keyed=True)
    mem_home_slot = mem_table.acquire(
        home_bucket, claimed_holder, mem_worker, timedelta(minutes=10), _IN_MEMORY_NOW
    )
    assert mem_home_slot >= 0
    try:
        pg_claimed = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
        mem_claimed = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 10, _LEASE)
        assert [row.id for row in pg_claimed] == [still_pending]
        assert [row.id for row in mem_claimed] == [still_pending]
        assert all(row.claimed_routing_queue == target_queue for row in pg_claimed + mem_claimed)
    finally:
        await pg_home_partition.release(pg_home_slot, pg_worker, pg_pool)  # type: ignore[arg-type]
        assert mem_table.release(home_bucket, mem_home_slot, mem_worker)


async def test_scheduled_promotion_wakes_override_target_on_both_backends(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_sweep_override"
    home_queue = "parity_sweep_override_home"
    target_queue = "parity_sweep_override_gpu"
    job_id = new_job_id()
    future = datetime.now(UTC) + timedelta(hours=1)

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        for queue in (home_queue, target_queue):
            await _setup_pg_queue(conn, schema, queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=home_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    mem_backend.register_actor_config(actor=actor, queue=home_queue)

    enqueue = _args(
        job_id=job_id,
        actor=actor,
        queue=home_queue,
        queue_override=target_queue,
        scheduled_at=future,
    )
    await pg_backend.enqueue(enqueue)
    await mem_backend.enqueue(enqueue)

    async with (
        mem_backend.subscribe_wake(queues=[target_queue]) as mem_target_wake,
        mem_backend.subscribe_wake(queues=[home_queue]) as mem_home_wake,
    ):
        mem_backend.advance_clock_to(future + timedelta(minutes=1))
        assert await mem_backend.scheduled_to_pending() == 1
        assert mem_target_wake.is_set(), "the twin promotion did not wake the override target"
        assert not mem_home_wake.is_set(), "the twin promotion woke the placement label"

    listener = await asyncio.wait_for(asyncpg.connect(module_pg_schema.pg_dsn), timeout=10)
    pg_payloads: list[str] = []
    pg_target_wake = asyncio.Event()

    def on_notify(_conn: object, _pid: int, _channel: str, payload: str) -> None:
        pg_payloads.append(payload)
        if payload == target_queue:
            pg_target_wake.set()

    try:
        await listener.add_listener(wake_channel(schema), on_notify)
        async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET scheduled_at = clock_timestamp() - interval '5 seconds' "
                "WHERE id = $1",
                job_id,
            )
        assert await pg_backend.scheduled_to_pending() == 1
        await asyncio.wait_for(pg_target_wake.wait(), timeout=2)
    finally:
        await listener.close()

    assert pg_payloads.count(target_queue) == 1
    assert home_queue not in pg_payloads, (
        f"the promotion woke the placement label instead of the override target: {pg_payloads}"
    )


async def test_override_rows_follow_target_round_robin_fairness_cohort(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_override_round_robin"
    home_queue = "parity_override_round_robin_home"
    target_queue = "parity_override_round_robin_gpu"
    high_id = JobId(UUID(int=101))
    same_cohort_second_id = JobId(UUID(int=102))
    other_cohort_id = JobId(UUID(int=103))

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, home_queue, "strict_fifo")
        await _setup_pg_queue(conn, schema, target_queue, "round_robin")
        await _ensure_pg_actor(conn, schema, actor, queue=home_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    set_queue_mode(mem_backend, target_queue, "round_robin")
    mem_backend.register_actor_config(actor=actor, queue=home_queue)

    for enqueue in (
        _args(
            job_id=high_id,
            actor=actor,
            queue=home_queue,
            queue_override=target_queue,
            fairness_key="cohort_a",
            priority=10,
        ),
        _args(
            job_id=same_cohort_second_id,
            actor=actor,
            queue=home_queue,
            queue_override=target_queue,
            fairness_key="cohort_a",
            priority=0,
        ),
        _args(
            job_id=other_cohort_id,
            actor=actor,
            queue=home_queue,
            queue_override=target_queue,
            fairness_key="cohort_b",
            priority=0,
        ),
    ):
        await pg_backend.enqueue(enqueue)
        await mem_backend.enqueue(enqueue)

    pg_claimed = await pg_backend.dispatch_batch(new_uuid(), [target_queue], 2, _LEASE)
    mem_claimed = await mem_backend.dispatch_batch(new_uuid(), [target_queue], 2, _LEASE)
    expected = {high_id, other_cohort_id}
    assert {row.id for row in pg_claimed} == expected, (
        "round-robin target queue must interleave the two fairness cohorts for "
        f"override rows, got {[str(row.id) for row in pg_claimed]}"
    )
    assert {row.id for row in mem_claimed} == expected
    for row in (*pg_claimed, *mem_claimed):
        assert row.claimed_routing_queue == target_queue


async def test_override_claim_advances_only_the_target_queue_cursor(
    module_pg_schema: ModulePgSchema,
    clean_jobs_app: JobsApp,
) -> None:
    """A mixed-round override claim must not strand later work on its label queue."""
    schema = module_pg_schema.schema_name
    pg_backend = clean_jobs_app.backend
    actor = "parity_override_cursor"
    home_queue = "parity_override_cursor_home"
    target_queue = "parity_override_cursor_target"
    override_id = JobId(UUID(int=200))
    lower_home_id = JobId(UUID(int=100))

    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _setup_pg_queue(conn, schema, home_queue, "strict_fifo")
        await _setup_pg_queue(conn, schema, target_queue, "strict_fifo")
        await _ensure_pg_actor(conn, schema, actor, queue=home_queue)

    mem_backend = InMemoryBackend(clock=FakeClock(_IN_MEMORY_NOW))
    mem_backend.register_actor_config(actor=actor, queue=home_queue)
    clean_jobs_app.deps.settings.claim_cursor_reset_seconds = 3600.0
    mem_backend._claim_cursor_reset_seconds = 3600.0  # pyright: ignore[reportPrivateUsage]  # Why: parity setup enables the same live-cursor configuration as PG.

    override = _args(
        job_id=override_id,
        actor=actor,
        queue=home_queue,
        queue_override=target_queue,
    )
    await pg_backend.enqueue(override)
    await mem_backend.enqueue(override)
    pg_override = await pg_backend.dispatch_batch(new_uuid(), [home_queue, target_queue], 1, _LEASE)
    mem_override = await mem_backend.dispatch_batch(
        new_uuid(), [home_queue, target_queue], 1, _LEASE
    )
    assert [row.id for row in pg_override] == [override_id]
    assert [row.id for row in mem_override] == [override_id]

    # A skewed producer can mint a lower id after the mixed claim. Polling the
    # placement queue alone must remain unbounded: the override was claimed
    # from the target queue and is not evidence of progress on this queue.
    lower_home = _args(job_id=lower_home_id, actor=actor, queue=home_queue)
    await pg_backend.enqueue(lower_home)
    await mem_backend.enqueue(lower_home)
    pg_home = await pg_backend.dispatch_batch(new_uuid(), [home_queue], 1, _LEASE)
    mem_home = await mem_backend.dispatch_batch(new_uuid(), [home_queue], 1, _LEASE)

    assert (
        [row.id for row in pg_home],
        [row.id for row in mem_home],
    ) == ([lower_home_id], [lower_home_id])


async def test_cursor_exempt_override_rows_claim_below_the_live_cursor_on_both_backends(
    clean_jobs_app: JobsApp,
) -> None:
    """Both cursor-exempt override shapes claim below a live cursor on both
    backends: re-pends whose override survives or retargets (assignment_routed)
    and a pure retarget whose override differs from its placement label while
    still not assignment-routed.
    """
    pg_backend = clean_jobs_app.backend
    actor = "parity_exempt_cursor"
    schema = clean_jobs_app.deps.settings.schema_name
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await _ensure_pg_actor(conn, schema, actor)

    pinned = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue="default",
        queue_override="default",
        payload={},
        max_attempts=5,
        retry_kind="transient",
        scheduled_at=_SCHEDULED_AT,
    )
    retargeted = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue="origin_label_q",
        queue_override="default",
        payload={},
        max_attempts=5,
        retry_kind="transient",
        scheduled_at=_SCHEDULED_AT,
    )
    pure_retarget = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue="origin_label_q",
        queue_override="default",
        payload={},
        max_attempts=5,
        retry_kind="transient",
        scheduled_at=_SCHEDULED_AT,
    )
    producer = _args(job_id=new_job_id(), actor=actor, queue="default")
    assert (
        pinned.id < producer.id and retargeted.id < producer.id and pure_retarget.id < producer.id
    )
    args_list = [pinned, retargeted, producer]
    for args in args_list:
        await pg_backend.enqueue(args)
    mem_backend = await _make_in_memory(args_list)
    clean_jobs_app.deps.settings.claim_cursor_reset_seconds = 3600.0
    mem_backend._claim_cursor_reset_seconds = 3600.0

    # Round 1 claims every row and arms the cursor at the newest id.
    pg_worker = new_uuid()
    mem_worker = new_uuid()
    pg_rows = await pg_backend.dispatch_batch(pg_worker, ["default"], 10, _LEASE)
    mem_rows = await mem_backend.dispatch_batch(mem_worker, ["default"], 10, _LEASE)
    assert len(pg_rows) == 3 and len(mem_rows) == 3

    # The pure-retarget row arrives pending below the live cursor without
    # assignment routing, so only the override-vs-label predicate leg admits it.
    await pg_backend.enqueue(pure_retarget)
    await mem_backend.enqueue(pure_retarget)
    for backend in (pg_backend, mem_backend):
        stored = await backend.get(pure_retarget.id)
        assert stored is not None
        assert stored.queue_override != stored.queue
        assert stored.assignment_routed is False
        assert stored.status == "pending"

    # Both re-pended override rows re-enter through the production retry seam;
    # the producer row stays claimed so the cursor stays armed above them.
    pg_by_id = {row.id: row for row in pg_rows}
    mem_by_id = {row.id: row for row in mem_rows}
    for backend, by_id, worker in (
        (pg_backend, pg_by_id, pg_worker),
        (mem_backend, mem_by_id, mem_worker),
    ):
        for row_id in (pinned.id, retargeted.id):
            outcome = await backend.mark_retry_after(
                row_id,
                worker,
                timedelta(0),
                attempt=by_id[row_id].attempt,
                claim_epoch=by_id[row_id].claim_epoch,
            )
            assert outcome in {"pending", "scheduled"}, outcome

    # After the first dispatch, every exempt override row must claim on both
    # backends without waiting out a reset window.
    expected = {pinned.id, retargeted.id, pure_retarget.id}
    pg_round2 = await pg_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    mem_round2 = await mem_backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert {row.id for row in pg_round2} == expected, (
        f"PG must claim every cursor-exempt override row; got {[r.id for r in pg_round2]!r}"
    )
    assert {row.id for row in mem_round2} == expected, (
        "the InMemory twin diverged from PG on the cursor-exempt override "
        f"rows: claimed {[r.id for r in mem_round2]!r}"
    )
