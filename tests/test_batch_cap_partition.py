"""Bulk-tier cap enforcement partitions admission per actor.

``_batch_cap_refusals`` (PG) / ``_batch_cap_refusals`` (InMemory)
(InMemory) refused the ENTIRE enqueue_batch / enqueue_batch_fast call
when any single actor's group exceeded its cap - all-or-nothing across
actors. A parent enqueuing a mixed-actor sub-batch where one child actor
is capped lost the whole call: nothing enqueued for anyone.

The evolved contract: multi-entrypoint admission routes items with free
room instead of failing wholesale, and whole-batch atomicity is the
appropriate model only where no per-actor constraint exists. Thus: an
over-cap actor's items are refused as a
group (never partially filled - the single path refuses a capped enqueue
outright, and filling "up to" the cap would admit items whose ordering
the caller never chose), every other actor's items are admitted, and the
refusal surfaces after the admitted items are inserted as
:class:`~taskq.exceptions.BatchMaxPendingExceededError` - the bulk-tier
sibling of :class:`~taskq.exceptions.PartialBatchError`, which is the
house pattern for partial batch admission (succeeded count + failed
indices + per-failure exceptions).
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq import actor
from taskq.backend._enqueue import _enqueue_batch
from taskq.batch import EnqueueItem
from taskq.client._args import build_enqueue_args
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.client._jobs import JobsClient
from taskq.exceptions import (
    BackpressureError,
    BatchMaxPendingExceededError,
    MaxPendingExceededError,
    PartialBatchError,
)
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend

from .test_enqueue_coverage import (
    _SCHEMA_LABEL,
    _SQL,
    _FakeEnqueueConn,
    _full_record,
    _Record,
)

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _Payload(BaseModel):
    value: int = 0


@actor(name="cap_partition_healthy")
async def _healthy_ref(_payload: _Payload) -> None:
    pass


@actor(name="cap_partition_capped", max_pending=1)
async def _capped_ref(_payload: _Payload) -> None:
    pass


@actor(name="cap_partition_capped_b", max_pending=1)
async def _capped_b_ref(_payload: _Payload) -> None:
    pass


@actor(name="cap_partition_admitted_rows_capped", max_pending=1)
async def _admitted_rows_capped_ref(_payload: _Payload) -> None:
    """Dedicated actors for the admitted-rows test, so its rows cannot disturb
    the exact per-actor counts other PostgreSQL tests in this module assert."""


@actor(name="cap_partition_admitted_rows_healthy")
async def _admitted_rows_healthy_ref(_payload: _Payload) -> None: ...


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(start=_START))


def _args(ref: Any, value: int = 0, *, max_pending: int | None = None) -> Any:
    return build_enqueue_args(
        ref,
        _Payload(value=value),
        max_pending=max_pending if max_pending is not None else ref.max_pending,
    )


async def _seed_one_pending(backend: InMemoryBackend, ref: Any) -> None:
    """One existing pending job for *ref*'s actor (its first slot)."""
    await backend.enqueue(_args(ref, 99))


def _stored_count(backend: InMemoryBackend, actor_name: str) -> int:
    return sum(1 for row in backend._jobs.values() if row.actor == actor_name)


# ── Backend tier: enqueue_batch partitions per actor ────────────────────


async def test_backend_enqueue_batch_partitions_admission_per_actor() -> None:
    """Mixed batch, one capped actor: healthy actors' items are inserted,
    the capped actor's items are refused with attribution, and the refusal
    raises after the admitted rows are stored."""
    backend = _make_backend()
    await _seed_one_pending(backend, _capped_ref)

    args_list = [
        _args(_healthy_ref, 0),
        _args(_capped_ref, 1),
        _args(_healthy_ref, 2),
        _args(_capped_ref, 3),
        _args(_healthy_ref, 4),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend.enqueue_batch(args_list)

    err = exc_info.value
    # Attribution: one refusal per over-cap actor, indices into the
    # caller's list, and the admitted count - everything a targeted
    # retry of only the refused items needs.
    assert [r.actor for r in err.refusals] == [_capped_ref.name]
    assert err.refusals[0].current_count == 1
    assert err.refusals[0].max_pending == 1
    assert err.refused_indices == {_capped_ref.name: [1, 3]}
    assert err.admitted_count == 3
    # The admitted rows ride the refusal in admitted-item order, so a caller
    # reconciling the handles it built for the batch can point them at the
    # rows that were actually written.
    assert [row.id for row in err.admitted_rows] == [
        args_list[0].id,
        args_list[2].id,
        args_list[4].id,
    ]
    assert [row.actor for row in err.admitted_rows] == [_healthy_ref.name] * 3
    # The healthy actor's items were admitted despite the sibling refusal.
    assert _stored_count(backend, _healthy_ref.name) == 3
    # The capped actor admitted nothing past its single stored slot.
    assert _stored_count(backend, _capped_ref.name) == 1


async def test_backend_enqueue_batch_all_refused_admits_nothing() -> None:
    """A batch where every item belongs to over-cap actors admits nothing
    and still raises the typed batch refusal (not the single-path
    MaxPendingExceededError)."""
    backend = _make_backend()
    await _seed_one_pending(backend, _capped_ref)

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend.enqueue_batch([_args(_capped_ref, 0), _args(_capped_ref, 1)])

    assert exc_info.value.admitted_count == 0
    assert exc_info.value.admitted_rows == ()
    assert exc_info.value.refused_indices == {_capped_ref.name: [0, 1]}
    assert _stored_count(backend, _capped_ref.name) == 1


async def test_backend_enqueue_batch_exact_fill_is_admitted() -> None:
    """M1 boundary survives the partition: a batch that fills an actor
    exactly to its cap is admitted (existing + batch > cap refuses)."""
    backend = _make_backend()
    # Cap 2 with one stored row: one more item fills it exactly (1 + 1 > 2
    # is False), so the batch is admitted.
    await backend.enqueue(_args(_capped_ref, 99, max_pending=2))

    rows = await backend.enqueue_batch([_args(_capped_ref, 0, max_pending=2)])

    assert len(rows) == 1
    assert _stored_count(backend, _capped_ref.name) == 2


async def test_backend_enqueue_batch_multi_refusal_attribution() -> None:
    """TWO over-cap actors in one mixed batch (every earlier partition
    test refuses exactly one): ``refusals`` names both, in group order (first
    appearance in the caller's list), each with its own per-actor
    ``refused_indices``, and ``admitted_count`` counts only the healthy
    actor's items - everything a caller needs to retry several refused
    groups at once."""
    backend = _make_backend()
    await _seed_one_pending(backend, _capped_ref)
    await _seed_one_pending(backend, _capped_b_ref)

    args_list = [
        _args(_healthy_ref, 0),
        _args(_capped_ref, 1),
        _args(_capped_b_ref, 2),
        _args(_healthy_ref, 3),
        _args(_capped_ref, 4),
        _args(_capped_b_ref, 5),
        _args(_healthy_ref, 6),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend.enqueue_batch(args_list)

    err = exc_info.value
    # Group order = first appearance: capped (item 1) before capped_b
    # (item 2) - the order a caller walking refusals alongside
    # refused_indices relies on.
    assert [r.actor for r in err.refusals] == [_capped_ref.name, _capped_b_ref.name]
    assert err.refused_indices == {
        _capped_ref.name: [1, 4],
        _capped_b_ref.name: [2, 5],
    }
    assert err.admitted_count == 3
    assert _stored_count(backend, _healthy_ref.name) == 3
    assert _stored_count(backend, _capped_ref.name) == 1
    assert _stored_count(backend, _capped_b_ref.name) == 1
    # Handler-safety rationale, pinned: the docstring's "deliberately not
    # a MaxPendingExceededError subclass" is a contract callers depend on
    # (handlers for that type assume nothing was enqueued) - and the
    # shared BackpressureError base still catches it for generic handlers.
    assert not isinstance(err, MaxPendingExceededError)
    assert isinstance(err, BackpressureError)


async def test_backend_enqueue_batch_refusal_includes_would_dedupe_items() -> None:
    """Whole-group refusal is whole-GROUP: an over-cap actor's items are
    refused even when one of them would have deduped for free against a
    stored idempotency pair (the aggregate discount cannot admit PART of
    a group). The stored dedup row must be untouched, and the would-dedupe
    item's index must appear in refused_indices - a caller retrying only
    the refused indices re-sends it, and it dedupes again for free."""
    backend = _make_backend()
    seed = build_enqueue_args(
        _capped_ref,
        _Payload(value=99),
        idempotency_key="dedup-key",
        idempotency_scope="",
    )
    seeded = await backend.enqueue(seed)
    # The seed fills the actor's single cap slot.

    args_list = [
        build_enqueue_args(
            _capped_ref,
            _Payload(value=0),
            idempotency_key="dedup-key",
            idempotency_scope="",
        ),
        _args(_capped_ref, 1),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend.enqueue_batch(args_list)

    err = exc_info.value
    # Discount math: existing 1 + admitted (2 items - 1 deduped) = 2 > 1
    # → the whole group refuses, including the would-dedupe item.
    assert err.refused_indices == {_capped_ref.name: [0, 1]}
    assert err.admitted_count == 0
    # The stored dedup row is untouched: nothing new for this actor.
    assert backend._jobs[seeded.id].id == seeded.id
    assert _stored_count(backend, _capped_ref.name) == 1


async def test_backend_enqueue_batch_discounts_stored_idempotency_pairs() -> None:
    """Pure-retry batches at a full cap are admitted: items whose
    (scope, key) pair is already stored dedupe instead of writing, so
    the aggregate admission discounts them - parity with the PG tier's
    ON CONFLICT discount. The old in-memory mirror re-checked caps per
    item without the discount and refused mid-batch."""
    backend = _make_backend()
    seed = build_enqueue_args(
        _capped_ref,
        _Payload(value=99),
        idempotency_key="retry-key",
        idempotency_scope="",
    )
    seeded = await backend.enqueue(seed)
    assert _stored_count(backend, _capped_ref.name) == 1

    retries = [
        build_enqueue_args(
            _capped_ref,
            _Payload(value=i),
            idempotency_key="retry-key",
            idempotency_scope="",
        )
        for i in range(2)
    ]

    rows = await backend.enqueue_batch(retries)

    assert [row.id for row in rows] == [seeded.id, seeded.id]
    assert _stored_count(backend, _capped_ref.name) == 1


# ── Backend tier: enqueue_batch_fast partitions per actor ───────────────


async def test_backend_enqueue_batch_fast_partitions_admission_per_actor() -> None:
    """The COPY tier gets the same per-actor partition: within-cap actors'
    rows are written, the over-cap actor's items raise the typed refusal."""
    backend = _make_backend()
    await _seed_one_pending(backend, _capped_ref)

    args_list = [
        _args(_healthy_ref, 0),
        _args(_capped_ref, 1),
        _args(_healthy_ref, 2),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend.enqueue_batch_fast(args_list)

    assert exc_info.value.refused_indices == {_capped_ref.name: [1]}
    assert exc_info.value.admitted_count == 2
    # The COPY tier reports a row count rather than rows, so it cannot name
    # the admitted rows; the field stays empty here by contract.
    assert exc_info.value.admitted_rows == ()
    assert _stored_count(backend, _healthy_ref.name) == 2
    assert _stored_count(backend, _capped_ref.name) == 1


# ── Client tier: JobsClient.enqueue_batch ───────────────────────────────


async def test_client_enqueue_batch_mixed_actor_partition() -> None:
    """JobsClient.enqueue_batch no longer aborts the whole call at its
    pre-check: the backend is the single enforcement point, the healthy
    actors' items are committed, and the typed refusal reaches the caller
    with item indices into the caller's list."""
    backend = _make_backend()
    client = JobsClient(backend=backend, clock=FakeClock(start=_START))
    await _seed_one_pending(backend, _capped_ref)

    items = [
        EnqueueItem(actor_ref=_healthy_ref, payload=_Payload(value=0)),
        EnqueueItem(actor_ref=_capped_ref, payload=_Payload(value=1)),
        EnqueueItem(actor_ref=_healthy_ref, payload=_Payload(value=2)),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await client.enqueue_batch(items)

    assert exc_info.value.refused_indices == {_capped_ref.name: [1]}
    assert exc_info.value.admitted_count == 2
    assert _stored_count(backend, _healthy_ref.name) == 2


# ── Client tier: SubJobEnqueuer converts to the house partial error ────


async def test_sub_enqueuer_conn_batch_converts_to_partial_batch_error() -> None:
    """The parent-facing sub-job API surfaces the partition through its
    established PartialBatchError shape (the same type its no-connection
    fallback already raises), so actor code handles one error contract
    across all connection modes."""
    backend = _make_backend()
    enqueuer = SubJobEnqueuer(None, None, backend)
    await _seed_one_pending(backend, _capped_ref)

    items = [
        EnqueueItem(actor_ref=_healthy_ref, payload=_Payload(value=0)),
        EnqueueItem(actor_ref=_capped_ref, payload=_Payload(value=1)),
        EnqueueItem(actor_ref=_healthy_ref, payload=_Payload(value=2)),
        EnqueueItem(actor_ref=_capped_ref, payload=_Payload(value=3)),
    ]

    # Why a dummy connection: InMemoryBackend ignores it; the point is to
    # route through the connection arm of SubJobEnqueuer.enqueue_batch.
    conn = cast_asyncpg_conn(object())

    with pytest.raises(PartialBatchError) as exc_info:
        await enqueuer.enqueue_batch(items, connection=conn)

    err = exc_info.value
    assert err.succeeded_count == 2
    assert err.total == 4
    assert [idx for idx, _ in err.failed_items] == [1, 3]
    for _, item_exc in err.failed_items:
        assert isinstance(item_exc, MaxPendingExceededError)
        assert item_exc.actor == _capped_ref.name
        assert item_exc.current_count == 1
        assert item_exc.max_pending == 1
    assert _stored_count(backend, _healthy_ref.name) == 2
    assert _stored_count(backend, _capped_ref.name) == 1


def cast_asyncpg_conn(obj: object) -> asyncpg.Connection:
    return obj  # type: ignore[return-value]  # Why: InMemoryBackend ignores the connection object; the cast only satisfies the typed signature.


# ── PG module tier: partition on a caller-owned open transaction ────────


class _CapturingConn(_FakeEnqueueConn):
    """Records every fetch's (sql, args) so a test can assert exactly
    which items reached the batch INSERT."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []

    async def fetch(self, sql: str, *args: object) -> list[_Record]:
        self.fetch_calls.append((sql, args))
        return await super().fetch(sql, *args)


def _pg_mixed_args() -> list[Any]:
    from taskq._ids import new_job_id

    healthy = replace(_args(_healthy_ref, 0), actor="cap_partition_pg_healthy")
    capped = replace(_args(_capped_ref, 1), actor="cap_partition_pg_capped")
    healthy2 = replace(_args(_healthy_ref, 2), actor="cap_partition_pg_healthy")
    # Distinct ids so the returning-records join is unambiguous.
    healthy = replace(healthy, id=new_job_id())
    capped = replace(capped, id=new_job_id())
    healthy2 = replace(healthy2, id=new_job_id())
    return [healthy, capped, healthy2]


async def test_pg_enqueue_batch_inserts_admitted_items_only() -> None:
    """The PG bulk tier partitions on the inserting connection: the
    unnest INSERT receives only the within-cap actors' arrays, and the
    typed refusal raises after those items are inserted."""
    args_list = _pg_mixed_args()
    admitted_ids = [args_list[0].id, args_list[2].id]

    def _rec(args: Any) -> _Record:
        return _Record({**_full_record(job_id=args.id), "actor": args.actor})

    conn = _CapturingConn(
        fetch_map={
            # count_pending_jobs: the capped actor holds one row.
            "GROUP BY actor": [_Record({"actor": args_list[1].actor, "cnt": 1})],
            # The batch INSERT's RETURNING * sees only the admitted items.
            "INSERT INTO": [_rec(args_list[0]), _rec(args_list[2])],
        }
    )

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await _enqueue_batch(
            None,
            _SQL,
            _SCHEMA_LABEL,
            args_list,
            connection=conn,  # type: ignore[arg-type]  # Why: fake conn models a caller-owned open transaction
        )

    err = exc_info.value
    assert err.refused_indices == {args_list[1].actor: [1]}
    assert err.admitted_count == 2
    assert [row.id for row in err.admitted_rows] == admitted_ids
    # One aggregated count query for the whole (mixed-actor) batch - the
    # per-actor admission never degrades to one count per actor (the
    # unit-tier pin for the aggregation TI7's integration test
    # covers at the client layer).
    count_calls = [c for c in conn.fetch_calls if "GROUP BY actor" in c[0]]
    assert len(count_calls) == 1
    # The INSERT statement ran exactly once and carried only the admitted
    # items' ids - the refused actor's item never reached the statement.
    insert_calls = [c for c in conn.fetch_calls if "INSERT INTO" in c[0]]
    assert len(insert_calls) == 1
    assert list(insert_calls[0][1][0]) == admitted_ids


async def test_pg_enqueue_batch_abort_mode_refuses_whole_call() -> None:
    """refuse_whole_batch_on_cap=True (the enqueue_batch_atomic chunk
    arm) keeps the legacy all-or-nothing contract: MaxPendingExceededError
    raises before any INSERT, so the caller's transaction rolls back
    everything."""
    args_list = _pg_mixed_args()

    conn = _CapturingConn(
        fetch_map={
            "GROUP BY actor": [_Record({"actor": args_list[1].actor, "cnt": 1})],
        }
    )

    with pytest.raises(MaxPendingExceededError) as exc_info:
        await _enqueue_batch(
            None,
            _SQL,
            _SCHEMA_LABEL,
            args_list,
            connection=conn,  # type: ignore[arg-type]  # Why: fake conn models a caller-owned open transaction
            refuse_whole_batch_on_cap=True,
        )

    assert exc_info.value.actor == args_list[1].actor
    # Nothing reached the INSERT: the refusal fired at admission time.
    assert not any("INSERT INTO" in c[0] for c in conn.fetch_calls)


async def test_pg_partition_refusal_logs_and_records_per_refused_actor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A partitioned bulk refusal is a producer-pressure event PER refused
    actor: one ``max-pending-exceeded`` warning and one
    ``record_backpressure_error(actor, kind="max_pending")`` call each -
    parity with the single-enqueue path's log+metric pair. Neither was
    pinned by the partition tests; an operator's backpressure dashboards read
    these, so a silent regression would blank them."""
    from taskq.backend import _enqueue as enqueue_mod

    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        enqueue_mod,
        "record_backpressure_error",
        lambda actor, *, kind="max_pending": calls.append((actor, kind)),
    )

    healthy = replace(_args(_healthy_ref, 0), actor="cap_partition_pg_log_healthy")
    capped_a = replace(_args(_capped_ref, 1), actor="cap_partition_pg_log_capped_a")
    capped_b = replace(_args(_capped_b_ref, 2), actor="cap_partition_pg_log_capped_b")
    args_list = [healthy, capped_a, capped_b]

    def _rec(args: Any) -> _Record:
        return _Record({**_full_record(job_id=args.id), "actor": args.actor})

    conn = _FakeEnqueueConn(
        fetch_map={
            # count_pending_jobs: both capped actors hold one row each.
            "GROUP BY actor": [
                _Record({"actor": capped_a.actor, "cnt": 1}),
                _Record({"actor": capped_b.actor, "cnt": 1}),
            ],
            # The admitted healthy item's RETURNING *.
            "INSERT INTO": [_rec(healthy)],
        }
    )

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(BatchMaxPendingExceededError),
    ):
        await _enqueue_batch(
            None,
            _SQL,
            _SCHEMA_LABEL,
            args_list,
            connection=conn,  # type: ignore[arg-type]  # Why: fake conn models a caller-owned open transaction
        )

    # One metric per refused actor, in refusals (group) order.
    assert calls == [
        (capped_a.actor, "max_pending"),
        (capped_b.actor, "max_pending"),
    ]
    # One warning per refused actor, carrying the refusal's facts.
    entries = [e for e in logs if e["event"] == "max-pending-exceeded"]
    assert [(e["actor"], e["log_level"]) for e in entries] == [
        (capped_a.actor, "warning"),
        (capped_b.actor, "warning"),
    ]
    assert all(e["current_count"] == 1 and e["max_pending"] == 1 for e in entries)


# ── PG integration tier: caller-owned transaction durability ────────────


@pytest.mark.integration
async def test_pg_caller_txn_admitted_items_follow_commit_and_rollback(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Durability of the admitted items on a caller-owned open
    transaction is the CALLER's commit/rollback decision: enqueue_batch
    inserts the within-cap actors' items and raises the typed refusal
    with the transaction still open and valid. Commit keeps the admitted
    items; rollback discards them. The in-memory mirror cannot prove
    durability - only real Postgres can."""
    from .test_rt_cron_harness import count_jobs, cron_settings, pool_backend

    schema: str = module_pg_schema.schema_name
    backend = pool_backend(cron_settings(schema), module_pg_pool)
    client = JobsClient(backend)
    # One stored pending row fills the capped actor's single slot.
    await backend.enqueue(_args(_capped_ref, 99))

    mixed = [
        EnqueueItem(actor_ref=_healthy_ref, payload=_Payload(value=0)),
        EnqueueItem(actor_ref=_capped_ref, payload=_Payload(value=1)),
        EnqueueItem(actor_ref=_healthy_ref, payload=_Payload(value=2)),
    ]

    # Commit scenario: the refusal raises inside the open transaction,
    # the admitted items are inserted but uncommitted, and commit makes
    # them durable.
    tx = clean_pg_conn.transaction()
    await tx.start()
    try:
        with pytest.raises(BatchMaxPendingExceededError) as exc_info:
            await client.enqueue_batch(mixed, connection=clean_pg_conn)
    except BaseException:
        await tx.rollback()
        raise
    await tx.commit()

    assert exc_info.value.refused_indices == {_capped_ref.name: [1]}
    assert exc_info.value.admitted_count == 2
    assert await count_jobs(clean_pg_conn, schema, _healthy_ref.name) == 2
    assert await count_jobs(clean_pg_conn, schema, _capped_ref.name) == 1

    # Rollback scenario: the same batch shape inside a second
    # transaction, rolled back after the refusal - the admitted items
    # are discarded; the committed scenario's rows and the seed remain.
    # Why try/finally: the rollback is the scenario, so it must run on
    # both the pass and fail paths - without double-invocation if the
    # refusal assertion itself fails.
    tx = clean_pg_conn.transaction()
    await tx.start()
    try:
        with pytest.raises(BatchMaxPendingExceededError):
            await client.enqueue_batch(mixed, connection=clean_pg_conn)
    finally:
        await tx.rollback()

    assert await count_jobs(clean_pg_conn, schema, _healthy_ref.name) == 2
    assert await count_jobs(clean_pg_conn, schema, _capped_ref.name) == 1


@pytest.mark.integration
async def test_pg_enqueue_batch_reports_the_admitted_rows(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The PostgreSQL bulk tier names the rows it admitted on a cap refusal.

    A partially admitted batch returns nothing, so the only way a caller can
    reconcile the handles it built is for the refusal to carry the admitted
    rows. They arrive in admitted-item order, which is what a deferred replay
    pairs its members against.
    """
    from .test_rt_cron_harness import cron_settings, pool_backend

    backend = pool_backend(cron_settings(module_pg_schema.schema_name), module_pg_pool)
    await _seed_one_pending(backend, _admitted_rows_capped_ref)
    holder = await backend.enqueue(
        build_enqueue_args(
            _admitted_rows_healthy_ref,
            _Payload(value=99),
            idempotency_key="admitted-holder",
        )
    )
    args_list = [
        build_enqueue_args(
            _admitted_rows_healthy_ref,
            _Payload(value=0),
            idempotency_key="admitted-holder",
        ),
        _args(_admitted_rows_capped_ref, 1),
        _args(_admitted_rows_healthy_ref, 2),
    ]

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await backend.enqueue_batch(args_list)

    err = exc_info.value
    assert err.refused_indices == {_admitted_rows_capped_ref.name: [1]}
    # A deduplicated admission resolves to its stored holder, not the id the
    # rejected insert carried; the fresh admission keeps its own id.
    assert [row.id for row in err.admitted_rows] == [holder.id, args_list[2].id]
    assert err.admitted_rows[0].payload == {"value": 99}
    assert [row.actor for row in err.admitted_rows] == [
        _admitted_rows_healthy_ref.name,
        _admitted_rows_healthy_ref.name,
    ]
    assert err.admitted_count == len(err.admitted_rows) == 2
