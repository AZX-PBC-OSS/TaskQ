"""Unit tests for Backend.count_active_jobs."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest

from taskq._ids import new_uuid
from taskq.backend._sql_templates import render
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args

from ._read_bounds import assert_selective_jobs_access, plan_index_usage, seed_terminal_jobs

if TYPE_CHECKING:
    from taskq.testing.fixtures import JobsApp

_CLOCK_START = datetime(2025, 1, 1, tzinfo=UTC)
_LEASE = timedelta(seconds=60)


async def test_count_active_jobs_empty_queues() -> None:
    """Empty queues list returns 0."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    assert await backend.count_active_jobs([]) == 0


async def test_count_active_jobs_no_jobs() -> None:
    """Queues with no jobs returns 0."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    assert await backend.count_active_jobs(["default"]) == 0


async def test_count_active_jobs_pending() -> None:
    """Pending jobs are counted."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    await backend.enqueue(make_enqueue_args(queue="default"))
    await backend.enqueue(make_enqueue_args(queue="default"))
    assert await backend.count_active_jobs(["default"]) == 2


async def test_count_active_jobs_running() -> None:
    """Running jobs are counted."""
    from datetime import timedelta

    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    # Register the actor so dispatch_batch finds it (mirrors PG's
    # actor_config requirement - candidates come FROM the registry).
    backend.register_actor_config(actor="test_actor")
    await backend.enqueue(make_enqueue_args(queue="default", scheduled_at=_CLOCK_START))
    await backend.dispatch_batch(
        backend._worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert await backend.count_active_jobs(["default"]) == 1


async def test_count_active_jobs_scheduled() -> None:
    """Scheduled (future) jobs are counted."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    await backend.enqueue(
        make_enqueue_args(queue="default", scheduled_at=datetime(2030, 1, 1, tzinfo=UTC))
    )
    assert await backend.count_active_jobs(["default"]) == 1


async def test_count_active_jobs_terminal_excluded() -> None:
    """Terminal jobs (succeeded, failed, etc.) are not counted."""
    from datetime import timedelta

    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    # Register the actor so dispatch_batch finds it (mirrors PG's
    # actor_config requirement - candidates come FROM the registry).
    backend.register_actor_config(actor="test_actor")
    await backend.enqueue(make_enqueue_args(queue="default", scheduled_at=_CLOCK_START))
    dispatched = await backend.dispatch_batch(
        backend._worker_id, ["default"], limit=1, lock_lease=timedelta(seconds=60)
    )
    await backend.mark_succeeded(
        dispatched[0].id, backend._worker_id, None, attempt=1, claim_epoch=1
    )
    assert await backend.count_active_jobs(["default"]) == 0


async def test_count_active_jobs_multi_queue() -> None:
    """Counts across multiple queues."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    await backend.enqueue(make_enqueue_args(queue="default"))
    await backend.enqueue(make_enqueue_args(queue="priority"))
    await backend.enqueue(make_enqueue_args(queue="other"))
    assert await backend.count_active_jobs(["default", "priority"]) == 2


async def test_count_active_jobs_queue_subset() -> None:
    """Only counts jobs in the specified queues."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    await backend.enqueue(make_enqueue_args(queue="default"))
    await backend.enqueue(make_enqueue_args(queue="priority"))
    assert await backend.count_active_jobs(["default"]) == 1


async def test_count_active_jobs_nonexistent_queue() -> None:
    """Non-existent queue names return 0 (no error)."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    assert await backend.count_active_jobs(["nonexistent"]) == 0


@pytest.mark.integration
async def test_pg_count_active_jobs(clean_jobs_app: JobsApp) -> None:
    """PostgresBackend.count_active_jobs matches inserted rows."""
    backend = clean_jobs_app.backend
    await backend.enqueue(make_enqueue_args(queue="default", actor="test_actor"))
    await backend.enqueue(make_enqueue_args(queue="default", actor="test_actor"))
    await backend.enqueue(make_enqueue_args(queue="priority", actor="test_actor"))
    assert await backend.count_active_jobs(["default"]) == 2
    assert await backend.count_active_jobs(["default", "priority"]) == 3
    assert await backend.count_active_jobs([]) == 0


async def test_count_active_jobs_counts_override_target_not_placement_label() -> None:
    """A durable override routes the count: the target queue sees the row and
    the placement label does not, so a worker draining the target reads the
    work waiting there (the drain monitor's idle signal)."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    await backend.enqueue(make_enqueue_args(queue="placed", queue_override="target"))
    assert await backend.count_active_jobs(["target"]) == 1
    assert await backend.count_active_jobs(["placed"]) == 0
    assert await backend.count_active_jobs(["target", "placed"]) == 1


async def test_count_active_jobs_counts_running_override_row_on_its_target() -> None:
    """A claimed override row still counts under its target while running: the
    row keeps the override through the claim, so the target stays occupied
    until the attempt settles."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    backend.register_actor_config(actor="test_actor", queue="home")
    await backend.enqueue(
        make_enqueue_args(queue="placed", queue_override="target", scheduled_at=_CLOCK_START)
    )
    claimed = await backend.dispatch_batch(backend._worker_id, ["target"], 1, _LEASE)
    assert len(claimed) == 1
    assert await backend.count_active_jobs(["target"]) == 1
    assert await backend.count_active_jobs(["placed"]) == 0


async def test_count_active_jobs_counts_repend_assignment_route_not_placement_label() -> None:
    """A re-pended assignment-routed row counts under the actor's stored queue:
    dispatch serves it from there, so the placement label must not hold the
    count (a draining worker on the label would wait on work it never gets)."""
    backend = InMemoryBackend(FakeClock(_CLOCK_START))
    backend.register_actor_config(actor="test_actor", queue="home")
    args = make_enqueue_args(queue="placed", scheduled_at=_CLOCK_START)
    await backend.enqueue(args)
    [claimed] = await backend.dispatch_batch(backend._worker_id, ["placed"], 1, _LEASE)
    outcome = await backend.mark_retry_after(
        args.id,
        backend._worker_id,
        timedelta(0),
        attempt=claimed.attempt,
        claim_epoch=claimed.claim_epoch,
    )
    assert outcome == "scheduled"
    assert await backend.count_active_jobs(["home"]) == 1
    assert await backend.count_active_jobs(["placed"]) == 0


@pytest.mark.integration
async def test_pg_count_active_jobs_routes_effective_queue(clean_jobs_app: JobsApp) -> None:
    """PostgreSQL counts by the effective routing target too: a durable
    override and a re-pended assignment-routed row read under the queue that
    will dispatch them, never under the historical placement label."""
    backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim; WorkerDeps carries settings at runtime.
    worker = new_uuid()
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same shim.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, max_pending, queue) '  # noqa: S608  # Why: the schema identifier is the fixture's own validated name; every value below is a fixed literal or $-bound.
            "VALUES ('test_actor', NULL, NULL, 'home') "
            "ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue"
        )

    await backend.enqueue(make_enqueue_args(queue="placed", queue_override="target"))
    assert await backend.count_active_jobs(["target"]) == 1
    assert await backend.count_active_jobs(["placed"]) == 0

    repend = make_enqueue_args(queue="placed")
    await backend.enqueue(repend)
    [claimed] = await backend.dispatch_batch(worker, ["placed"], 1, _LEASE)
    outcome = await backend.mark_retry_after(
        repend.id, worker, timedelta(0), attempt=claimed.attempt, claim_epoch=claimed.claim_epoch
    )
    assert outcome == "scheduled"
    assert await backend.count_active_jobs(["home"]) == 1
    assert await backend.count_active_jobs(["placed"]) == 0


@pytest.mark.integration
async def test_pg_count_active_jobs_falls_back_to_labels_without_actor_config(
    clean_jobs_app: JobsApp,
) -> None:
    """Actor deregistration can leave re-pended and running rows without a
    config row. Their effective route falls back to the placement label on
    both live-status arms, never to a queue the deleted config used to name."""
    backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim; WorkerDeps carries settings at runtime.
    worker = new_uuid()
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same shim.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) '  # noqa: S608  # Why: schema is the fixture's validated identifier; values are fixed literals.
            "VALUES ('departed_actor', 'former_home')"
        )

    repend = make_enqueue_args(actor="departed_actor", queue="repend_label")
    running = make_enqueue_args(actor="departed_actor", queue="running_label")
    await backend.enqueue(repend)
    await backend.enqueue(running)
    claims = await backend.dispatch_batch(worker, ["repend_label", "running_label"], 2, _LEASE)
    assert len(claims) == 2
    by_id = {claim.id: claim for claim in claims}
    claim = by_id[repend.id]
    outcome = await backend.mark_retry_after(
        repend.id, worker, timedelta(0), attempt=claim.attempt, claim_epoch=claim.claim_epoch
    )
    assert outcome == "scheduled"
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same shim.
        await conn.execute(
            f'DELETE FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is the fixture's validated identifier; actor is $1-bound.
            "departed_actor",
        )

    assert await backend.count_active_jobs(["repend_label", "running_label"]) == 2
    assert await backend.count_active_jobs(["former_home"]) == 0


@pytest.mark.integration
async def test_pg_count_active_jobs_uses_selective_live_access_paths(
    clean_jobs_app: JobsApp,
) -> None:
    """The drain monitor polls this read throughout a worker's lifetime.

    Effective routing must not turn that poll into a walk over terminal
    history or every other queue's live backlog: the requested queues must
    be reached through selective queue or actor access paths.
    """
    backend = clean_jobs_app.backend
    schema = clean_jobs_app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING shim; WorkerDeps carries settings at runtime.
    await backend.enqueue(make_enqueue_args(queue="default"))
    await backend.enqueue_batch_fast([make_enqueue_args(queue="other") for _ in range(20_000)])
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: same shim.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) '  # noqa: S608  # Why: schema is the fixture's validated identifier; values are fixed literals.
            "VALUES ('assigned_actor', 'default')"
        )
        await seed_terminal_jobs(conn, schema, 50_000)
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
        raw = await conn.fetchval(
            f"EXPLAIN (FORMAT JSON) {render(schema).count_active_jobs}",
            ["default"],
        )

    parsed = json.loads(raw) if isinstance(raw, str) else raw
    usage = plan_index_usage(parsed[0]["Plan"])
    assert not any(node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage), (
        f"the drain count sequential-scans jobs: {usage}"
    )
    assert_selective_jobs_access(parsed[0]["Plan"], allow_running_only=True)
