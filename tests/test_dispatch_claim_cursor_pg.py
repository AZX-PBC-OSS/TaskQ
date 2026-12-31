"""The claim cursor against real Postgres: the end-to-end cursor-behavior
pins, red before the cursor exists.

The unit pins (``tests/test_claim_cursor.py``) pin the store; these pin
the WIRE-up - that the dispatch path actually feeds the cursor from
claimed rows, actually bounds the claim query with it, and that the
stranding trade the design accepts is BOUNDED on a real backend:

1. **the stranding bound** (the mutation target): a lower-id job inserted
   mid-flight - a skewed producer's UUIDv7 clock behind the worker's
   cursor - is claimable only after the jitter reset forgets the cursor;
   the pin proves the claim lands within one reset window.
2. **per-queue isolation**: another queue's high-water mark never strands
   a fresh queue's row - the memory is per queue, so a queue with no
   cursor of its own claims unbound.
3. **selection parity, cursor on vs off**: under monotone FIFO seeding -
   claim order == id order, the steady state - the cursor is a
   correctness no-op: the same rows claim in the same rounds.
4. **the round-robin exemption**: an RR queue's round ignores the cursor
   entirely (the id-seek contradicts cohort fairness - a bounded RR
   round would strand whole cohorts for the window; documented, not
   shipped).
5. **the off switch**: ``claim_cursor_reset_seconds=0`` runs the naive
   shape for operators who opt out.

The skewed lower-id rows every pin needs are minted by rewinding
uuid7's nanosecond clock (``uuid7(nanoseconds=...)``): a real UUIDv7
with a real producer's behind-the-worker timestamp, exactly the
"concurrent inserts with lower ids" shape the jitter reset exists to
bound.
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest
import uuid_utils

from taskq._ids import new_job_id, new_uuid
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_CURSOR_SQL
from taskq.backend._protocol import EnqueueArgs, JobRow
from taskq.testing.fixtures import JobsApp
from taskq.worker.queue_ops import retarget_queue_overrides

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=30)
_PAST = datetime(2025, 1, 1, tzinfo=UTC)

#: The jitter window the stranding pins run at: short enough that the
#: end-to-end wait is test-shaped, long enough that the cursor is live
#: across the pin's first rounds. The production default is 60s.
_SHORT_RESET = 1.0

#: Poll cadence while waiting out a reset window.
_POLL_S = 0.05


def _args(actor: str, queue: str = "default") -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_PAST,
    )


def _skewed_args(
    actor: str,
    queue: str,
    behind_seconds: float,
    queue_override: str | None = None,
) -> EnqueueArgs:
    """A row whose UUIDv7 mints BEHIND the worker's cursor: the skewed-
    producer shape. uuid7's 48-bit ms clock rewound by *behind_seconds*."""
    from uuid import UUID as _UUID

    minted = uuid_utils.uuid7(  # noqa: TID251  # Why: the skewed-mint needs the explicit-timestamp uuid7 form (a behind-the-worker clock); new_job_id() is the now-minting seam.
        nanoseconds=int(datetime.now(UTC).timestamp() * 1e9) - int(behind_seconds * 1e9)
    )
    return EnqueueArgs(
        id=_UUID(bytes=minted.bytes),
        actor=actor,
        queue=queue,
        queue_override=queue_override,
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_PAST,
    )


async def _ensure_actor(app: JobsApp, actor: str, queue: str = "default") -> None:
    schema = app.deps.settings.schema_name
    async with app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, queue, metadata) '  # noqa: S608  # Why: schema is fixture-derived (validated at settings load), not user input; every value is $-bound.
            "VALUES ($1, NULL, $2, '{}') ON CONFLICT (actor) DO UPDATE SET max_concurrent = NULL",
            actor,
            queue,
        )


# ── 1. the stranding bound (the pin the mutation check breaks) ─────────


async def test_a_lower_id_job_is_claimed_within_one_reset_window(
    clean_jobs_app: JobsApp,
) -> None:
    """A skewed producer mints a UUIDv7 BELOW the worker's cursor. Under a
    live cursor that row is invisible to the claim query; the jitter reset
    is what makes it claimable. The pin: the row claims within one reset
    window (+ poll slack), proving the stranding bound is the window and
    nothing else."""
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = _SHORT_RESET
    await _ensure_actor(app, "skew")

    # Seed + claim a first batch: the cursor lands on the newest id.
    for _ in range(3):
        await app.backend.enqueue(_args("skew"))
    rows = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert len(rows) == 3, "the first (cursor-free) round claims the whole seed"

    # Hold the cursor's injected clock still across the enqueue and immediate
    # round: a slow real-PG round trip must not expire the premise before the
    # assertion runs. The reset poll below restores the live clock, so its
    # deadline still measures the real jittered reset.
    cursor = app.backend._claim_cursor  # pyright: ignore[reportPrivateUsage] # Why: this is the cursor's explicit clock-injection seam, used only to make the immediate-exclusion premise deterministic.
    live_clock = cursor._clock  # pyright: ignore[reportPrivateUsage] # Why: see above.
    frozen_at = live_clock()
    cursor._clock = lambda: frozen_at  # pyright: ignore[reportPrivateUsage] # Why: see above.
    try:
        skewed = _skewed_args("skew", "default", behind_seconds=10.0)
        await app.backend.enqueue(skewed)

        # While the cursor is live the skewed row is invisible: an immediate
        # round must come back empty. This is the initial exclusion the reset
        # window exists to bound - a cursor that never binds would claim here.
        excluded = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    finally:
        cursor._clock = live_clock  # pyright: ignore[reportPrivateUsage] # Why: see above.
    assert not excluded, "a live cursor must exclude the below-cursor row immediately"

    # Poll in rounds: empty while the cursor is live, then it claims.
    started = time.monotonic()
    deadline = _SHORT_RESET * 1.5 + 1.5  # the bound + poll slack
    claimed: list[JobRow] = []
    while time.monotonic() - started < deadline:
        claimed = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
        if claimed:
            break
        await asyncio.sleep(_POLL_S)
    elapsed = time.monotonic() - started
    assert claimed and any(r.id == skewed.id for r in claimed), (
        f"the skewed lower-id job must claim within one reset window "
        f"(waited {elapsed:.2f}s of a {deadline:.2f}s deadline): the "
        "stranding bound is the jitter window, and the window never came"
    )


# ── 2. per-queue isolation ─────────────────────────────────────────────


async def test_another_queues_cursor_never_strands_a_fresh_queue(
    clean_jobs_app: JobsApp,
) -> None:
    """Queue ``hot`` claimed (its cursor climbed high); queue ``fresh``
    receives a row whose id is BELOW that cursor. The memory is per queue:
    a round polling only ``fresh`` has no fresh-cursor to bound it and
    must claim immediately, never wait on hot's high-water mark."""
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = 3600.0  # a window no pin outlives
    await _ensure_actor(app, "hot", queue="hot")
    await _ensure_actor(app, "fresh", queue="fresh")

    await app.backend.enqueue(_args("hot", "hot"))
    rows = await app.backend.dispatch_batch(new_uuid(), ["hot"], 10, _LEASE)
    assert len(rows) == 1

    below = _skewed_args("fresh", "fresh", behind_seconds=60.0)
    await app.backend.enqueue(below)
    rows = await app.backend.dispatch_batch(new_uuid(), ["fresh"], 10, _LEASE)
    assert [r.id for r in rows] == [below.id], (
        "a queue with its OWN (empty) claim history must claim unbound: "
        "hot's cursor is hot's memory, and a global cursor would strand "
        "fresh's below-cursor row for the whole window"
    )


async def test_cursor_claim_projects_the_assignment_queue_for_a_repended_row(
    clean_jobs_app: JobsApp,
) -> None:
    """The cursor-rendered claim keeps the moved-actor routing projection.

    A live target-queue cursor strands the skewed producer-placed row, proving
    this round uses the cursor statement. The re-pended row is exempt from that
    bound, claims through the actor's new assignment, and still carries its
    historical label beside the claim-time routing queue.
    """
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = 3600.0
    actor = "cursor_routing"
    source = "cursor_routing_source"
    target = "cursor_routing_target"
    await _ensure_actor(app, actor, queue=source)
    await _ensure_actor(app, "cursor_target_seed", queue=target)

    # Arm the target cursor, then strand a lower-id producer-placed row behind
    # it. That row is the behavioural witness that the final claim is bounded.
    await app.backend.enqueue(_args("cursor_target_seed", target))
    seed = await app.backend.dispatch_batch(new_uuid(), [target], 1, _LEASE)
    assert len(seed) == 1
    skewed = _skewed_args("cursor_target_seed", target, behind_seconds=60.0)
    await app.backend.enqueue(skewed)

    # Claim the future moved row on the source, move its actor, and hand the
    # running row back through the production re-pend seam. Its id also sits
    # below the target cursor, so only the re-pended exemption admits it.
    moved = _skewed_args(actor, source, behind_seconds=60.0)
    await app.backend.enqueue(moved)
    source_worker = new_uuid()
    claimed = await app.backend.dispatch_batch(source_worker, [source], 1, _LEASE)
    assert [row.id for row in claimed] == [moved.id]
    schema = app.deps.settings.schema_name
    conn = await asyncpg.connect(str(app.deps.settings.pg_dsn))
    try:
        await move_actor_queue(conn, actor, target, schema=schema)
    finally:
        if not conn.is_closed():
            await conn.close()
    assert (
        await app.backend.mark_retry_after(
            moved.id,
            source_worker,
            timedelta(0),
            attempt=claimed[0].attempt,
            claim_epoch=claimed[0].claim_epoch,
        )
        == "scheduled"
    )

    reclaimed = await app.backend.dispatch_batch(new_uuid(), [target], 10, _LEASE)

    assert [row.id for row in reclaimed] == [moved.id], (
        "the assignment-routed row must claim under the live target cursor while "
        "the below-cursor producer-placed row remains stranded"
    )
    assert reclaimed[0].queue == source
    assert reclaimed[0].claimed_routing_queue == target


async def test_repended_pinned_override_claims_below_live_cursor(
    clean_jobs_app: JobsApp,
) -> None:
    """A durable-override job re-pended below a live strict-FIFO cursor must
    claim immediately, matching the unpinned re-pend exemption."""
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = 3600.0
    queue = "override_cursor_q"
    actor = "override_cursor_actor"
    await _ensure_actor(app, actor, queue=queue)

    pinned = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        queue_override=queue,
        payload={},
        max_attempts=5,
        retry_kind="transient",
        scheduled_at=_PAST,
    )
    producer = _args(actor, queue)
    assert pinned.id < producer.id, "pinned id must precede producer id so the cursor sits above it"
    await app.backend.enqueue(pinned)
    await app.backend.enqueue(producer)

    # Claim both so the cursor advances to the newer id, then re-pend both
    # through the production retry seam. Both ids now sit below the cursor.
    worker = new_uuid()
    claimed = await app.backend.dispatch_batch(worker, [queue], 10, _LEASE)
    assert {row.id for row in claimed} == {pinned.id, producer.id}
    by_id = {row.id: row for row in claimed}
    for row in (by_id[pinned.id], by_id[producer.id]):
        outcome = await app.backend.mark_retry_after(
            row.id,
            worker,
            timedelta(0),
            attempt=row.attempt,
            claim_epoch=row.claim_epoch,
        )
        assert outcome in {"pending", "scheduled"}, outcome

    # The re-pended rows return to the claimable population as pending, not
    # scheduled: an immediately-due re-pend that landed as scheduled would
    # strand the rows behind a due window instead of the cursor.
    statuses: list[JobRow | None] = [
        await app.backend.get(row_id) for row_id in (pinned.id, producer.id)
    ]
    assert [r.status if r is not None else None for r in statuses] == [
        "pending",
        "pending",
    ], statuses

    again = await app.backend.dispatch_batch(new_uuid(), [queue], 10, _LEASE)
    assert {row.id for row in again} == {pinned.id, producer.id}, (
        "both re-pended rows sit below the live strict-FIFO cursor and must "
        "claim immediately without waiting for the cursor reset window; "
        f"got {[row.id for row in again]!r}"
    )


# ── 3. selection parity: cursor on vs off under monotone FIFO ─────────


async def test_under_monotone_fifo_the_cursor_is_a_selection_noop(
    clean_jobs_app: JobsApp,
) -> None:
    """The steady state: monotone-id FIFO seeds - claim order == id order -
    so the cursor must select the same rows the naive shape would: all
    five rows claim in one round with the cursor live."""
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = 3600.0
    await _ensure_actor(app, "fifo")

    ids = []
    for _ in range(5):
        args = _args("fifo")
        ids.append(args.id)
        await app.backend.enqueue(args)
    rows = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert {r.id for r in rows} == set(ids), (
        "under monotone FIFO the opt-in cursor must be selection-inert: "
        "all 5 monotone rows claim in one round with the cursor live"
    )


# ── 4. the round-robin exemption ───────────────────────────────────────


async def test_round_robin_rounds_ignore_the_cursor(
    clean_jobs_app: JobsApp,
) -> None:
    """An RR queue's cohort fairness is id-order-blind by design; the
    cursor's id-bound would strand whole cohorts for a jitter window (the
    cohort starvation the mode exists to prevent). RR rounds are EXEMPT:
    a below-cursor row still claims."""
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = 3600.0
    await _ensure_actor(app, "rr")

    await app.backend.enqueue(_args("rr"))
    rows = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert len(rows) == 1

    below = _skewed_args("rr", "default", behind_seconds=60.0)
    await app.backend.enqueue(below)

    # Flip the mode the way a queue-ops writer does: the table row, then
    # the seam invalidation (a writer that skipped it would serve the
    # mode cache's 5s-stale strict mode - the stale-mode shape
    # QueueStateCache's docstring documents, not the rr exemption).
    schema = app.deps.settings.schema_name
    async with app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await conn.execute(
            f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '  # noqa: S608  # Why: schema is fixture-derived (validated at settings load), not user input; every value is $-bound.
            "ON CONFLICT (name) DO UPDATE SET mode = $2",
            "default",
            "round_robin",
        )
    from taskq.backend._dispatch import invalidate_queue_state_caches

    invalidate_queue_state_caches()
    rows = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert [r.id for r in rows] == [below.id], (
        "an RR round must ignore the claim cursor: the id-bound would "
        "strand whole fairness cohorts for a jitter window"
    )


# ── 5. the off switch ──────────────────────────────────────────────────


async def test_reset_seconds_zero_runs_the_naive_shape(
    clean_jobs_app: JobsApp,
) -> None:
    """``claim_cursor_reset_seconds=0``: the cursor is inert end-to-end -
    a below-cursor row claims IMMEDIATELY (no jitter wait), which is the
    naive shape."""
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = 0.0
    await _ensure_actor(app, "off")

    await app.backend.enqueue(_args("off"))
    rows = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert len(rows) == 1

    below = _skewed_args("off", "default", behind_seconds=60.0)
    await app.backend.enqueue(below)
    rows = await app.backend.dispatch_batch(new_uuid(), ["default"], 10, _LEASE)
    assert [r.id for r in rows] == [below.id], (
        "with the cursor disabled a below-cursor row must claim "
        "immediately: the off switch is the naive shape, the stranding "
        "trade vanishes"
    )


async def test_retargeted_override_row_claims_below_the_live_cursor(
    clean_jobs_app: JobsApp,
) -> None:
    """A never-claimed row retargeted onto a queue by retarget_queue_overrides
    carries an id that predates the target queue's live cursor; the
    cursor-exempt arm must claim it immediately, matching the pinned re-pend
    exemption."""
    app = clean_jobs_app
    app.deps.settings.claim_cursor_reset_seconds = 3600.0
    queue = "retarget_cursor_q"
    actor = "retarget_cursor_actor"
    await _ensure_actor(app, actor, queue=queue)

    # The skewed producer row: a real UUIDv7 whose timestamp predates every
    # id this test mints afterwards, so the row's id lands below the queue's
    # cursor no matter which fresh rows are claimed first. Its placement
    # label sits off the target queue and its override still pins it to the
    # origin queue, so no round can claim it before the retarget.
    skewed = _skewed_args(
        actor, "origin_label_q", behind_seconds=60.0, queue_override="origin_pin_q"
    )
    await app.backend.enqueue(skewed)

    # Arm the target queue's live cursor above the skewed row's id: the
    # later-id producer claims ALONE (the skewed row is not on this queue
    # yet), parking the cursor at producer.id above skewed.id.
    producer = _args(actor, queue)
    assert skewed.id < producer.id
    await app.backend.enqueue(producer)
    worker = new_uuid()
    arming = await app.backend.dispatch_batch(worker, [queue], 10, _LEASE)
    assert [row.id for row in arming] == [producer.id], (
        "the arming round must claim the producer alone: a skewed claim here "
        "would mean the cursor was never armed above the skewed row's id"
    )

    # Retarget the pin onto the target queue: the row keeps its placement
    # label, so queue_override <> queue now holds - the exact cursor-exempt
    # override shape (an override equal to the label stays OUT of the arm).
    async with app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        await retarget_queue_overrides(
            conn,
            "origin_pin_q",
            to_queue=queue,
            schema=app.deps.settings.schema_name,
        )

    claimed = await app.backend.dispatch_batch(worker, [queue], 10, _LEASE)
    assert [row.id for row in claimed] == [skewed.id], (
        "the retargeted below-cursor row must claim through the exempt arm "
        f"immediately; got {[row.id for row in claimed]!r}"
    )


async def test_cursor_exempt_arm_binds_actor_and_override_in_the_dispatch_index(
    clean_jobs_app: JobsApp,
) -> None:
    """The cursor render's exempt union arm must be served by
    jobs_cursor_exempt_override_dispatch_idx with BOTH leading key columns
    (actor, queue_override) as Index Conds, never a heap-filtered walk of
    the below-cursor range."""
    import json

    app = clean_jobs_app
    schema = app.deps.settings.schema_name
    queue = "explain_exempt_q"
    actors = [f"explain_exempt_actor_{n}" for n in range(200)]

    async with app.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]
        # A realistic population: 200 actors x 10 pending override rows each
        # whose override retargets off the placement label (the exempt
        # shape), plus their actor_config rows, so the planner sees the
        # per-(actor, override) probes the index serves.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, max_concurrent, queue, metadata) '  # noqa: S608  # Why: schema is fixture-derived (validated at settings load); every value is $-bound.
            "SELECT a, NULL, $1, '{}'::jsonb FROM unnest($2::text[]) AS a "
            "ON CONFLICT (actor) DO NOTHING",
            queue,
            actors,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is fixture-derived (validated at settings load); every value is $-bound.
            "(id, actor, queue, queue_override, assignment_routed, payload, max_attempts, "
            "retry_kind, status, scheduled_at) "
            "SELECT uuidv7(), a, $2, $1, false, '{}'::jsonb, 3, 'transient', "
            f"'pending'::\"{schema}\".job_status, $3 "
            "FROM unnest($4::text[]) AS a CROSS JOIN generate_series(1, 10) AS g",
            queue,
            "origin_label_q",
            _PAST,
            actors,
        )
        # The cursor lands BETWEEN the two populations: minted after the
        # exempt rows and before the fresh backlog, exactly the live-cursor
        # state a running worker holds.
        cursor = uuid_utils.uuid7(  # noqa: TID251  # Why: the explicit-timestamp uuid7 form is what places the cursor between the two seeded populations; new_job_id() is the now-minting seam.
            nanoseconds=int(time.time() * 1e9)
        )
        # The fresh producer backlog the bounded arm serves: 100 rows per
        # actor above the cursor, the shape that makes a heap-filtering
        # walk of the below-cursor range cost real work and the exempt
        # index the cheap path.
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is fixture-derived (validated at settings load); every value is $-bound.
            "(id, actor, queue, queue_override, assignment_routed, payload, max_attempts, "
            "retry_kind, status, scheduled_at) "
            "SELECT uuidv7(), a, $1, NULL, false, '{}'::jsonb, 3, 'transient', "
            f"'pending'::\"{schema}\".job_status, $2 "
            "FROM unnest($3::text[]) AS a CROSS JOIN generate_series(1, 100) AS g",
            queue,
            _PAST,
            actors,
        )
        await conn.execute(f'ANALYZE "{schema}".jobs')
        raw = await conn.fetchval(
            "EXPLAIN (FORMAT JSON) " + DISPATCH_STRICT_FIFO_CURSOR_SQL.format(schema=schema),
            [queue],
            10,
            new_uuid(),
            _LEASE,
            2,
            cursor,
        )
    plan = json.loads(raw)[0]["Plan"] if isinstance(raw, str) else raw[0]["Plan"]

    exempt_nodes = [
        node
        for node in _walk_plan_nodes(plan)
        if node.get("Index Name") == "jobs_cursor_exempt_override_dispatch_idx"
    ]
    assert exempt_nodes, "the cursor render must probe the cursor-exempt index"
    for node in exempt_nodes:
        cond = str(node.get("Index Cond") or "")
        assert "actor" in cond and "queue_override" in cond, (
            f"both leading key columns must bind as Index Conds; got {cond!r}"
        )


def _walk_plan_nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = [node]
    for child in node.get("Plans") or []:
        out.extend(_walk_plan_nodes(child))
    return out
