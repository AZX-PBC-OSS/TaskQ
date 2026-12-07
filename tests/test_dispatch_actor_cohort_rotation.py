"""Real-Postgres pin: actors beyond a dispatch round's limit must not starve.

``top_ids`` cuts a round's admitted id set on ``ORDER BY pending_rank,
priority DESC, scheduled_at, id`` (``src/taskq/backend/_dispatch_sql.py``).
``pending_rank`` is ``ROW_NUMBER() over (PARTITION BY actor ORDER BY ...)``,
so every actor's oldest pending job carries ``pending_rank = 1`` regardless
of how many actors are competing. Once the fleet holds more actors with
pending work than the round's ``limit``, the tiebreak among all those
rank-1 rows falls through to ``priority DESC, scheduled_at, id`` -- a
stable total order that is identical every round, because each round's
winners immediately refill their own rank-1 slot from their own backlog.
The excluded actors' rank-1 rows never move up in that stable order, so
they never win a slot, on any later round, in strict-FIFO or round-robin
mode alike.

Mirrors the InMemoryBackend pin (``tests/test_dispatch_starvation.py::
test_every_actor_with_backlog_is_eventually_claimed``) against the real
dispatch CTE: multiple sequential rounds on one connection (deterministic,
no inter-dispatcher race), completing each round's claims so a starved
actor's absence can only be explained by selection, never by the fleet
falling behind.

For equal-priority actors, the rotation stamp that fixes it also bounds the
schedule: never-claimed actors sort ahead of claimed ones at every admission
cut, so sequential rounds admit disjoint cohorts and every actor is first
claimed within ceil(actor_count / limit) rounds -- pinned tight here for both
admission arms (the uncapped ``sliding_locked`` arm and the capped
``top_ids -> locked`` arm).
"""

# ruff: noqa: S608  # Why: schema is fixture-derived (module_pg_schema), not user input; values are $-bound.

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._dispatch_sql import DISPATCH_ROUND_ROBIN_SQL, DISPATCH_STRICT_FIFO_SQL
from taskq.backend._dispatch_sql import dispatch_batch as dispatch_batch_sql
from taskq.backend._protocol import EnqueueArgs
from taskq.backend.postgres import PostgresBackend
from taskq.testing.fixtures import ModulePgSchema

from .test_rt_cron_harness import cron_settings, make_backend, seed_actor_config

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=30)
_QUEUE = "rotation_q"
_LIMIT = 5
_ACTOR_COUNT = 20
_DEPTH_PER_ACTOR = 30
_ROUNDS = 20
# Tight-bound scenarios: many actors so several disjoint cohorts are needed;
# shallow depth keeps seeding cheap (only the actor count and the round
# limit shape the bound, not the backlog depth).
_COHORT_ACTOR_COUNT = 60
_CAPPED_ACTOR_COUNT = 30
_COHORT_DEPTH = 10


async def _dispatch(
    conn: asyncpg.Connection,
    schema: str,
    sql_template: str,
    queues: list[str],
    limit_n: int,
) -> list[asyncpg.Record]:
    return await dispatch_batch_sql(
        conn,
        sql=sql_template.format(schema=schema),
        queues=queues,
        limit_n=limit_n,
        worker_id=new_uuid(),
        lock_lease=_LEASE,
    )


async def _seed_uncapped_backlog(
    backend: PostgresBackend,
    conn: asyncpg.Connection,
    schema: str,
    actors: list[str],
    queue: str,
    depth: int,
    due: datetime,
) -> None:
    """Register each actor uncapped with *depth* due, equal-priority jobs.

    No actor's own configuration bounds what it may run, so any actor a
    round leaves out was excluded by selection, not by a capacity rule.
    """
    for name in actors:
        await seed_actor_config(conn, schema, name, queue=queue)
    args_list = [
        EnqueueArgs(
            id=new_job_id(),
            actor=name,
            queue=queue,
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=due,
        )
        for name in actors
        for _ in range(depth)
    ]
    await backend.enqueue_batch(args_list, connection=conn)


async def _claim_rounds(
    conn: asyncpg.Connection,
    schema: str,
    sql_template: str,
    queues: list[str],
    limit_n: int,
    rounds: int,
) -> list[list[asyncpg.Record]]:
    """Run up to *rounds* sequential dispatch rounds on one connection,
    completing every claim so a fleet that keeps up never masks a selection
    failure as a backpressure one.

    Completion is a direct terminal UPDATE on the same connection (not the
    pooled ``mark_succeeded`` helper) -- the harness's stub backend deps
    carry no pool, and a plain status flip is all a round needs to free the
    row for the next round's selection; the dispatch CTE itself is exercised
    unmodified through the real SQL helper. Returns each round's claimed
    rows in order, so callers can derive per-actor claim counts or
    first-served rounds off the same rounds.
    """
    claimed: list[list[asyncpg.Record]] = []
    for _ in range(rounds):
        rows = await _dispatch(conn, schema, sql_template, queues, limit_n)
        if not rows:
            break
        claimed.append(rows)
        ids = [row["id"] for row in rows]
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'succeeded', finished_at = clock_timestamp() "
            "WHERE id = ANY($1::uuid[])",
            ids,
        )
    return claimed


async def _drain_tally(
    conn: asyncpg.Connection,
    schema: str,
    sql_template: str,
    queues: list[str],
    limit_n: int,
    rounds: int,
) -> dict[str, int]:
    """Claims per actor across *rounds* rounds (the eventual-claim tally)."""
    tally: dict[str, int] = {}
    for rows in await _claim_rounds(conn, schema, sql_template, queues, limit_n, rounds):
        for row in rows:
            tally[row["actor"]] = tally.get(row["actor"], 0) + 1
    return tally


def _first_served_round_by_actor(claimed_rounds: list[list[asyncpg.Record]]) -> dict[str, int]:
    """Map actor -> the 1-indexed round it was first claimed in."""
    first: dict[str, int] = {}
    for round_no, rows in enumerate(claimed_rounds, start=1):
        for row in rows:
            first.setdefault(row["actor"], round_no)
    return first


class TestActorCohortRotation:
    """More uncapped actors hold pending work than a round's limit admits;
    every actor must eventually be claimed across enough rounds, in both
    dispatch modes."""

    async def test_strict_fifo_rotates_across_rounds(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        backend = make_backend(settings)
        actors = [f"rot_fifo_{i:02d}" for i in range(_ACTOR_COUNT)]
        due = datetime.now(UTC) - timedelta(seconds=60)
        await _seed_uncapped_backlog(
            backend, clean_pg_conn, schema, actors, _QUEUE, _DEPTH_PER_ACTOR, due
        )

        tally = await _drain_tally(
            clean_pg_conn,
            schema,
            DISPATCH_STRICT_FIFO_SQL,
            [_QUEUE],
            _LIMIT,
            _ROUNDS,
        )

        starved = sorted(name for name in actors if tally.get(name, 0) == 0)
        assert not starved, (
            f"{len(starved)} of {len(actors)} actors were never claimed across "
            f"{_ROUNDS} strict-FIFO rounds at limit {_LIMIT}, though every one held "
            f"pending jobs the whole time: {starved}. Claims went to "
            f"{sorted(k for k, v in tally.items() if v)}. A stable total order over "
            f"every actor's rank-1 job would produce exactly this: the same prefix of "
            f"{_LIMIT} actors wins every round, forever."
        )

    async def test_round_robin_rotates_across_rounds(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Round-robin mode is the sharpest instance: it is the mode chosen
        specifically to prevent this starvation, so it exhibiting the same
        defect confirms the stable cut sits upstream of ``fairness_rank``."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        backend = make_backend(settings)
        actors = [f"rot_rr_{i:02d}" for i in range(_ACTOR_COUNT)]
        due = datetime.now(UTC) - timedelta(seconds=60)
        await _seed_uncapped_backlog(
            backend, clean_pg_conn, schema, actors, _QUEUE, _DEPTH_PER_ACTOR, due
        )
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '
            "ON CONFLICT (name) DO UPDATE SET mode = EXCLUDED.mode",
            _QUEUE,
            "round_robin",
        )

        tally = await _drain_tally(
            clean_pg_conn,
            schema,
            DISPATCH_ROUND_ROBIN_SQL,
            [_QUEUE],
            _LIMIT,
            _ROUNDS,
        )

        starved = sorted(name for name in actors if tally.get(name, 0) == 0)
        assert not starved, (
            f"{len(starved)} of {len(actors)} actors were never claimed across "
            f"{_ROUNDS} round-robin rounds at limit {_LIMIT}, though every one held "
            f"pending jobs the whole time: {starved}. Claims went to "
            f"{sorted(k for k, v in tally.items() if v)}. Round-robin mode exists "
            f"specifically to prevent this; a defect upstream of fairness_rank "
            f"reproduces it here too."
        )


class TestRotationBoundTightness:
    """The rotation stamp admits disjoint least-recently-served cohorts.

    ``actor_claimed_at ASC NULLS FIRST`` sits in every ORDER BY that cuts a
    round's admitted set, and each round's winners are stamped together, so
    sequential rounds admit disjoint cohorts of at most ``limit`` actors:
    every equal-priority actor holding pending work is first claimed within
    ceil(actor_count / limit) rounds. That bound is structural, not merely
    eventual -- a stamp that reshuffled claimed actors without partitioning
    them could pass the no-starvation pin above while admitting overlapping
    cohorts every round.
    """

    @pytest.mark.parametrize(
        ("sql_template", "mode"),
        [
            (DISPATCH_STRICT_FIFO_SQL, "strict_fifo"),
            (DISPATCH_ROUND_ROBIN_SQL, "round_robin"),
        ],
        ids=["strict-fifo", "round-robin"],
    )
    async def test_every_actor_first_claimed_within_tight_round_bound(
        self,
        sql_template: str,
        mode: str,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        backend = make_backend(settings)
        actors = [f"tight_{mode}_{i:03d}" for i in range(_COHORT_ACTOR_COUNT)]
        due = datetime.now(UTC) - timedelta(seconds=60)
        await _seed_uncapped_backlog(
            backend, clean_pg_conn, schema, actors, _QUEUE, _COHORT_DEPTH, due
        )
        if mode == "round_robin":
            await clean_pg_conn.execute(
                f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '
                "ON CONFLICT (name) DO UPDATE SET mode = EXCLUDED.mode",
                _QUEUE,
                "round_robin",
            )

        tight_bound = math.ceil(_COHORT_ACTOR_COUNT / _LIMIT)
        claimed = await _claim_rounds(
            clean_pg_conn, schema, sql_template, [_QUEUE], _LIMIT, tight_bound * 2
        )
        first = _first_served_round_by_actor(claimed)

        never = sorted(a for a in actors if a not in first)
        assert not never, (
            f"{len(never)} of {len(actors)} actors were never claimed within "
            f"{tight_bound * 2} rounds (2x the tight bound {tight_bound}), though every "
            f"one held pending jobs the whole time: {never}"
        )
        max_round = max(first.values()) if first else None
        assert max_round is not None
        assert max_round <= tight_bound, (
            f"rotation bound is not tight: the last actor waited {max_round} rounds, "
            f"beyond the ceil(actor_count/limit)={tight_bound} a disjoint-cohort "
            f"rotation needs -- rounds are admitting overlapping cohorts instead of "
            f"partitioning the least-recently-served actors"
        )


class TestCappedActorRotation:
    """A ``max_concurrent`` cap moves an actor to a different admission arm.

    Capped actors are admitted through the ``top_ids -> locked`` arm, not
    the uncapped ``sliding_locked`` arm -- a genuinely different SQL shape
    that carries its own copy of the ``actor_claimed_at`` cut, so its
    rotation protection gets its own pin rather than parity assumed from
    the uncapped tests above. Capping every actor at ``max_concurrent = 1``
    makes the capped arm the only one exercised (a round admits at most one
    job per actor) while still admitting ``limit`` distinct actors a round.
    """

    async def test_capped_actors_first_claimed_within_tight_round_bound(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        backend = make_backend(settings)
        actors = [f"cap_rot_{i:03d}" for i in range(_CAPPED_ACTOR_COUNT)]
        due = datetime.now(UTC) - timedelta(seconds=60)
        await _seed_uncapped_backlog(
            backend, clean_pg_conn, schema, actors, _QUEUE, _COHORT_DEPTH, due
        )
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".actor_config SET max_concurrent = 1 WHERE actor = ANY($1::text[])',
            actors,
        )

        tight_bound = math.ceil(_CAPPED_ACTOR_COUNT / _LIMIT)
        claimed = await _claim_rounds(
            clean_pg_conn, schema, DISPATCH_STRICT_FIFO_SQL, [_QUEUE], _LIMIT, tight_bound * 2
        )
        first = _first_served_round_by_actor(claimed)

        never = sorted(a for a in actors if a not in first)
        assert not never, (
            f"{len(never)} of {len(actors)} capped actors were never claimed within "
            f"{tight_bound * 2} rounds (2x the tight bound {tight_bound}): {never}. "
            f"The capped admission arm (top_ids -> locked) would not share the "
            f"uncapped arm's rotation protection."
        )
        max_round = max(first.values()) if first else None
        assert max_round is not None
        assert max_round <= tight_bound, (
            f"capped-actor rotation bound is not tight: the last capped actor waited "
            f"{max_round} rounds, beyond the ceil(actor_count/limit)={tight_bound} "
            f"a disjoint-cohort rotation needs"
        )
