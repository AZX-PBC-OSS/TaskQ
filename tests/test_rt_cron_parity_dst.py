"""Adversarial review attacks on the singleton DST-``allof`` deferral claim (real PG).

The singleton parity change deliberately deviates from the client enqueue
path in one place: a cron fire whose ``dst_strategy='allof'`` slot falls
inside a DST overlap (a repeated local hour) enqueues only one job - the
second occurrence of the repeated hour is deferred, with the planning
code claiming the schedule's own ``next_fire_at`` machinery delivers it
later: "next_fire_at lands on the first occurrence, and the repeated hour
fires on its own later tick once the first goes terminal."

That claim is the attack surface.  ``compute_next_fire_after`` walks
NAIVE local time, and the second occurrence of a repeated hour is
naive-IDENTICAL to the first, so the next cron match after the first
occurrence is next YEAR - the deferral is honest only if the first
occurrence's own tick advances ``next_fire_at`` to the second
occurrence's instant, and nothing computes that instant.  Measured
(real croniter): from 2026-11-01T05:30Z (local 01:30 EDT) the yearly
``30 1 1 11 *`` computes ``[2027-11-01 01:30-04:00]`` - the 06:30Z
second occurrence is unreachable from any later seed.

The fall-back construction (America/New_York 2026-11-01, local 01:30 at
both 05:30Z and 06:30Z - the same construction the time-semantics file
uses for the non-singleton pin) is driven at real PG across the tick
sequence a real leader would run: the pre-overlap tick, then the first-
and second-occurrence ticks. Every clock the tick reads is INJECTED
(:class:`InjectedClockConn` pins the due bound, the planning clock and
the batched enqueue's status decision to one explicit instant) and the
seeds are fixed constants: the drives simulate the wall clock AT the
pinned instants instead of anchoring to the live one. The first version
of these scenarios seeded ``server_now() - 5min`` and ran the
pre-overlap tick on the live clock - correct only while the real clock
remained before the overlap, and armed the moment it crossed
2026-11-01 05:30Z (the fold-0 occurrence itself): the walk from a
post-fold seed answers 06:30Z fold-1 (or next year past the whole
overlap), the pre-overlap shape became unreachable, and the family went
red on the wall calendar alone. The engine's answers at every one of
those instants are CORRECT (the fold-0 occurrence is genuinely spent
once now is past it) - the defect was the test's own clock anchoring,
which is what the injection removes.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq.backend._protocol import ScheduleUpdateArgs
from taskq.constants import CANCEL_ORIGIN_PENDING
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.cron_loop import ActorFirePolicy, tick_cron

from .test_rt_cron_harness import (
    FallbackTransition,
    InjectedClockConn,
    count_jobs,
    cron_settings,
    fallback_transitions,
    make_backend,
    pool_backend,
    schedule_row,
    seed_actor_config,
    seed_cron_job,
    seed_schedule,
)

pytestmark = pytest.mark.integration

_SINGLETON_ACTOR = "rt_parity_dst_singleton"
_OPEN_ACTOR = "rt_parity_dst_open"
_CAPPED_ACTOR = "rt_parity_dst_capped"

# America/New_York falls back on 2026-11-01 (02:00 edt → 01:00 est), so the
# local 01:30 of the yearly expression below occurs at both 05:30Z (fold 0)
# and 06:30Z (fold 1).  2027-11-01 is not an overlap date (fall-back 2027 is
# Nov 7), so the next yearly match after the overlap is 2027-11-01 05:30Z.
_OVERLAP_YEARLY = "30 1 1 11 *"
_OVERLAP_TZ = "America/New_York"
_OVERLAP_FIRST_UTC = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
_OVERLAP_SECOND_UTC = datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
_NEXT_YEAR_UTC = datetime(2027, 11, 1, 5, 30, tzinfo=UTC)
_MULTI_FIRST_UTC = datetime(2026, 11, 1, 5, 0, tzinfo=UTC)
_MULTI_FIRST_NEXT_UTC = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
_MULTI_FOLD_ONE_FIRST_UTC = datetime(2026, 11, 1, 6, 0, tzinfo=UTC)
_MULTI_FOLD_ONE_SECOND_UTC = datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
_MULTI_NEXT_DAY_UTC = datetime(2026, 11, 2, 6, 0, tzinfo=UTC)

# The minutely fold-traversal drive below uses the same 2026-11-01 fall-back
# but every minute: fold-0 runs 05:00-05:59 UTC, fold-1 06:00-06:59 UTC, and
# the first slot past the repeated range (02:00 local) is 07:00 UTC.
_MINUTELY = "* * * * *"
_FOLD0_SEED_UTC = datetime(2026, 11, 1, 4, 58, tzinfo=UTC)  # 00:58 fold-0
_LAST_FOLD0_TICK_UTC = datetime(2026, 11, 1, 5, 59, tzinfo=UTC)  # fires 01:59 fold-0
_AFTER_RANGE_UTC = datetime(2026, 11, 1, 7, 0, tzinfo=UTC)  # 02:00 local
_FOLD1_TICKS_UTC = [
    datetime(2026, 11, 1, 6, 0, tzinfo=UTC),
    datetime(2026, 11, 1, 6, 1, tzinfo=UTC),
    datetime(2026, 11, 1, 6, 2, tzinfo=UTC),
]

# The scenario's injected "now": every seed and every tick clock in the
# pre-overlap scenarios below reads this explicit instant. It is a control
# point far from any dst transition (Saturday mid-afternoon UTC, the day
# before the 2026 fall-back) and 9.5 hours before the fold-0 occurrence, so
# a slot seeded 5 minutes "overdue" against it is a within-window catch-up
# whose walk answers the overlap pair - the pre-overlap shape the
# assertions encode. The first version of these scenarios read this instant
# from the live server clock (``server_now() - 5min``) and ran the
# pre-overlap tick on the live clock: correct only while the wall clock
# remained before the overlap, armed when it crossed 2026-11-01 05:30Z.
_SCENARIO_NOW_UTC = datetime(2026, 10, 31, 20, 0, tzinfo=UTC)

_SINGLETON_POLICIES = {_SINGLETON_ACTOR: ActorFirePolicy(singleton=True)}


async def _tick(
    conn: asyncpg.Connection,
    settings: WorkerSettings,
    schema: str,
    policies: Mapping[str, ActorFirePolicy],
    *,
    due_as_of: datetime,
) -> int:
    """One tick in its own transaction; *due_as_of* is the tick's injected clock.

    Every clock read inside the tick - the due bound, the planning clock
    (``server_now``, the catch-up cutoff's anchor and every walk seed) and
    the batched enqueue's status decision - sees *due_as_of* via
    :class:`InjectedClockConn`: the drives below simulate the wall clock AT
    ``due_as_of`` rather than anchoring any part of the scenario to the
    live one.  Every call site passes it; a tick whose clock is not
    injected is the wall-calendar bomb this file went red with on
    2026-11-01.
    """
    async with conn.transaction():
        return await tick_cron(
            InjectedClockConn(conn, due_as_of),  # type: ignore[arg-type]  # Why: the wrapper implements the connection's awaited protocol surface the tick uses (the rest delegates through __getattr__); pyright cannot see through the delegation.
            settings,
            make_backend(settings),
            schema,
            new_uuid(),
            actor_policies=policies,
        )


async def _settle_active_jobs(conn: asyncpg.Connection, schema: str, actor: str) -> None:
    """Take every active job for *actor* terminal - the real lifecycle event
    (a finished run) that frees a singleton actor between ticks."""
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = \'succeeded\'::"{schema}".job_status '  # noqa: S608  # Why: schema is a test-fixture identifier; the actor is $-bound.
        "WHERE actor = $1 AND status IN ('pending', 'scheduled', 'running')",
        actor,
    )


async def _seed_overlap_schedule(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    name: str,
    next_fire_at: datetime,
    identity_key: str,
    overlap_policy: str = "allow",
) -> UUID:
    return await seed_schedule(
        conn,
        schema,
        actor=actor,
        name=name,
        cron_expr=_OVERLAP_YEARLY,
        timezone=_OVERLAP_TZ,
        dst_strategy="allof",
        next_fire_at=next_fire_at,
        identity_key=identity_key,
        overlap_policy=overlap_policy,
    )


async def _seed_active_singleton_job(conn: asyncpg.Connection, schema: str) -> UUID:
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
        "(id, actor, queue, payload, max_attempts, retry_kind, status, metadata) "
        f"VALUES ($1, $2, 'rt_queue', '{{}}'::jsonb, 5, 'transient', "
        f"'running'::\"{schema}\".job_status, '{{\"singleton\": true}}'::jsonb)",
        job_id,
        _SINGLETON_ACTOR,
    )
    return job_id


async def _count_schedule_jobs(
    conn: asyncpg.Connection,
    schema: str,
    actor: str,
    schedule_id: UUID,
) -> int:
    """How many jobs the cron loop has enqueued FOR *schedule_id* - scoped
    by the ``cron_schedule_id`` provenance stamp, the same scope the
    coverage walk uses."""
    return await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the only interpolation is the fixture identifier.
        "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2",
        actor,
        str(schedule_id),
    )


async def _seed_scheduled_twin(
    conn: asyncpg.Connection,
    schema: str,
    actor: str,
    scheduled_at: datetime,
    schedule_id: UUID,
) -> None:
    """A pre-queued fold-1 twin job at *scheduled_at* - the delivery a
    fold-0-pass tick leaves behind for the next slot's later occurrence.
    Stamped with the schedule's provenance exactly the way ``_plan_fire``
    stamps the twins it enqueues, so the coverage walk recognises them as
    the schedule's own."""
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
        "(id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at, metadata) "
        f"VALUES ($1, $2, 'rt_queue', '{{}}'::jsonb, 5, 'transient', "
        f"'scheduled'::\"{schema}\".job_status, $3, "
        "jsonb_build_object('cron_schedule_id', $4::text))",
        new_uuid(),
        actor,
        scheduled_at,
        str(schedule_id),
    )


async def _seed_capped_actor(
    conn: asyncpg.Connection, schema: str, actor: str, cap_source: str
) -> Mapping[str, ActorFirePolicy]:
    if cap_source == "literal":
        await seed_actor_config(conn, schema, actor)
        return {actor: ActorFirePolicy(max_pending=1)}
    assert cap_source == "stored"
    await seed_actor_config(conn, schema, actor, max_pending=1)
    return {actor: ActorFirePolicy()}


class TestSingletonDstOverlap:
    """The deferral claim, end to end: both occurrences of the repeated hour
    must reach the queue for a singleton actor - sequentially, not
    concurrently (the deviation's own terms)."""

    async def test_pre_overlap_tick_fires_catchup_only_and_defers_second(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The tick before the overlap (the deviation's stated shape): one
        catch-up fire, no second-occurrence enqueue, ``next_fire_at`` on the
        first occurrence, and the deferral logged naming the deferred
        instant."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _SINGLETON_ACTOR)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=_SINGLETON_ACTOR,
            name="dst-pre-overlap",
            next_fire_at=due_slot,
            identity_key="dst-pre-overlap",
        )

        with structlog.testing.capture_logs() as captured:
            fired = await _tick(
                clean_pg_conn,
                settings,
                schema,
                _SINGLETON_POLICIES,
                due_as_of=_SCENARIO_NOW_UTC,
            )

        assert fired == 1, "the catch-up slot fires; only the second occurrence is deferred"
        assert await count_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR) == 1, (
            "a singleton pre-overlap fire must enqueue exactly one job - the deferred "
            "second occurrence may not sit active next to it"
        )
        has_flag: bool = await clean_pg_conn.fetchval(
            f"SELECT metadata @> '{{\"singleton\": true}}'::jsonb "  # noqa: S608  # Why: schema is a test-fixture identifier; the only interpolation is the escaped jsonb literal.
            f'FROM "{schema}".jobs WHERE actor = $1',
            _SINGLETON_ACTOR,
        )
        assert has_flag is True, "the catch-up fire carries the singleton stamp"
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_FIRST_UTC, (
            "the deferred schedule advances to the FIRST occurrence - the instant its "
            "own later tick must fire"
        )
        assert row["last_fired_at"] is not None

        deferred = [e for e in captured if e["event"] == "singleton-dst-overlap-second-deferred"]
        assert len(deferred) == 1
        deferred_at = datetime.fromisoformat(deferred[0]["deferred_at"])
        assert deferred_at == _OVERLAP_SECOND_UTC, (
            "the deferral log must name the second occurrence's own instant - the "
            "promise the later ticks have to keep"
        )

    async def test_second_occurrence_fires_on_its_own_later_tick(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The attack. Across the full tick sequence - pre-overlap catch-up,
        the first occurrence's tick (unblocked), the second occurrence's
        tick (unblocked) - a singleton actor must end up with a job for both
        occurrences of the repeated hour. Today the first occurrence's tick
        advances ``next_fire_at`` straight to next year, so the second
        occurrence never fires: the deferral promise is broken and the
        singleton actor silently loses a fire the ``allof`` strategy owes it
        (a behavior change against the non-singleton path, which pre-schedules
        the second occurrence in the same position)."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _SINGLETON_ACTOR)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=_SINGLETON_ACTOR,
            name="dst-chain",
            next_fire_at=due_slot,
            identity_key="dst-chain",
        )

        # Tick 1 - pre-overlap, injected clock (the scenario's control
        # instant): the catch-up fire, deferral.
        fired = await _tick(
            clean_pg_conn,
            settings,
            schema,
            _SINGLETON_POLICIES,
            due_as_of=_SCENARIO_NOW_UTC,
        )
        assert fired == 1
        assert await count_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR) == 1
        await _settle_active_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR)

        # Tick 2 - the injected clock reaches the first occurrence (05:30Z); the
        # catch-up job is terminal, so the actor is free to fire it.
        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            _SINGLETON_POLICIES,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert second == 1, "the first occurrence's own tick must fire it"
        assert await count_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR) == 2
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_SECOND_UTC, (
            f"the first occurrence's tick advanced next_fire_at to {row['next_fire_at']} "
            "(next year) - the second occurrence of the repeated hour is unreachable "
            "from there, so the deferral promise is broken and that occurrence is "
            "silently lost for singleton actors"
        )
        await _settle_active_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR)

        # Tick 3 - the injected clock reaches the second occurrence (06:30Z); the
        # first occurrence's job is terminal, so the actor is free to fire it.
        third = await _tick(
            clean_pg_conn,
            settings,
            schema,
            _SINGLETON_POLICIES,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert third == 1, (
            "the second occurrence never fired - a singleton actor on an 'allof' "
            "schedule loses the repeated hour's second occurrence entirely"
        )
        assert await count_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR) == 3, (
            "catch-up fire + first occurrence + second occurrence: three jobs across "
            "the sequence, none concurrent"
        )
        final = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert final["next_fire_at"] == _NEXT_YEAR_UTC, (
            "after the second occurrence the schedule resumes its normal yearly cadence"
        )
        assert final["consecutive_failures"] == 0
        assert final["enabled"] is True

    async def test_suppressed_first_occurrence_tick_defers_to_second_occurrence(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The suppressed variant of the same claim: with the singleton
        blocker ACTIVE across the whole overlap, every tick suppresses (no
        strike, no stamp), and the suppressed first-occurrence tick advances
        to the second occurrence's instant - so the second-occurrence slot is
        skipped by SUPPRESSION (an honest, observable skip) rather than
        silently bypassed by a year-jumping advance."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _SINGLETON_ACTOR)
        await _seed_active_singleton_job(clean_pg_conn, schema)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=_SINGLETON_ACTOR,
            name="dst-suppressed",
            next_fire_at=due_slot,
            identity_key="dst-suppressed",
        )

        # Tick 1 - pre-overlap, injected clock (the scenario's control
        # instant), blocked: suppressed, advanced to the first
        # occurrence (sequential catch-up without firing).
        first = await _tick(
            clean_pg_conn,
            settings,
            schema,
            _SINGLETON_POLICIES,
            due_as_of=_SCENARIO_NOW_UTC,
        )
        assert first == 0
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_FIRST_UTC
        assert row["consecutive_failures"] == 0

        # Tick 2 - the first occurrence's tick, still blocked.
        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            _SINGLETON_POLICIES,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert second == 0
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_SECOND_UTC, (
            f"a suppressed first-occurrence tick advanced next_fire_at to "
            f"{row['next_fire_at']} (next year) - the second-occurrence slot is never "
            "processed, so its skip is invisible instead of an honest suppression"
        )
        assert row["consecutive_failures"] == 0, "suppression is not a strike"
        assert row["last_fired_at"] is None

        # Tick 3 - the second occurrence's tick, still blocked: suppressed,
        # advances past the overlap, still no strike.
        third = await _tick(
            clean_pg_conn,
            settings,
            schema,
            _SINGLETON_POLICIES,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert third == 0
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _NEXT_YEAR_UTC, (
            "the second-occurrence slot was never processed - with the correct "
            "deferral it is due here, suppresses against the still-active blocker, "
            "and advances past the overlap"
        )
        assert row["consecutive_failures"] == 0
        assert row["enabled"] is True
        assert await count_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR) == 1, (
            "the blocker is the only job - no occurrence fired while it was active"
        )


class TestOverlapSkipDstOverlap:
    """DST allof under overlap='skip' delivers sequentially: no pre-scheduled
    twin, each occurrence evaluated on its own due tick."""

    async def test_pre_overlap_fires_first_and_defers_second_without_twin(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "rt_parity_dst_overlap_skip"
        await seed_actor_config(clean_pg_conn, schema, actor)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="overlap-skip-dst",
            next_fire_at=due_slot,
            identity_key="overlap-skip-dst",
            overlap_policy="skip",
        )
        policies = {actor: ActorFirePolicy()}

        with structlog.testing.capture_logs() as captured:
            first = await _tick(
                clean_pg_conn, settings, schema, policies, due_as_of=_SCENARIO_NOW_UTC
            )
        assert first == 1
        assert await count_jobs(clean_pg_conn, schema, actor) == 1, (
            "overlap='skip' must not pre-schedule the repeated-hour twin"
        )
        scheduled_jobs = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            "WHERE actor = $1 AND status = 'scheduled'",
            actor,
        )
        assert int(scheduled_jobs) == 0
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_FIRST_UTC, (
            "the next fire is the first occurrence, not its pre-scheduled twin"
        )
        deferred = [e for e in captured if e["event"] == "cron-dst-overlap-second-deferred"]
        assert len(deferred) == 1 and deferred[0]["reason"] == "overlap_skip"
        assert datetime.fromisoformat(str(deferred[0]["deferred_at"])) == _OVERLAP_SECOND_UTC

        await _settle_active_jobs(clean_pg_conn, schema, actor)
        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert second == 1
        assert await count_jobs(clean_pg_conn, schema, actor) == 2
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_SECOND_UTC

        await _settle_active_jobs(clean_pg_conn, schema, actor)
        third = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert third == 1, "the second occurrence fires on its own tick once the first is terminal"
        assert await count_jobs(clean_pg_conn, schema, actor) == 3
        final = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert final["next_fire_at"] == _NEXT_YEAR_UTC
        assert final["consecutive_failures"] == 0
        assert final["enabled"] is True

    async def test_terminal_legacy_twin_is_not_delivered_again_after_policy_flip(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A twin queued under ``allow`` and completed before the policy
        flips to ``skip`` still covers its occurrence: the first occurrence
        fires once, the completed twin is not enqueued a second time, and the
        schedule advances beyond the repeated range."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "rt_parity_dst_overlap_legacy_twin"
        await seed_actor_config(clean_pg_conn, schema, actor)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="overlap-skip-legacy-twin",
            next_fire_at=_OVERLAP_FIRST_UTC,
            identity_key="overlap-skip-legacy-twin",
        )
        await _seed_scheduled_twin(clean_pg_conn, schema, actor, _OVERLAP_SECOND_UTC, schedule_id)
        await _settle_active_jobs(clean_pg_conn, schema, actor)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".cron_schedules SET overlap_policy = $1 WHERE id = $2',  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
            "skip",
            schedule_id,
        )
        policies = {actor: ActorFirePolicy()}

        first = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )

        assert first == 1
        assert await _count_schedule_jobs(clean_pg_conn, schema, actor, schedule_id) == 2
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _NEXT_YEAR_UTC

        await _settle_active_jobs(clean_pg_conn, schema, actor)
        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert second == 0, "the completed legacy twin already owns the second occurrence"
        assert await _count_schedule_jobs(clean_pg_conn, schema, actor, schedule_id) == 2

    @pytest.mark.parametrize(
        "owed",
        [
            datetime(2026, 11, 1, 5, 4, tzinfo=UTC),
            datetime(2026, 11, 1, 6, 4, tzinfo=UTC),
        ],
        ids=["earlier-pass", "later-pass"],
    )
    async def test_immediate_catch_up_job_does_not_cover_a_later_occurrence(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        owed: datetime,
    ) -> None:
        """An immediate catch-up job is stamped with its actual enqueue instant,
        not the owed cron instant. That timestamp must not masquerade as a
        pre-scheduled twin and advance the schedule past a different occurrence."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "rt_parity_dst_overlap_catch_up"
        await seed_actor_config(clean_pg_conn, schema, actor)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="overlap-skip-catch-up-coverage",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=owed,
            identity_key="overlap-skip-catch-up-coverage",
            overlap_policy="skip",
        )
        previous_job = await seed_cron_job(
            clean_pg_conn,
            schema,
            actor,
            schedule_id=schedule_id,
            status="succeeded",
        )
        previous_enqueue = owed + timedelta(minutes=1)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET scheduled_at = $1, created_at = $2, '  # noqa: S608  # Why: schema is a fixture identifier; values are $-bound.
            "metadata = metadata || jsonb_build_object('cron_occurrence_at', $3::text) "
            "WHERE id = $4",
            previous_enqueue,
            previous_enqueue - timedelta(microseconds=1),
            (owed - timedelta(minutes=1)).isoformat(),
            previous_job,
        )

        fired = await _tick(
            clean_pg_conn,
            settings,
            schema,
            {actor: ActorFirePolicy()},
            due_as_of=owed + timedelta(minutes=2),
        )

        assert fired == 1
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == previous_enqueue, (
            "the previous immediate job belonged to an earlier owed slot; its "
            "enqueue timestamp does not deliver the next cron occurrence"
        )
        occurrence = await clean_pg_conn.fetchval(
            f"SELECT metadata->>'cron_occurrence_at' FROM \"{schema}\".jobs "  # noqa: S608  # Why: schema is a fixture identifier; values are $-bound.
            "WHERE metadata->>'cron_schedule_id' = $1 AND id != $2",
            str(schedule_id),
            previous_job,
        )
        assert occurrence == owed.isoformat()

    async def test_active_blocker_suppresses_both_occurrences_without_twin(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        actor = "rt_parity_dst_overlap_blocked"
        await seed_actor_config(clean_pg_conn, schema, actor)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=actor,
            name="overlap-skip-dst-blocked",
            next_fire_at=due_slot,
            identity_key="overlap-skip-dst-blocked",
            overlap_policy="skip",
        )
        await seed_cron_job(clean_pg_conn, schema, actor, schedule_id=schedule_id, status="running")
        policies = {actor: ActorFirePolicy()}

        with structlog.testing.capture_logs() as captured:
            first = await _tick(
                clean_pg_conn, settings, schema, policies, due_as_of=_SCENARIO_NOW_UTC
            )
        assert first == 0
        assert await count_jobs(clean_pg_conn, schema, actor) == 1, (
            "the blocker is the only job - no twin was pre-scheduled"
        )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_FIRST_UTC
        assert row["consecutive_failures"] == 0
        assert row["last_fired_at"] is None

        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert second == 0
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_SECOND_UTC
        assert row["consecutive_failures"] == 0

        third = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert third == 0
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _NEXT_YEAR_UTC
        assert row["consecutive_failures"] == 0
        assert row["enabled"] is True
        assert await count_jobs(clean_pg_conn, schema, actor) == 1, (
            "no occurrence fired while the blocker stayed active"
        )
        assert len([e for e in captured if e["event"] == "cron-overlap-suppressed"]) == 1


class TestCappedDstOverlap:
    """The ``max_pending`` cap meets the DST ``allof`` pair: one plan can
    carry TWO enqueue args (the occurrence firing now plus the second
    occurrence of the repeated hour, future-scheduled) - a shape the client
    path can never produce, since a second sequential enqueue at the cap
    raises ``MaxPendingExceededError`` instead of landing both."""

    @pytest.mark.parametrize("cap_source", ["literal", "stored"])
    async def test_overlap_pair_beyond_capacity_is_trimmed_and_deferred(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        cap_source: str,
    ) -> None:
        """A ``max_pending=1`` actor on the single-match overlap
        schedule: the pre-overlap plan's pair (catch-up occurrence plus the
        06:30Z twin) exceeds the cap by itself. The tick enqueues only what
        fits, keeps 05:30Z next, and the next two ticks deliver 05:30Z then
        06:30Z once capacity frees, never past the cap and never losing an
        occurrence."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        policies = await _seed_capped_actor(clean_pg_conn, schema, _CAPPED_ACTOR, cap_source)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=_CAPPED_ACTOR,
            name="dst-capped",
            next_fire_at=due_slot,
            identity_key="dst-capped",
        )

        with structlog.testing.capture_logs() as captured:
            first = await _tick(
                clean_pg_conn,
                settings,
                schema,
                policies,
                due_as_of=_SCENARIO_NOW_UTC,
            )

        assert first == 1
        assert await count_jobs(clean_pg_conn, schema, _CAPPED_ACTOR) == 1, (
            "the overlap pair alone exceeds max_pending=1 - enqueueing both puts two "
            "not-yet-running jobs past the cap the client path enforces"
        )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_FIRST_UTC, (
            f"the trimmed twin must not overwrite the earlier fold-zero next fire; got "
            f"{row['next_fire_at']} - skipping 05:30Z loses both 05:30Z and 06:30Z delivery"
        )
        deferred = [e for e in captured if e["event"] == "max-pending-dst-overlap-deferred"]
        assert len(deferred) == 1
        assert datetime.fromisoformat(deferred[0]["deferred_at"]) == _OVERLAP_SECOND_UTC

        await _settle_active_jobs(clean_pg_conn, schema, _CAPPED_ACTOR)
        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert second == 1, "the fold-zero occurrence must fire once capacity frees"
        assert await count_jobs(clean_pg_conn, schema, _CAPPED_ACTOR) == 2
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_SECOND_UTC

        await _settle_active_jobs(clean_pg_conn, schema, _CAPPED_ACTOR)
        third = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert third == 1, "the fold-one occurrence must fire on its own later tick"
        assert await count_jobs(clean_pg_conn, schema, _CAPPED_ACTOR) == 3
        final = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert final["next_fire_at"] == _NEXT_YEAR_UTC

    @pytest.mark.parametrize("cap_source", ["literal", "stored"])
    async def test_multi_match_overlap_pair_keeps_fold_zero_next_and_delivers_all_folds(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        cap_source: str,
    ) -> None:
        """Firing 05:00Z of ``*/30 1 * * *`` under max_pending=1 trims the
        06:30Z twin while keeping 05:30Z next; the following ticks deliver
        05:30Z, 06:00Z fold-1 and 06:30Z fold-1, one job per tick."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        policies = await _seed_capped_actor(clean_pg_conn, schema, _CAPPED_ACTOR, cap_source)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_CAPPED_ACTOR,
            name="dst-capped-multi",
            cron_expr="*/30 1 * * *",
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_MULTI_FIRST_UTC,
            identity_key="dst-capped-multi",
        )

        with structlog.testing.capture_logs() as captured:
            first = await _tick(
                clean_pg_conn,
                settings,
                schema,
                policies,
                due_as_of=_MULTI_FIRST_UTC,
            )

        assert first == 1
        assert await count_jobs(clean_pg_conn, schema, _CAPPED_ACTOR) == 1, (
            "the pair exceeds max_pending=1 - only the immediate 05:00Z occurrence lands"
        )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _MULTI_FIRST_NEXT_UTC, (
            f"the 06:30Z twin must not overwrite the 05:30Z fold-zero next fire; got "
            f"{row['next_fire_at']}"
        )
        deferred = [e for e in captured if e["event"] == "max-pending-dst-overlap-deferred"]
        assert len(deferred) == 1
        assert datetime.fromisoformat(deferred[0]["deferred_at"]) == _MULTI_FOLD_ONE_SECOND_UTC

        expected = [
            (_MULTI_FIRST_NEXT_UTC, _MULTI_FOLD_ONE_FIRST_UTC),
            (_MULTI_FOLD_ONE_FIRST_UTC, _MULTI_FOLD_ONE_SECOND_UTC),
            (_MULTI_FOLD_ONE_SECOND_UTC, _MULTI_NEXT_DAY_UTC),
        ]
        expected_jobs = 1
        for tick_at, expected_next in expected:
            await _settle_active_jobs(clean_pg_conn, schema, _CAPPED_ACTOR)
            fired = await _tick(
                clean_pg_conn,
                settings,
                schema,
                policies,
                due_as_of=tick_at + timedelta(minutes=1),
            )
            assert fired == 1
            expected_jobs += 1
            assert await count_jobs(clean_pg_conn, schema, _CAPPED_ACTOR) == expected_jobs
            row = await schedule_row(clean_pg_conn, schema, schedule_id)
            assert row["next_fire_at"] == expected_next

    async def test_capped_trim_never_rewinds_past_delivered_fold_instants(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """After real fold deliveries and an explicit re-phase, trimming a
        twin must not rewind next_fire_at onto its delivered instant."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema, TASKQ_CRON_CATCH_UP_WINDOW=str(4 * 3600))
        policies = await _seed_capped_actor(clean_pg_conn, schema, _CAPPED_ACTOR, "literal")
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_CAPPED_ACTOR,
            name="dst-capped-walked",
            cron_expr="*/30 1 * * *",
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_MULTI_FIRST_UTC,
            identity_key="dst-capped-walked",
            overlap_policy="skip",
        )
        occurrences = (
            _MULTI_FIRST_UTC,
            _MULTI_FIRST_NEXT_UTC,
            _MULTI_FOLD_ONE_FIRST_UTC,
            _MULTI_FOLD_ONE_SECOND_UTC,
        )
        for occurrence in occurrences:
            await _settle_active_jobs(clean_pg_conn, schema, _CAPPED_ACTOR)
            assert await _tick(clean_pg_conn, settings, schema, policies, due_as_of=occurrence) == 1

        await _settle_active_jobs(clean_pg_conn, schema, _CAPPED_ACTOR)

        # Immediate jobs normally receive the database clock at their due
        # instant. Align that clock with the injected historical ticks so the
        # coverage query sees the deliveries it would see in production.
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
            "SET scheduled_at = (metadata->>'cron_occurrence_at')::timestamptz "
            "WHERE metadata->>'cron_schedule_id' = $1",
            str(schedule_id),
        )
        updater = pool_backend(settings, module_pg_pool)
        updated = await updater.update_schedule(
            schedule_id,
            ScheduleUpdateArgs(next_fire_at=_MULTI_FIRST_UTC, overlap="allow"),
        )
        assert updated.next_fire_at == _MULTI_FIRST_UTC
        assert updated.overlap == "allow"
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _MULTI_FIRST_UTC
        assert row["overlap_policy"] == "allow"

        with structlog.testing.capture_logs() as captured:
            fired = await _tick(
                clean_pg_conn,
                settings,
                schema,
                policies,
                due_as_of=_MULTI_FOLD_ONE_SECOND_UTC + timedelta(minutes=1),
            )

        assert fired == 1, captured
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _MULTI_NEXT_DAY_UTC, (
            f"the trimmed twin must not rewind next_fire_at onto the already-delivered "
            f"06:30Z instant; got {row['next_fire_at']}"
        )
        deferred = [e for e in captured if e["event"] == "max-pending-dst-overlap-deferred"]
        assert len(deferred) == 1
        assert datetime.fromisoformat(deferred[0]["deferred_at"]) == _MULTI_FOLD_ONE_SECOND_UTC

    async def test_overlap_pair_within_capacity_lands_intact(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The capacity boundary: a ``max_pending=2`` actor's pair fits, so
        nothing is trimmed - both occurrences land (one pending, one
        scheduled at 06:30Z) and the schedule advances to the first
        occurrence, whose own tick then suppresses at the now-full cap
        instead of firing a third pending job."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _CAPPED_ACTOR)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=_CAPPED_ACTOR,
            name="dst-capped-two",
            next_fire_at=due_slot,
            identity_key="dst-capped-two",
        )
        policies = {_CAPPED_ACTOR: ActorFirePolicy(max_pending=2)}

        first = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_SCENARIO_NOW_UTC,
        )
        assert first == 1
        assert await count_jobs(clean_pg_conn, schema, _CAPPED_ACTOR) == 2, (
            "capacity 2 admits the whole pair - no trim may drop an occurrence that fits"
        )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_FIRST_UTC
        scheduled_at: datetime | None = await clean_pg_conn.fetchval(
            f'SELECT scheduled_at FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the actor is $-bound.
            "WHERE actor = $1 AND status = 'scheduled'::\"{}\".job_status".format(schema),
            _CAPPED_ACTOR,
        )
        assert scheduled_at == _OVERLAP_SECOND_UTC

        # The first occurrence's own tick: the pair occupies the full cap,
        # so the slot suppresses (an honest, observable skip).
        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert second == 0, "the pair occupies the cap - the first occurrence's slot suppresses"
        assert await count_jobs(clean_pg_conn, schema, _CAPPED_ACTOR) == 2
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["consecutive_failures"] == 0, "capacity backpressure is not a strike"
        assert row["next_fire_at"] == _NEXT_YEAR_UTC


class TestOpenActorDstControl:
    """The non-singleton control for the same tick sequence: both occurrences
    via the pre-scheduled enqueue (the path the singleton deviation deferred),
    so the parity bar is explicit - same fires delivered, different
    mechanism."""

    async def test_open_actor_first_occurrence_tick_advances_to_next_year(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A flagless-policy actor on the same overlap schedule: the
        pre-overlap tick pre-schedules the second occurrence; the first
        occurrence's own tick fires it and advances to next year (its second
        occurrence is already in the queue, so nothing is lost). This is the
        shape the singleton path must match in OUTCOME (both occurrences
        delivered) - pinned here so the singleton chain above can be judged
        against it."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        due_slot = _SCENARIO_NOW_UTC - timedelta(minutes=5)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="dst-open",
            next_fire_at=due_slot,
            identity_key="dst-open",
        )
        policies = {_OPEN_ACTOR: ActorFirePolicy()}

        first = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_SCENARIO_NOW_UTC,
        )
        assert first == 1
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 2, (
            "catch-up fire (pending) + second occurrence (pre-scheduled)"
        )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_FIRST_UTC

        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert second == 1, "the first occurrence's own tick fires it"
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 3
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _NEXT_YEAR_UTC, (
            "the open actor's second occurrence is already pre-scheduled, so its "
            "first-occurrence tick advances a full year - the singleton path's "
            "one-cadence advance is what differs, not the outcome"
        )
        scheduled_at: datetime | None = await clean_pg_conn.fetchval(
            f'SELECT scheduled_at FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the actor is $-bound.
            "WHERE actor = $1 AND status = 'scheduled'::\"{}\".job_status".format(schema),
            _OPEN_ACTOR,
        )
        assert scheduled_at == _OVERLAP_SECOND_UTC, (
            "the pre-scheduled second occurrence carries its own instant, verbatim"
        )

        third = await _tick(
            clean_pg_conn,
            settings,
            schema,
            policies,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert third == 0, "nothing is due at the second occurrence - its job is queued"


class TestNonSingletonAllofOutageInsideOverlap:
    """The outage scenario for the general (non-singleton) path: a leader
    outage spanning the fold-0 instant leaves ``next_fire_at`` ON the fold-0
    occurrence with no pre-scheduled twin - the tick that would have created
    it never ran.  The post-outage tick fires the fold-0 occurrence and must
    advance to the fold-1 occurrence, not a year: ``allof`` owes the later
    occurrence of a repeated hour."""

    async def test_outage_seed_on_first_occurrence_fires_both_across_two_ticks(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await _seed_overlap_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="outage-fold0",
            next_fire_at=_OVERLAP_FIRST_UTC,
            identity_key="outage-fold0",
        )
        no_policies: Mapping[str, ActorFirePolicy] = {}

        # The post-outage tick: the injected clock has reached the fold-0
        # occurrence, and the schedule is due exactly there.
        first = await _tick(
            clean_pg_conn,
            settings,
            schema,
            no_policies,
            due_as_of=_OVERLAP_FIRST_UTC + timedelta(minutes=1),
        )
        assert first == 1, "the fold-0 occurrence fires on the post-outage tick"
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _OVERLAP_SECOND_UTC, (
            f"the post-outage tick advanced next_fire_at to {row['next_fire_at']} "
            "- under allof the fold-1 occurrence is still owed and must be the "
            "next fire, or it is silently lost for a year"
        )
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 1

        # The injected clock reaches the fold-1 occurrence: it fires on its own
        # tick (nothing pre-scheduled it - this tick is its delivery).
        second = await _tick(
            clean_pg_conn,
            settings,
            schema,
            no_policies,
            due_as_of=_OVERLAP_SECOND_UTC + timedelta(minutes=1),
        )
        assert second == 1, "the fold-1 occurrence must fire on its own tick"
        final = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert final["next_fire_at"] == _NEXT_YEAR_UTC, (
            "from the fold-1 occurrence both members of the pair are consumed; "
            f"the next slot is {_NEXT_YEAR_UTC}, got {final['next_fire_at']}"
        )
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 2, (
            "both occurrences of the repeated hour delivered, one job each"
        )


class TestSteadyStateMinutelyFoldTraversal:
    """FINDING (red until fixed): the fold-1 routing branch breaks the
    steady-state fold traversal it was meant to complete.

    A minutely ``allof`` schedule crossing the fall-back fold owes every
    slot twice - once per pass.  The fold-1 pass is delivered by the twin
    chain: during the fold-0 pass each tick pre-schedules a twin job for
    the next slot's fold-1 occurrence (the pair answer's second member), so
    by the time the last fold-0 slot fires, every fold-1 slot already has a
    queued job.  The schedule's next fire after the last fold-0 slot is
    therefore the slot PAST the repeated range (02:00 local = 07:00 UTC).
    ``_skip_already_delivered_overlap_twins`` exists precisely to advance
    past such covered instants - but at the time it only engaged when the
    computation's answer equalled the row's own twin.

    The newest branch answers the fold-1 pass's first match once the fold-0
    pass is spent - for a minutely schedule that is 01:00 fold-1 (06:00
    UTC), which was never the current slot's twin, so the skip never
    engaged.  The fix rewrote the skip as a coverage-prefix walk: any plan
    landing inside a repeated range advances past the instants the actor's
    own queued jobs already cover.  Measured on this exact drive while
    red: the
    06:00 UTC tick fires the schedule for a slot whose twin job is already
    queued (double delivery), the walk from the fold-1 seed then answers
    with a pair whose first member is IN the PAST, and from there the
    schedule sits due every tick, re-firing already-played fold-0 slots and
    double-scheduling every twin (duplicate jobs at 06:01, 06:02, ...).
    """

    async def test_minutely_schedule_crosses_the_fold_without_double_firing(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="steady-fold-minutely",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD0_SEED_UTC,
            identity_key="steady-fold-minutely",
        )
        no_policies: Mapping[str, ActorFirePolicy] = {}

        # The fold-0 pass: 04:58..05:59 UTC fires slots 00:58..01:59 fold-0.
        # From 04:59 on, each tick also pre-schedules the next slot's fold-1
        # twin, so by the end all 60 fold-1 slots are twin-covered.
        due = _FOLD0_SEED_UTC
        fired_total = 0
        while due <= _LAST_FOLD0_TICK_UTC:
            fired_total += await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            due += timedelta(minutes=1)
        assert fired_total == 62, (
            f"the fold-0 pass fires every slot 00:58..01:59 exactly once, got {fired_total}"
        )
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 122, (
            "62 fold-0 fires + 60 pre-scheduled fold-1 twins - every owed slot "
            "through the repeated hour now has exactly one job"
        )

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _AFTER_RANGE_UTC, (
            f"the last fold-0 slot is spent and every fold-1 slot is twin-covered, "
            f"so the schedule owes nothing until 02:00 local ({_AFTER_RANGE_UTC}); "
            f"got {row['next_fire_at']}"
        )

        # The fold-1 pass ticks: the twins deliver those slots, the schedule
        # must not fire them a second time.
        for due in _FOLD1_TICKS_UTC:
            fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            assert fired == 0, (
                f"the {due.isoformat()} tick must not fire the schedule - every "
                "fold-1 slot is already delivered by its pre-scheduled twin"
            )
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 122, (
            "the fold-1 pass adds no jobs - re-firing a twin-covered slot is double delivery"
        )
        duplicates = await clean_pg_conn.fetch(
            f'SELECT scheduled_at, count(*) AS n FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the only interpolation is the fixture identifier.
            "WHERE actor = $1 "
            "  AND scheduled_at >= '2026-11-01 04:00+00'::timestamptz "
            "  AND scheduled_at <  '2026-11-01 08:00+00'::timestamptz "
            "GROUP BY scheduled_at HAVING count(*) > 1",
            _OPEN_ACTOR,
        )
        assert duplicates == [], (
            "no instant inside the repeated hour may hold two jobs - duplicates "
            f"mean a twin-covered slot was scheduled again: {duplicates}"
        )


class TestPartialTwinCoverageFoldHandoff:
    """The partial-coverage pin: some fold-1 slots twin-covered, some
    not - the handoff must deliver
    the uncovered remainder exactly once and never re-deliver a covered
    instant, whichever mechanism carries each slot.

    The partial state is seeded directly: the schedule sits mid fold-1
    pass at 01:00 fold-1 with pre-queued twin jobs covering 01:05..01:59
    - the state a mid-pass leader outage with a beyond-catch-up-window
    gap leaves behind (the drive cannot produce that gap naturally: its
    ticks are pinned at most one window from the seeded slot, so no slot
    is ever beyond the window relative to the injected clock the tick
    reads).  The
    assertions are invariant-strength and ordering-agnostic: every owed
    occurrence lands exactly once, no instant holds two jobs, and
    ``next_fire_at`` is strictly monotone across the whole traversal.
    """

    async def test_uncovered_remainder_fires_and_covered_slots_never_refire(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="partial-fold",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD1_TICKS_UTC[0],
            identity_key="partial-fold",
        )
        covered_start_utc = datetime(2026, 11, 1, 6, 5, tzinfo=UTC)  # 01:05 fold-1
        covered_utc = [
            covered_start_utc + timedelta(minutes=i)
            for i in range(55)  # 01:05..01:59
        ]
        for instant in covered_utc:
            await _seed_scheduled_twin(clean_pg_conn, schema, _OPEN_ACTOR, instant, schedule_id)
        no_policies: Mapping[str, ActorFirePolicy] = {}

        fired_total = 0
        prev_next: datetime = _FOLD1_TICKS_UTC[0]
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        for minute in range(60):
            due = _FOLD1_TICKS_UTC[0] + timedelta(minutes=minute)
            fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            row = await schedule_row(clean_pg_conn, schema, schedule_id)
            assert row["next_fire_at"] >= prev_next, (
                f"next_fire_at must never move backwards across the fold-1 traversal: "
                f"{prev_next.isoformat()} -> {row['next_fire_at'].isoformat()} at tick {due.isoformat()}"
            )
            assert row["next_fire_at"] > due, (
                f"after the {due.isoformat()} tick the schedule sits due in the past "
                f"(next_fire_at={row['next_fire_at']}) - it would re-fire an "
                "already-delivered slot on every later tick"
            )
            prev_next = row["next_fire_at"]
            if due < covered_start_utc:
                assert fired == 1, (
                    f"the {due.isoformat()} tick owes the uncovered fold-1 occurrence - "
                    "an owed occurrence may never be silently skipped"
                )
                fired_total += 1
            else:
                assert fired == 0, (
                    f"the {due.isoformat()} tick fired a twin-covered instant - "
                    "re-delivering a covered occurrence is double delivery"
                )
        assert row["next_fire_at"] == _AFTER_RANGE_UTC, (
            "the covered prefix is twin-delivered and the uncovered remainder spent, "
            f"so the schedule owes nothing until {_AFTER_RANGE_UTC}; got {row['next_fire_at']}"
        )
        assert fired_total == 5, "the uncovered remainder is 01:00..01:04 fold-1, five fires"
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 60, (
            "5 schedule-delivered occurrences + 55 pre-queued twins - every fold-1 "
            "occurrence of the repeated range delivered exactly once"
        )
        duplicates = await clean_pg_conn.fetch(
            f'SELECT scheduled_at, count(*) AS n FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the only interpolation is the fixture identifier.
            "WHERE actor = $1 "
            "  AND scheduled_at >= '2026-11-01 04:00+00'::timestamptz "
            "  AND scheduled_at <  '2026-11-01 08:00+00'::timestamptz "
            "GROUP BY scheduled_at HAVING count(*) > 1",
            _OPEN_ACTOR,
        )
        assert duplicates == [], (
            f"no instant inside the repeated range may hold two jobs: {duplicates}"
        )


class TestSingletonMinutelyFoldTraversal:
    """FINDING (red until fixed): the singleton twin-override loses the
    fold-1 pass of a multi-match repeated hour.

    Singletons are excluded from the twin chain (``_plan_fire`` enqueues
    no second job for them - two singleton-flagged jobs cannot sit active
    at once without tripping ``jobs_singleton_uniq``), so every fold-1
    occurrence must be delivered by the schedule's own later ticks.  The
    fold-1 routing branch answers exactly that: from the spent last
    fold-0 slot it returns the fold-1 pass's first match (01:00 fold-1 =
    06:00 UTC).  But the singleton ``elif`` then in ``_plan_fire`` (since
    deleted - the computation now owns the fold handoff) overrode
    ``next_fire`` with the fired slot's own twin (01:59 fold-1 = 06:59
    UTC) whenever the fired slot was any fold-0 occurrence of a repeated
    wall time.  Its premise - "the next slot the walk finds is a full
    cadence away (for a yearly schedule, a year)" - held only for
    single-match hours: on a minutely schedule the walk had already found
    the fold-1 pass, and the override discarded it.

    Measured on this exact drive while red: after the last
    fold-0 tick the schedule lands on 06:59 UTC, the 06:00..06:58 ticks
    fire nothing, and 59 of the 60 fold-1 occurrences are silently lost -
    only 01:59 fold-1 ever fires.  Under-delivery, the mirror of the open
    actor's over-delivery pinned in the class above.
    """

    async def test_singleton_minutely_schedule_fires_every_fold_occurrence_sequentially(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _SINGLETON_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_SINGLETON_ACTOR,
            name="singleton-fold-minutely",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD0_SEED_UTC,
            identity_key="singleton-fold-minutely",
        )

        # Every minute from the seed through 02:00 local owes exactly one
        # occurrence: the fold-0 pass, the fold-1 pass, and the slot past
        # the range are contiguous minutely slots.  Singleton delivery is
        # sequential, so each tick's job is settled before the next - the
        # real lifecycle event that frees the actor.
        due = _FOLD0_SEED_UTC
        fired_total = 0
        while due <= _AFTER_RANGE_UTC:
            await _settle_active_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR)
            fired = await _tick(clean_pg_conn, settings, schema, _SINGLETON_POLICIES, due_as_of=due)
            assert fired == 1, (
                f"the {due.isoformat()} tick owes exactly one occurrence - an owed "
                "occurrence may never be silently skipped"
            )
            row = await schedule_row(clean_pg_conn, schema, schedule_id)
            assert row["next_fire_at"] > due, (
                f"after the {due.isoformat()} tick the schedule sits due in the past "
                f"(next_fire_at={row['next_fire_at']}) - it would re-fire an "
                "already-played slot on every later tick"
            )
            if due == _LAST_FOLD0_TICK_UTC:
                assert row["next_fire_at"] == _FOLD1_TICKS_UTC[0], (
                    "the last fold-0 slot is spent; the next owed occurrence is the "
                    f"fold-1 pass's first match ({_FOLD1_TICKS_UTC[0]}) - singletons "
                    f"have no twin chain to deliver it - got {row['next_fire_at']}"
                )
            fired_total += fired
            due += timedelta(minutes=1)

        assert fired_total == 123, (
            "62 fold-0 + 60 fold-1 + 1 past-the-range occurrence, each exactly once"
        )
        assert await count_jobs(clean_pg_conn, schema, _SINGLETON_ACTOR) == 123


class TestTwinCoverageIsPerSchedule:
    """FINDING (fixed): the coverage walk counted any
    job at an in-range instant as delivered - including another
    schedule's.

    ``_skip_already_delivered_overlap_twins`` scoped its coverage query
    to the ACTOR (``j.actor = a.actor``), not to the schedule whose plan
    it was adjusting - yet twins are per-schedule by construction: each
    schedule's fold-0 ticks pre-schedule THEIR own next-slot twins.
    Two schedules on one actor are independent everywhere else in the
    system - both fire the same instant and both jobs coexist (no
    dedup) - so each owes its own delivery of every occurrence.

    The composition that exposed the granularity: schedule A crosses
    the fold normally and holds a twin at every fold-1 slot; schedule
    B, same actor and same expression, is seeded on the last fold-0
    slot - it has no twins and owes the entire fold-1 pass.  Measured
    on this exact drive while red: at the last fold-0 tick B's
    ``next_fire_at`` jumped from 06:00 straight to 07:00 UTC - the walk
    took A's twins as B's coverage - the whole fold-1 pass fired
    nothing for B, and B delivered 2 jobs where it owed 62: 60
    occurrences silently lost, stolen by a neighbour's twin chain.

    The fix: every cron-fired job (fire and twin alike) is stamped with
    ``metadata['cron_schedule_id']`` and the walk's coverage query joins
    on that stamp.  ``identity_key`` could not serve as the scope - it
    defaults to NULL and is a user-facing dedup handle shared with
    on-demand jobs, which are not the schedule's delivery.
    """

    async def test_one_schedules_twins_never_cover_another_schedules_owed_pass(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        id_a = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="fold-granularity-a",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD0_SEED_UTC,
            identity_key="fold-granularity-a",
        )
        id_b = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="fold-granularity-b",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            # B's first slot is the last fold-0 slot: no earlier tick, so
            # no twin chain - B owes the whole fold-1 pass itself.
            next_fire_at=_LAST_FOLD0_TICK_UTC,
            identity_key="fold-granularity-b",
        )

        async def b_jobs() -> int:
            return await clean_pg_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the only interpolation is the fixture identifier.
                "WHERE actor = $1 AND identity_key = 'fold-granularity-b'",
                _OPEN_ACTOR,
            )

        no_policies: Mapping[str, ActorFirePolicy] = {}
        due = _FOLD0_SEED_UTC
        prev_b = 0
        while due <= _AFTER_RANGE_UTC:
            await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            row_b = await schedule_row(clean_pg_conn, schema, id_b)
            if due >= _LAST_FOLD0_TICK_UTC:
                current_b = await b_jobs()
                assert current_b == prev_b + 1, (
                    f"the {due.isoformat()} tick owes schedule B exactly one "
                    "occurrence - B has no twins of its own, so an owed "
                    "occurrence may never be silently skipped"
                )
                prev_b = current_b
                assert row_b["next_fire_at"] > due, (
                    f"after the {due.isoformat()} tick B sits due in the past "
                    f"(next_fire_at={row_b['next_fire_at']})"
                )
            if due == _LAST_FOLD0_TICK_UTC:
                assert row_b["next_fire_at"] == _FOLD1_TICKS_UTC[0], (
                    "B just fired the last fold-0 slot and holds NO twins - its "
                    "next owed occurrence is the fold-1 pass's first match "
                    f"({_FOLD1_TICKS_UTC[0]}); only A's twin chain is in the "
                    f"range, and A's coverage is not B's - got "
                    f"{row_b['next_fire_at']}"
                )
            due += timedelta(minutes=1)

        assert prev_b == 62, (
            "B owes 62 occurrences from its seed: the last fold-0 slot, the "
            "60-slot fold-1 pass, and the slot past the range"
        )
        # A is unaffected: its own full twin chain carries its fold-1 pass.
        assert (
            await clean_pg_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the only interpolation is the fixture identifier.
                "WHERE actor = $1 AND identity_key = 'fold-granularity-a'",
                _OPEN_ACTOR,
            )
            == 123
        )
        row_a = await schedule_row(clean_pg_conn, schema, id_a)
        assert row_a["next_fire_at"] == datetime(2026, 11, 1, 7, 1, tzinfo=UTC)

    async def test_default_null_identity_key_schedules_are_independent_too(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The theft test above uses NAMED identity keys; the default is
        NULL (the ``create_schedule`` signature defaults
        ``identity_key=None``, and multiple schedules per actor are a
        documented feature).  This is the discriminating case: a
        regression that scoped the coverage walk on ``identity_key IS not
        DISTINCT FROM`` would pass the named-key test (the keys differ)
        while still stealing here (NULL matches NULL).  Only the
        ``cron_schedule_id`` provenance stamp keeps default-configured
        schedules independent - this test is what pins the stamp's
        existence, not just the per-actor scope's absence.
        """
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        id_a = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="fold-null-a",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD0_SEED_UTC,
        )
        id_b = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="fold-null-b",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_LAST_FOLD0_TICK_UTC,
        )

        no_policies: Mapping[str, ActorFirePolicy] = {}
        due = _FOLD0_SEED_UTC
        prev_b = 0
        while due <= _AFTER_RANGE_UTC:
            await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            if due >= _LAST_FOLD0_TICK_UTC:
                current_b = await _count_schedule_jobs(clean_pg_conn, schema, _OPEN_ACTOR, id_b)
                assert current_b == prev_b + 1, (
                    f"the {due.isoformat()} tick owes default-configured schedule "
                    "B exactly one occurrence - A's NULL-identity twins are not "
                    "B's coverage"
                )
                prev_b = current_b
            if due == _LAST_FOLD0_TICK_UTC:
                row_b = await schedule_row(clean_pg_conn, schema, id_b)
                assert row_b["next_fire_at"] == _FOLD1_TICKS_UTC[0], (
                    "B holds no twins of its own; its next owed occurrence is "
                    f"{_FOLD1_TICKS_UTC[0]} - got {row_b['next_fire_at']}"
                )
            due += timedelta(minutes=1)

        assert prev_b == 62
        assert await _count_schedule_jobs(clean_pg_conn, schema, _OPEN_ACTOR, id_a) == 123

    async def test_ondemand_jobs_at_inrange_instants_are_not_coverage(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Only jobs THIS schedule fired count as its coverage.  On-demand
        jobs - same actor, scheduled at instants inside the repeated
        range, carrying no cron provenance - are not the schedule's
        delivery: the schedule owes its occurrences regardless of what
        else the actor has queued.  This pins the producer-class half of
        the contract against a future widening of the walk's scope (e.g.
        a "legacy compatibility" clause matching unstamped jobs): under
        the unguarded actor-wide scope these 60 on-demand jobs would steal
        the schedule's entire fold-1 pass.
        """
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="fold-ondemand-neighbour",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_LAST_FOLD0_TICK_UTC,
        )
        # 60 on-demand jobs, one per fold-1 instant, unstamped, each with
        # its own business identity key - everything the old actor-wide
        # query counted as delivered.
        for i in range(60):
            await clean_pg_conn.execute(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
                "(id, actor, queue, payload, max_attempts, retry_kind, status, "
                "scheduled_at, identity_key, metadata) "
                f"VALUES ($1, $2, 'rt_queue', '{{}}'::jsonb, 5, 'transient', "
                f"'scheduled'::\"{schema}\".job_status, $3, $4, '{{}}'::jsonb)",
                new_uuid(),
                _OPEN_ACTOR,
                _FOLD1_TICKS_UTC[0] + timedelta(minutes=i),
                f"ondemand-{i}",
            )

        no_policies: Mapping[str, ActorFirePolicy] = {}
        due = _LAST_FOLD0_TICK_UTC
        prev = 0
        while due <= _AFTER_RANGE_UTC:
            await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            current = await _count_schedule_jobs(clean_pg_conn, schema, _OPEN_ACTOR, schedule_id)
            assert current == prev + 1, (
                f"the {due.isoformat()} tick owes the schedule exactly one "
                "occurrence - on-demand jobs at the same instants are not its "
                "delivery"
            )
            prev = current
            if due == _LAST_FOLD0_TICK_UTC:
                row = await schedule_row(clean_pg_conn, schema, schedule_id)
                assert row["next_fire_at"] == _FOLD1_TICKS_UTC[0], (
                    "the schedule holds no twins; its next owed occurrence is "
                    f"{_FOLD1_TICKS_UTC[0]} - got {row['next_fire_at']}"
                )
            due += timedelta(minutes=1)

        assert prev == 62, (
            "the schedule owes 62 occurrences from its seed - every one must "
            "fire despite 60 on-demand jobs sitting at the fold-1 instants"
        )
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == 62 + 60, (
            "the on-demand jobs are untouched: the schedule's fires coexist "
            "with them, no dedup, no displacement"
        )


class TestTwinCoverageSurvivesBeyondPendingScheduled:
    """FINDING (red until fixed, GH issue #462): the coverage walk counts a
    fold-1 twin only while it is ``pending``/``scheduled``, so any twin
    that has left that pair by the time the walk runs DROPS out of the
    covered prefix and the schedule re-fires its instant.

    ``_skip_already_delivered_overlap_twins`` scoped its coverage query
    with ``j.status IN ('pending', 'scheduled')``. A twin is not a
    delivery promise that only exists in those two states:

    - an operator-cancelled twin (``cancel_pending_scheduled`` terminalises
      exactly that pair to ``cancelled``) is a delivery the operator
      refused - re-firing it overrides the cancel;
    - a claimed (``running``) or finished (``succeeded``) twin is a
      delivery in progress or done - re-firing it is double delivery.

    Both shapes need the walk to run while a twin sits outside the
    pending/scheduled pair. The natural steady state cannot produce that
    (the twins are pre-scheduled about an hour ahead of the fold-0 ticks
    that create them), but a stall that drags ``next_fire_at`` through the
    twin's own instant can: tick-budget exhaustion advances a suppressed
    schedule one cadence per suppressed tick without consulting twin
    coverage (the suppression UPDATE writes ``next_fire_at`` directly,
    cron_loop's tick-budget arm), so the walk can arrive at an instant
    whose twin a worker claimed or finished in the meantime - and the
    operator-cancel arm needs no timing argument at all, the cancel can
    land at any moment before the walk.

    The drive seeds that state directly (the ticks are pinned to explicit
    instants inside the fold, the same injected-clock shape
    ``TestPartialTwinCoverageFoldHandoff`` carries): a schedule mid
    fold-1 pass at 01:00 fold-1, pre-queued twins covering 01:05..01:59,
    and the 01:30 twin moved past the pending/scheduled pair by the arm
    under test. The walk must advance through the transformed twin's
    instant like any other covered one: no second enqueue at 01:30
    fold-1, ``next_fire_at`` lands past the range, the transformed twin
    keeps its own status.
    """

    @staticmethod
    async def _cancel_scheduled_twin(
        conn: asyncpg.Connection, schema: str, scheduled_at: datetime, schedule_id: UUID
    ) -> None:
        """Operator-cancel the schedule's twin at *scheduled_at*.

        Mirrors the exact SET ``cancel_pending_scheduled``
        (``_sql_templates.py``) leaves on a pending/scheduled row:
        terminal ``cancelled`` with ``finished_at`` stamped and the
        ``CancelledBeforeStart`` cancel-origin marker on the row. The
        cancel writes themselves are pinned by the cancel suite; this pin
        is about what the coverage walk owes a row they leave behind.
        """
        await conn.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
            f"SET status = 'cancelled'::\"{schema}\".job_status, "
            "finished_at = clock_timestamp(), "
            f"error_class = '{CANCEL_ORIGIN_PENDING}' "
            "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2 "
            "  AND scheduled_at = $3",
            _OPEN_ACTOR,
            str(schedule_id),
            scheduled_at,
        )

    @staticmethod
    async def _restate_twin(
        conn: asyncpg.Connection,
        schema: str,
        scheduled_at: datetime,
        schedule_id: UUID,
        status: str,
    ) -> None:
        """Move the schedule's twin at *scheduled_at* to *status*.

        The state a claim (``running``, dispatch's own write) or a
        finished run (``succeeded``, ``mark_succeeded``'s write) leaves;
        the walk reads the status column and nothing else about the row.
        """
        await conn.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
            f"SET status = '{status}'::\"{schema}\".job_status "
            "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2 "
            "  AND scheduled_at = $3",
            _OPEN_ACTOR,
            str(schedule_id),
            scheduled_at,
        )

    @staticmethod
    async def _cancel_running_twin(
        conn: asyncpg.Connection, schema: str, scheduled_at: datetime, schedule_id: UUID
    ) -> None:
        """Mid-drain cancel the schedule's twin at *scheduled_at*.

        The EXACT SET ``cancel_running`` (``_sql_templates.py``) stamps on
        a claimed row: ``cancel_requested_at`` + ``cancel_phase = 1``, the
        row STAYS ``running`` while the cooperative drain runs.  The
        cancel suite pins that statement; this pin is about what the
        coverage walk owes a twin the operator has asked to cancel but
        that has not reached a terminal status yet.
        """
        await conn.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
            f"SET status = 'running'::\"{schema}\".job_status, "
            "cancel_requested_at = clock_timestamp(), cancel_phase = 1 "
            "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2 "
            "  AND scheduled_at = $3",
            _OPEN_ACTOR,
            str(schedule_id),
            scheduled_at,
        )

    async def _drive_fold1_pass_with_one_transformed_twin(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        transform: str,
    ) -> UUID:
        """The shared drive: schedule mid fold-1 pass, twins 01:05..01:59
        fold-1, the 01:30 twin transformed per *transform*, the pass
        ticked through 01:30 fold-1."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name=f"twin-{transform}",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD1_TICKS_UTC[0],
            identity_key=f"twin-{transform}",
        )
        transformed_at = datetime(2026, 11, 1, 6, 30, tzinfo=UTC)  # 01:30 fold-1
        for minute in range(5, 60):
            instant = _FOLD1_TICKS_UTC[0] + timedelta(minutes=minute)
            await _seed_scheduled_twin(clean_pg_conn, schema, _OPEN_ACTOR, instant, schedule_id)
        assert transform in (
            "cancelled",
            "cancel-running",
            "running",
            "succeeded",
        )
        if transform == "cancelled":
            await self._cancel_scheduled_twin(clean_pg_conn, schema, transformed_at, schedule_id)
        elif transform == "cancel-running":
            await self._cancel_running_twin(clean_pg_conn, schema, transformed_at, schedule_id)
        else:
            await self._restate_twin(clean_pg_conn, schema, transformed_at, schedule_id, transform)

        no_policies: Mapping[str, ActorFirePolicy] = {}
        # Ticks 06:00..06:04 fire the uncovered 01:00..01:04 fold-1
        # occurrences; the 06:04 tick's walk must advance through the
        # transformed twin's instant to the first instant nothing holds.
        for minute in range(5):
            due = _FOLD1_TICKS_UTC[0] + timedelta(minutes=minute)
            fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            assert fired == 1, (
                f"the {due.isoformat()} tick owes the uncovered fold-1 "
                "occurrence - a failure here is setup, not the finding"
            )
        return schedule_id

    @pytest.mark.integration
    @pytest.mark.parametrize(
        ("transform", "why"),
        [
            ("cancelled", "operator-cancelled"),
            ("cancel-running", "mid-drain cancel requested"),
            ("running", "claimed"),
            ("succeeded", "finished"),
        ],
    )
    async def test_transformed_twin_never_refires(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        transform: str,
        why: str,
    ) -> None:
        """A twin beyond the pending/scheduled pair must not stall the walk.

        The 01:30 fold-1 twin is {why}; the walk must count its instant as
        covered and land ``next_fire_at`` past the range. While the
        coverage query counts only pending/scheduled twins, the walk
        stalls ON the transformed instant, the schedule sits due there,
        and the 06:30 tick enqueues a SECOND job for an occurrence that
        was already delivered ({why}) - or that the operator refused.
        """
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        transformed_at = datetime(2026, 11, 1, 6, 30, tzinfo=UTC)  # 01:30 fold-1
        schedule_id = await self._drive_fold1_pass_with_one_transformed_twin(
            clean_pg_conn, module_pg_schema, transform
        )

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _AFTER_RANGE_UTC, (
            f"the walk must advance through the {why} twin's instant: every "
            "fold-1 slot through 01:59 is held by a job, so the schedule owes "
            f"nothing until 02:00 local ({_AFTER_RANGE_UTC.isoformat()}) - "
            f"got {row['next_fire_at'].isoformat()}"
        )

        no_policies: Mapping[str, ActorFirePolicy] = {}
        # The walk stalled (red) -> the schedule sits due at 06:30 and this
        # tick re-fires the transformed instant; walked past (fixed) -> the
        # schedule is not due and this tick fires nothing.
        fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=transformed_at)
        assert fired == 0, (
            f"the {transformed_at.isoformat()} tick re-fired the 01:30 fold-1 "
            f"occurrence ({why} twin) - a {why} twin is its delivery or the "
            "operator's refusal of it, never an owed occurrence"
        )

        at_instant = await clean_pg_conn.fetch(
            f'SELECT status FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the actor is $-bound.
            "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2 "
            "  AND scheduled_at = $3",
            _OPEN_ACTOR,
            str(schedule_id),
            transformed_at,
        )
        assert len(at_instant) == 1, (
            f"exactly one job may hold the 01:30 fold-1 instant: the {why} "
            f"twin - a second enqueue there is a re-fired occurrence, got "
            f"{[dict(r) for r in at_instant]}"
        )
        # 'cancel-running' is the protocol's phase-1 stamp: the row stays
        # 'running' (cancel_running's contract) until the drain lands it.
        expected_status = "running" if transform == "cancel-running" else transform
        assert at_instant[0]["status"] == expected_status, (
            f"the fix must not touch the twin's own write path: the {why} "
            f"twin keeps its status, got {at_instant[0]['status']}"
        )

        assert await _count_schedule_jobs(clean_pg_conn, schema, _OPEN_ACTOR, schedule_id) == 60, (
            "5 schedule-delivered occurrences + 55 held twins, the transformed "
            "one included - no occurrence delivered twice, none conjured away"
        )


class TestTerminalNotDeliveredTwinKeepsTheOwedRefire:
    """The predicate's NEGATIVE side, pinned so a future widening cannot
    silently drop the owed re-fire (GH issue #462's at-least-once arm).

    ``_skip_already_delivered_overlap_twins`` counts six statuses as
    coverage and deliberately leaves out ``failed`` and ``crashed``: both
    are terminal-not-delivered (``VALID_TRANSITIONS`` gives each an empty
    transition set - no recovery path ever re-pends a row resting there;
    the only re-pend writers, the reclaim sweeps and ``retry_job``, move
    ``scheduled_at`` forward when they re-pend, and the sweep re-pends
    straight from ``running`` without ever resting on ``failed``/
    ``crashed``).  A fold-1 twin resting on either status owns NOTHING:
    no retry will ever deliver its instant, so the instant stays
    uncovered and the schedule's own later fire is the only deliverer
    left - the walk must stay off that instant and every later tick must
    re-fire the range's remainder, one cadence each.

    If a future change widens the predicate to count a terminal-not-
    delivered status, the re-fires below go silent and the occurrence is
    lost forever - the one failure mode strictly worse than a double.
    """

    @staticmethod
    async def _drive_fold1_pass_with_terminal_twins(
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        status: str,
    ) -> UUID:
        """Schedule mid fold-1 pass at 01:00 fold-1, twins 01:05..01:59
        fold-1 all resting at *status*, the pass ticked through 01:59."""
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name=f"terminal-twin-{status}",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD1_TICKS_UTC[0],
            identity_key=f"terminal-twin-{status}",
        )
        for minute in range(5, 60):
            instant = _FOLD1_TICKS_UTC[0] + timedelta(minutes=minute)
            await _seed_scheduled_twin(clean_pg_conn, schema, _OPEN_ACTOR, instant, schedule_id)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; every value is $-bound.
            f"SET status = '{status}'::\"{schema}\".job_status, "
            "finished_at = clock_timestamp() "
            "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2",
            _OPEN_ACTOR,
            str(schedule_id),
        )

        no_policies: Mapping[str, ActorFirePolicy] = {}
        # Every fold-1 instant is uncovered (terminal-not-delivered holds
        # nothing), so every tick 06:00..06:59 fires its own occurrence:
        # 01:00..01:04 fresh, 01:05..01:59 the owed re-fire of a
        # genuinely-not-delivered instant.
        for minute in range(60):
            due = _FOLD1_TICKS_UTC[0] + timedelta(minutes=minute)
            fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            assert fired == 1, (
                f"the {due.isoformat()} tick owes the fold-1 occurrence: a "
                f"'{status}' twin delivered nothing and no retry will ever "
                "deliver it, so the schedule's own fire is the only "
                "deliverer left - suppressing it is silent job loss"
            )
        return schedule_id

    @pytest.mark.integration
    @pytest.mark.parametrize(
        ("status", "why"),
        [
            ("failed", "retries exhausted"),
            ("crashed", "holder died without budget"),
        ],
    )
    async def test_terminal_not_delivered_twin_refires_exactly_once(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        status: str,
        why: str,
    ) -> None:
        """A '{status}' twin owns nothing: the walk stays off its instant
        and the schedule re-fires every fold-1 slot exactly once."""
        schema = module_pg_schema.schema_name
        schedule_id = await self._drive_fold1_pass_with_terminal_twins(
            clean_pg_conn, module_pg_schema, status
        )

        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _AFTER_RANGE_UTC, (
            "the traversal must spend the whole range and land past it "
            f"({_AFTER_RANGE_UTC.isoformat()}), got "
            f"{row['next_fire_at'].isoformat()}"
        )

        # The re-fired schedule jobs are enqueued for immediate delivery
        # (a fire's own job carries the server clock as its scheduled_at,
        # not the occurrence instant - only pre-scheduled twins carry the
        # fold instant), so a fire census cannot separate fires from twins
        # by comparing a live server stamp against a pinned bound: that
        # comparison re-arms the wall-calendar bomb the injected clocks
        # exist to defuse (it armed when the real clock crossed the fold-1
        # pass's first slot, 2026-11-01 06:00Z). The wall-immune
        # discriminator is the twins' own transformation: every fire the
        # schedule enqueued is a fresh 'pending' row, every twin rests
        # '{status}' - so the fire census counts the schedule's pending
        # rows: 60 fires (5 fresh + 55 re-fires, the owed at-least-once
        # delivery a genuinely-not-delivered occurrence gets) plus the 55
        # '{status}' twins, untouched at their instants.
        fired_jobs = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the actor is $-bound.
            "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2 "
            "  AND status = 'pending'",
            _OPEN_ACTOR,
            str(schedule_id),
        )
        assert fired_jobs == 60, (
            "every fold-1 slot must be fired exactly once - the 55 twins "
            f"resting '{status}' ({why}) own nothing, so the schedule's own "
            f"fire is the only deliverer each has; got {fired_jobs}"
        )
        twins = await clean_pg_conn.fetch(
            f'SELECT scheduled_at FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the actor is $-bound.
            "WHERE actor = $1 AND metadata->>'cron_schedule_id' = $2 "
            f"  AND status = '{status}'::\"{schema}\".job_status",
            _OPEN_ACTOR,
            str(schedule_id),
        )
        assert len(twins) == 55, (
            f"the 55 '{status}' twins must still hold their fold instants, got {len(twins)}"
        )
        twin_instants = sorted(r["scheduled_at"] for r in twins)
        assert twin_instants == [
            _FOLD1_TICKS_UTC[0] + timedelta(minutes=m) for m in range(5, 60)
        ], (
            f"the walk must not touch the twins' own write path: every twin "
            f"keeps its '{status}' status (the query's filter) and its own "
            "fold instant, verbatim"
        )
        assert await _count_schedule_jobs(clean_pg_conn, schema, _OPEN_ACTOR, schedule_id) == 115, (
            f"60 fired occurrences + 55 '{status}' twins - every owed "
            "re-fire landed, none delivered twice"
        )


class TestTwinAtRangeEndIsNotCoverage:
    """The coverage range is ``[from_ts, to_ts)`` - a twin sitting EXACTLY
    at ``to_ts`` (02:00 local, the first instant past the repeated range)
    is not a fold occurrence and must neither extend the covered prefix
    nor stall the walk.

    The shape is unreachable in a natural run (the steady-state pin
    proves the fold-0 pass pre-schedules exactly the 60 in-range fold-1
    twins and nothing past the range), so the twin at ``to_ts`` here is a
    synthetic probe of the boundary's exclusivity: the walk must land
    ``next_fire_at`` ON ``to_ts`` regardless of the job sitting there,
    and the schedule's own post-range tick must deliver the 02:00
    occurrence (in a natural run that delivery is the occurrence's only
    job; here the synthetic twin makes it a documented second).
    """

    async def test_walk_lands_on_to_ts_despite_a_twin_sitting_there(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="twin-at-range-end",
            cron_expr=_MINUTELY,
            timezone=_OVERLAP_TZ,
            dst_strategy="allof",
            next_fire_at=_FOLD1_TICKS_UTC[0],
            identity_key="twin-at-range-end",
        )
        # The covered prefix 01:05..01:59 fold-1 plus the synthetic twin
        # exactly at the range's exclusive end (02:00 local = 07:00 UTC).
        for minute in range(5, 60):
            instant = _FOLD1_TICKS_UTC[0] + timedelta(minutes=minute)
            await _seed_scheduled_twin(clean_pg_conn, schema, _OPEN_ACTOR, instant, schedule_id)
        await _seed_scheduled_twin(
            clean_pg_conn, schema, _OPEN_ACTOR, _AFTER_RANGE_UTC, schedule_id
        )

        no_policies: Mapping[str, ActorFirePolicy] = {}
        for minute in range(5):
            due = _FOLD1_TICKS_UTC[0] + timedelta(minutes=minute)
            fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            assert fired == 1, f"the {due.isoformat()} tick owes the uncovered fold-1 occurrence"

        # The walk's boundary pin: the covered prefix ends at 01:59, the
        # twin at 02:00 covers no fold instant, so the walk lands
        # next_fire_at exactly on the range end.
        fired = await _tick(
            clean_pg_conn,
            settings,
            schema,
            no_policies,
            due_as_of=_FOLD1_TICKS_UTC[0] + timedelta(minutes=5),
        )
        assert fired == 0, (
            "the 01:05 fold-1 slot is twin-covered - the walk must advance "
            "past the covered prefix, not fire it again"
        )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == _AFTER_RANGE_UTC, (
            "a twin sitting exactly at to_ts is not coverage of anything: "
            "the walk must land next_fire_at ON the range end "
            f"({_AFTER_RANGE_UTC.isoformat()}), got "
            f"{row['next_fire_at'].isoformat()}"
        )

        # The schedule's own post-range tick delivers 02:00 - the delivery
        # a natural run owes (the synthetic twin beside it documents the
        # boundary's exclusivity, nothing more).
        fired = await _tick(
            clean_pg_conn, settings, schema, no_policies, due_as_of=_AFTER_RANGE_UTC
        )
        assert fired == 1, "the 02:00 local occurrence is owed on its own tick"


_DISCOVERY_FIRST_YEAR = 2018
_DISCOVERY_LAST_YEAR = 2038
"""The DST drives' fixed discovery window.

A zone's fall-back dates are facts of the installed zone database, not of the
test: the window is scanned in the zone itself so every drive's premise is
checked against the runner's own zoneinfo, and the earliest matching
transition is the pick (a transition in the zone's recorded history is stable
across zone-database vintages; a rule-derived future date is not).
"""


class _DiscoveryPremiseError(AssertionError):
    """A drive's zone premise is false in the installed zoneinfo - the zone
    holds no fall-back of the shape the drive selects for in the discovery
    window.  Raised, not asserted, so the named failure survives
    ``python -O``'s stripped ``assert`` statements."""


def _first_fallback_matching(
    zone: str, premise: str, shape: Callable[[FallbackTransition], bool]
) -> FallbackTransition:
    """The zone's earliest fall-back in the discovery window whose range has
    *shape*, refusing to invent a premise the installed zoneinfo cannot
    answer."""
    matches = [
        transition
        for transition in fallback_transitions(zone, _DISCOVERY_FIRST_YEAR, _DISCOVERY_LAST_YEAR)
        if shape(transition)
    ]
    if not matches:
        raise _DiscoveryPremiseError(
            f"{zone}: the installed zoneinfo holds no fall-back {premise} in "
            f"[{_DISCOVERY_FIRST_YEAR}, {_DISCOVERY_LAST_YEAR}) - the drive's "
            "premise is false in this environment"
        )
    return matches[0]


def _first_midnight_starting_fallback(zone: str) -> FallbackTransition:
    """The zone's earliest fall-back whose repeated range starts exactly at
    local midnight (01:00 DST -> 00:00 standard): the fold-0 pass crosses the
    local date boundary and both passes' walls carry the same local date."""
    return _first_fallback_matching(
        zone,
        "whose repeated range starts at local midnight",
        lambda transition: transition.range_start.hour == 0 and transition.range_start.minute == 0,
    )


def _first_midnight_ending_fallback(zone: str) -> FallbackTransition:
    """The zone's earliest fall-back whose repeated range ends exactly at
    local midnight (24:00 DST -> 23:00 standard): the range's end is the next
    local date's first wall."""
    return _first_fallback_matching(
        zone,
        "whose repeated range ends at local midnight",
        lambda transition: transition.range_end.hour == 0 and transition.range_end.minute == 0,
    )


def _first_same_day_fallback(zone: str) -> FallbackTransition:
    """The zone's earliest fall-back whose repeated range stays inside one
    local date - the same-day shape the New York drives anchor on."""
    return _first_fallback_matching(
        zone,
        "whose repeated range stays inside one local date",
        lambda transition: transition.range_start.hour != 0 and transition.range_end.hour != 0,
    )


def _first_non_hour_fallback(zone: str) -> FallbackTransition:
    """The zone's earliest fall-back whose repeated range is not a whole
    number of hours wide - the non-hour repeat width the minute walk of
    ``repeated_range_bounds`` exists for."""
    return _first_fallback_matching(
        zone,
        "whose repeated range is a non-hour width",
        lambda transition: transition.width_minutes % 60 != 0,
    )


class TestFoldParityBeyondNewYork:
    """The coverage walk's parity family beyond America/New_York.

    The walk itself is timezone-generic wall arithmetic
    (``repeated_range_bounds`` walks the ambiguous wall minute by minute),
    and these zones stress the shapes New York's own drives cannot reach:

    - **America/Havana** falls back AT local midnight (01:00 DST ->
      00:00 standard): the repeated range ``[00:00, 01:00)`` starts exactly
      on a local date boundary, so the fold-0 pass crosses local midnight
      and both passes' walls carry the same local date.
    - **America/Santiago** falls back at 24:00 -> 23:00: the repeated range
      ``[23:00, 00:00)`` ENDS exactly on a local date boundary, so the
      range's end is the next local date's first wall.
    - **Australia/Sydney** falls back in APRIL (03:00 -> 02:00, repeated
      range ``[02:00, 03:00)``): the southern-hemisphere season the
      northern-hemisphere drives never exercise.
    - **Australia/Lord_Howe** falls back by HALF AN HOUR (02:00 -> 01:30,
      repeated range ``[01:30, 02:00)``): a non-hour repeat width - 30 fold
      slots per pass, not 60.

    Every drive dates its instants from the zone's own transition,
    discovered from the installed zoneinfo over a fixed window. A hardcoded
    calendar date is a premise about a zone RULE, and a rule is the zone
    database's fact: vintages disagree (Cuba stopped returning to standard
    time, removing fall-backs its older vintages held), so a date built by
    hand pins the shape only on the vintages that still contain that
    particular transition. The discovered date is stable
    across vintages (the zone's recorded history) and reads neither the
    runner's clock nor its ``TZ`` environment.

    The steady-state drives run the NATURAL state (no seeded twins): the
    fold-0 pass fires every slot exactly once and pre-schedules the fold-1
    twins, ``next_fire_at`` lands on the range end, every fold-1 tick fires
    nothing, and no instant holds two jobs.
    """

    async def _drive_steady_state_fold(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        *,
        zone: str,
        identity: str,
        seed_utc: datetime,
        last_fold0_tick_utc: datetime,
        fold1_first_utc: datetime,
        fold1_slots: int,
        after_range_utc: datetime,
    ) -> None:
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name=identity,
            cron_expr=_MINUTELY,
            timezone=zone,
            dst_strategy="allof",
            next_fire_at=seed_utc,
            identity_key=identity,
        )
        no_policies: Mapping[str, ActorFirePolicy] = {}

        fired_total = 0
        due = seed_utc
        while due <= last_fold0_tick_utc:
            fired_total += await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            due += timedelta(minutes=1)
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == after_range_utc, (
            f"{zone}: the fold-0 pass is spent and every fold-1 slot is "
            "twin-covered, so the schedule owes nothing until the range "
            f"end ({after_range_utc.isoformat()}), got "
            f"{row['next_fire_at'].isoformat()}"
        )

        # The fold-1 pass: every slot is delivered by its pre-scheduled
        # twin, the schedule must not fire any of them a second time.
        for offset in range(fold1_slots):
            due = fold1_first_utc + timedelta(minutes=offset)
            fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            assert fired == 0, (
                f"{zone}: the {due.isoformat()} tick re-fired a fold-1 slot "
                "its pre-scheduled twin already delivers - double delivery "
                "inside the repeated range"
            )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == after_range_utc, (
            f"{zone}: the fold-1 pass is spent; next_fire_at must stay on "
            f"the range end, got {row['next_fire_at'].isoformat()}"
        )

        # No instant anywhere in the window holding two jobs.
        duplicates = await clean_pg_conn.fetch(
            f'SELECT scheduled_at, count(*) AS n FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the actor is $-bound.
            "WHERE actor = $1 "
            "  AND scheduled_at >= $2 AND scheduled_at < $3 "
            "GROUP BY scheduled_at HAVING count(*) > 1",
            _OPEN_ACTOR,
            seed_utc,
            after_range_utc + timedelta(hours=2),
        )
        assert duplicates == [], (
            f"{zone}: no instant may hold two jobs - duplicates mean a "
            f"fold slot was scheduled twice: {duplicates}"
        )
        expected_jobs = fired_total + fold1_slots
        assert (
            await _count_schedule_jobs(clean_pg_conn, schema, _OPEN_ACTOR, schedule_id)
            == expected_jobs
        ), (
            f"{zone}: {fired_total} fold-0 fires + {fold1_slots} fold-1 twins, "
            "every owed slot exactly once"
        )

    @pytest.mark.integration
    async def test_havana_fold_starts_at_local_midnight(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """America/Havana falls back at local midnight (01:00 DST -> 00:00
        standard), so the repeated range ``[00:00, 01:00)`` starts exactly on
        the local date boundary: the fold-0 pass crosses local midnight (the
        drive's seed sits on the previous date's walls) and both passes'
        walls carry the same local date."""
        fold = _first_midnight_starting_fallback("America/Havana")
        await self._drive_steady_state_fold(
            clean_pg_conn,
            module_pg_schema,
            zone=fold.zone,
            identity="parity-havana-midnight-fold",
            # Two pre-fold slots cross local midnight.
            seed_utc=fold.range_start_fold0_utc - timedelta(minutes=2),
            last_fold0_tick_utc=fold.last_fold0_slot_utc,
            fold1_first_utc=fold.range_start_fold1_utc,
            fold1_slots=fold.width_minutes,
            after_range_utc=fold.range_end_utc,
        )

    @pytest.mark.integration
    async def test_havana_fold1_seed_inside_the_midnight_crossing_range_advances_to_its_end(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The fold-1 mirror of the midnight-crossing range: the schedule's
        own ``next_fire_at`` sits ON the range's first fold-1 occurrence with
        the pass's remainder delivered by its own pre-queued twins. The
        uncovered prefix fires on its own ticks, the covered remainder never
        re-fires, and the walk lands ``next_fire_at`` on the range's end -
        the twin-skip's window spans the range even though the range's start
        is the local date boundary itself."""
        fold = _first_midnight_starting_fallback("America/Havana")
        schema = module_pg_schema.schema_name
        settings = cron_settings(schema)
        await seed_actor_config(clean_pg_conn, schema, _OPEN_ACTOR)
        schedule_id = await seed_schedule(
            clean_pg_conn,
            schema,
            actor=_OPEN_ACTOR,
            name="parity-havana-fold1-seed",
            cron_expr=_MINUTELY,
            timezone=fold.zone,
            dst_strategy="allof",
            next_fire_at=fold.range_start_fold1_utc,
            identity_key="parity-havana-fold1-seed",
        )
        covered_from = 5  # the pass's first five occurrences stay uncovered
        for offset in range(covered_from, fold.width_minutes):
            await _seed_scheduled_twin(
                clean_pg_conn,
                schema,
                _OPEN_ACTOR,
                fold.range_start_fold1_utc + timedelta(minutes=offset),
                schedule_id,
            )
        no_policies: Mapping[str, ActorFirePolicy] = {}

        fired_total = 0
        for offset in range(fold.width_minutes):
            due = fold.range_start_fold1_utc + timedelta(minutes=offset)
            fired = await _tick(clean_pg_conn, settings, schema, no_policies, due_as_of=due)
            row = await schedule_row(clean_pg_conn, schema, schedule_id)
            assert row["next_fire_at"] > due, (
                f"{fold.zone}: after the {due.isoformat()} tick the schedule "
                f"sits due in the past (next_fire_at={row['next_fire_at']}) - "
                "it would re-fire an already-played slot on every later tick"
            )
            if offset < covered_from:
                assert fired == 1, (
                    f"{fold.zone}: the {due.isoformat()} tick owes the "
                    "uncovered fold-1 occurrence - an owed occurrence may "
                    "never be silently skipped"
                )
                fired_total += 1
            else:
                assert fired == 0, (
                    f"{fold.zone}: the {due.isoformat()} tick re-fired a "
                    "fold-1 slot its pre-scheduled twin already delivers"
                )
        row = await schedule_row(clean_pg_conn, schema, schedule_id)
        assert row["next_fire_at"] == fold.range_end_utc, (
            f"{fold.zone}: the uncovered prefix is spent and the covered "
            "remainder is twin-delivered, so the schedule owes nothing until "
            f"the range end ({fold.range_end_utc.isoformat()}), got "
            f"{row['next_fire_at'].isoformat()}"
        )
        assert fired_total == covered_from, (
            f"{fold.zone}: the uncovered fold-1 prefix is {covered_from} "
            f"occurrences, got {fired_total} fires"
        )
        assert await count_jobs(clean_pg_conn, schema, _OPEN_ACTOR) == fold.width_minutes, (
            f"{fold.zone}: {covered_from} schedule-delivered occurrences + "
            f"{fold.width_minutes - covered_from} pre-queued twins - every "
            "fold-1 occurrence of the repeated range delivered exactly once"
        )
        duplicates = await clean_pg_conn.fetch(
            f'SELECT scheduled_at, count(*) AS n FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; the only interpolation is the fixture identifier.
            "WHERE actor = $1 "
            "  AND scheduled_at >= $2 AND scheduled_at < $3 "
            "GROUP BY scheduled_at HAVING count(*) > 1",
            _OPEN_ACTOR,
            fold.range_start_fold0_utc,
            fold.range_end_utc + timedelta(hours=2),
        )
        assert duplicates == [], (
            f"{fold.zone}: no instant may hold two jobs - duplicates mean a "
            f"fold slot was scheduled twice: {duplicates}"
        )

    @pytest.mark.integration
    async def test_sydney_southern_hemisphere_april_fold(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Australia/Sydney falls back in April (03:00 -> 02:00, repeated
        range ``[02:00, 03:00)``): the southern-hemisphere season the
        northern-hemisphere drives never exercise."""
        fold = _first_same_day_fallback("Australia/Sydney")
        await self._drive_steady_state_fold(
            clean_pg_conn,
            module_pg_schema,
            zone=fold.zone,
            identity="parity-sydney-april-fold",
            seed_utc=fold.range_start_fold0_utc - timedelta(minutes=2),
            last_fold0_tick_utc=fold.last_fold0_slot_utc,
            fold1_first_utc=fold.range_start_fold1_utc,
            fold1_slots=fold.width_minutes,
            after_range_utc=fold.range_end_utc,
        )

    @pytest.mark.integration
    async def test_lord_howe_half_hour_fold(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Australia/Lord_Howe falls back by HALF AN HOUR (02:00 -> 01:30, a
        HALF-HOUR repeated range ``[01:30, 02:00)`` - 30 fold slots per
        pass, the non-hour width ``repeated_range_bounds``' minute walk
        exists for."""
        fold = _first_non_hour_fallback("Australia/Lord_Howe")
        await self._drive_steady_state_fold(
            clean_pg_conn,
            module_pg_schema,
            zone=fold.zone,
            identity="parity-lord-howe-half-hour-fold",
            seed_utc=fold.range_start_fold0_utc - timedelta(minutes=2),
            last_fold0_tick_utc=fold.last_fold0_slot_utc,
            fold1_first_utc=fold.range_start_fold1_utc,
            fold1_slots=fold.width_minutes,
            after_range_utc=fold.range_end_utc,
        )

    @pytest.mark.integration
    async def test_santiago_range_end_crosses_local_midnight(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """America/Santiago falls back at 24:00 -> 23:00, so the repeated
        range ``[23:00, 00:00)`` ENDS exactly on the local date boundary:
        both passes' walls carry the earlier local date and the range's end
        is the next local date's first wall. The walk must land
        ``next_fire_at`` on that midnight boundary, not stall short of it or
        step past the date."""
        fold = _first_midnight_ending_fallback("America/Santiago")
        await self._drive_steady_state_fold(
            clean_pg_conn,
            module_pg_schema,
            zone=fold.zone,
            identity="parity-santiago-midnight-end",
            seed_utc=fold.range_start_fold0_utc - timedelta(minutes=2),
            last_fold0_tick_utc=fold.last_fold0_slot_utc,
            fold1_first_utc=fold.range_start_fold1_utc,
            fold1_slots=fold.width_minutes,
            after_range_utc=fold.range_end_utc,
        )

    @pytest.mark.integration
    async def test_new_york_same_day_fold_advances_to_the_range_end(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The same-day control: America/New_York's fall-back (02:00 ->
        01:00, repeated range ``[01:00, 02:00)``) keeps both passes' walls
        inside one local date, away from any date boundary. Pinned on a
        date discovered from the zone's own rules so the family's control
        holds on every zone-database vintage."""
        fold = _first_same_day_fallback("America/New_York")
        await self._drive_steady_state_fold(
            clean_pg_conn,
            module_pg_schema,
            zone=fold.zone,
            identity="parity-new-york-same-day",
            seed_utc=fold.range_start_fold0_utc - timedelta(minutes=2),
            last_fold0_tick_utc=fold.last_fold0_slot_utc,
            fold1_first_utc=fold.range_start_fold1_utc,
            fold1_slots=fold.width_minutes,
            after_range_utc=fold.range_end_utc,
        )
