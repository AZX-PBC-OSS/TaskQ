"""Leader-only work runs on one pod, and keeps running when that pod dies.

Sweeps, cron ticks and reclaims must happen exactly once across the
fleet: run them everywhere and a cron schedule fires once per pod, run
them nowhere and expired leases are never reclaimed. Election is what
makes "exactly once" possible with every pod running identical code.

Two properties matter to an operator. The first is that at any moment
one pod holds the role - never two, because double-running maintenance
duplicates side effects the queue cannot undo. The second is that the
role survives losing the pod that holds it: a leader is just a pod, and
pods are replaced constantly, so a hand-off that requires intervention
means maintenance silently stops at the next deploy.

Losing an election is also the ordinary state of every follower. It
must be unremarkable - a pod that treats not being leader as a failure
fills the logs of a healthy fleet with alarming output and trains the
operator to ignore exactly the signal that would matter.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import structlog

import taskq.worker._leader_sweeps as sweeps
from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.constants import schema_lock_name
from taskq.testing.assertions import wait_for_condition
from taskq.worker.leader import MaintenanceLeader
from tests._fleet import Fleet, Pod, open_fleet
from tests._wf_fixtures import StatementRecordingPool

# Election turnover is paced by the heartbeat and the sweep loop, so
# these tests wait on real elections rather than on a simulated clock:
# they are the slowest in the fleet suite and carry the ``slow`` mark so
# a routine run can leave them out with ``-m 'not slow'``.
pytestmark = [pytest.mark.integration, pytest.mark.slow]

_QUEUE = "fleet_leader_q"
_ACTOR = "fleet_leader_actor"

# Election turnover is driven by the heartbeat: a leader that stops
# renewing is displaced once its claim goes stale. Shortening both keeps
# the failover observable without the test waiting on production
# timings.
_LEADER_SETTINGS = {"heartbeat_interval": "0.5", "lock_lease": "4.0"}

# The sweep cadence is the maintenance the role exists to perform, so a
# failover test has to wait a full sweep period to see it resume. At the
# shipped default that is half a minute of waiting for an event the
# fleet reaches in one tick; the loop's own interval is the honest knob
# to turn, rather than asserting on a shorter wait and hoping.
_SWEEPING_LEADER_SETTINGS = {**_LEADER_SETTINGS, "sweep_interval": "1.0"}

# The failover window is pinned to 2.0 + 0.5 + 5.0 + 30.0 = 37.5s: the
# 03:00:30 failover is inside it, while the 14:00 handover is far outside.
_DAILY_RETENTION_SETTINGS = {
    **_LEADER_SETTINGS,
    "leader_lease": "2.0",
    "dispatcher_command_timeout": "5.0",
    "reload_factory_timeout": "30.0",
    "prune_cron_expr": "0 3 * * *",
    "archive_expiry_cron_expr": "0 4 * * *",
    "prune_retention_succeeded": "0s",
    "archive_retention_period": "0s",
}


def _start_leader_with_handle(
    pod: Pod,
) -> tuple[MaintenanceLeader, asyncio.Event, asyncio.Task[None]]:
    leader = MaintenanceLeader(pod.deps, pod.worker_id, pod.backend, clock=SystemClock())
    stop = asyncio.Event()
    return leader, stop, asyncio.create_task(leader.run(stop))


def _start_leader(pod: Pod) -> tuple[asyncio.Event, asyncio.Task[None]]:
    """Run the production election loop for this pod.

    Returns the stop event and the running task: a caller sets the event
    to take this pod out of the election, exactly as its shutdown does.
    """
    _leader, stop, task = _start_leader_with_handle(pod)
    return stop, task


class _VirtualUtcClock:
    """A settable UTC clock that wakes virtual-time waiters on advance."""

    def __init__(self, now: datetime) -> None:
        self.now = now
        self._changed = asyncio.Event()

    def __call__(self) -> datetime:
        return self.now

    @property
    def changed(self) -> asyncio.Event:
        return self._changed

    def advance_to(self, target: datetime) -> None:
        assert target >= self.now, f"clock cannot move backwards: {self.now} -> {target}"
        self.now = target
        changed = self._changed
        self._changed = asyncio.Event()
        changed.set()


class _RetentionSleepObserver:
    """Delegates to the production sleep while recording armed fire times."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.next_fires: list[datetime] = []
        real_sleep = sweeps._sleep_until_next_attempt  # pyright: ignore[reportPrivateUsage]  # Why: observing the loop's wait entry without replacing production semantics.

        async def observe_sleep(
            shutdown: asyncio.Event,
            next_fire: datetime,
            retry_backoff: float | None,
            *,
            tick_period_secs: float | None = None,
            demoted: asyncio.Event | None = None,
        ) -> bool:
            self.next_fires.append(next_fire)
            return await real_sleep(
                shutdown,
                next_fire,
                retry_backoff,
                tick_period_secs=tick_period_secs,
                demoted=demoted,
            )

        monkeypatch.setattr(sweeps, "_sleep_until_next_attempt", observe_sleep)

    def count_for(self, next_fire: datetime) -> int:
        return sum(1 for armed in self.next_fires if armed == next_fire)


def _install_virtual_retention_clock(
    monkeypatch: pytest.MonkeyPatch, clock: _VirtualUtcClock
) -> None:
    """Drive retention timers on *clock* rather than wall time.

    The real scheduler computes every next fire from ``_utc_now``; only the
    bounded wait's timeout clock is translated to virtual time, while shutdown
    and demotion events still wake the production waiter immediately.
    """
    real_wait_for_any = sweeps._wait_for_any  # pyright: ignore[reportPrivateUsage]  # Why: wrapping the shared waiter to advance on virtual time instead of wall time.

    async def wait_until_clock(
        *events: asyncio.Event,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors the production waiter's timeout signature.
    ) -> None:
        if any(event.is_set() for event in events):
            return
        if timeout is None:
            await real_wait_for_any(*events)
            return
        if timeout <= 0.0:
            return
        deadline = clock() + timedelta(seconds=timeout)
        while not any(event.is_set() for event in events):
            if clock() >= deadline:
                return
            await real_wait_for_any(*events, clock.changed)

    monkeypatch.setattr(sweeps, "_utc_now", clock)
    monkeypatch.setattr(sweeps, "_wait_for_any", wait_until_clock)


def _wrap_pod_pools(fleet: Fleet) -> dict[str, StatementRecordingPool]:
    proxies: dict[str, StatementRecordingPool] = {}
    for pod in fleet.pods:
        proxy = StatementRecordingPool(pod.deps.dispatcher_pool)
        pod.deps.dispatcher_pool = proxy  # type: ignore[assignment]  # Why: the statement-recording proxy delegates acquire() to the real pool and only observes SQL.
        proxies[pod.name] = proxy
    return proxies


def _lock_probes(proxy: StatementRecordingPool, lock_name: str) -> int:
    return sum(
        1
        for sql, args in proxy.statements
        if "pg_try_advisory_lock" in sql and args and args[0] == lock_name
    )


async def _seed_terminal_job(fleet: Fleet, *, tag: str) -> None:
    await fleet.fetch(
        'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, priority, "
        "scheduled_at, finished_at, tags, payload_schema_ver) "
        "VALUES ($1, $2, $3, $4::jsonb, 3, $5, $6::{schema}.job_status, 0, $7, $8, "
        "$9::text[], 1)",
        new_uuid(),
        _ACTOR,
        _QUEUE,
        '{"v": 1}',
        "transient",
        "succeeded",
        datetime.now(UTC),
        datetime.now(UTC) - timedelta(minutes=5),
        [tag],
    )


async def _seed_expired_archive_row(fleet: Fleet, *, tag: str) -> None:
    now = datetime.now(UTC)
    await fleet.fetch(
        'INSERT INTO "{schema}".jobs_archive '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, priority, "
        "scheduled_at, finished_at, archived_at, expire_at, tags, metadata, "
        "payload_schema_ver) "
        "VALUES ($1, $2, $3, $4::jsonb, 3, $5, $6::{schema}.job_status, 0, $7, $8, "
        "$9, $10, $11::text[], $12::jsonb, 1)",
        new_uuid(),
        _ACTOR,
        _QUEUE,
        '{"v": 1}',
        "transient",
        "succeeded",
        now,
        now - timedelta(days=31),
        now - timedelta(days=30),
        now - timedelta(minutes=5),
        [tag],
        "{}",
    )


async def _tagged_count(fleet: Fleet, table: str, tag: str) -> int:
    assert table in {"jobs", "jobs_archive"}
    rows = await fleet.fetch(
        f'SELECT count(*) AS n FROM "{{schema}}".{table} WHERE tags @> ARRAY[$1::text]',  # noqa: S608  # Why: table is narrowed to the two module-owned tagged tables above; the schema is the fixture identifier.
        tag,
    )
    return int(rows[0]["n"])


async def _stop_leader_silently(
    leader: MaintenanceLeader, pod: Pod, task: asyncio.Task[None]
) -> None:
    """Cancel a leader without its resign write, then clear its role flag."""

    async def _no_resign() -> bool:
        return False

    leader.resign = _no_resign  # type: ignore[method-assign]  # Why: SIGKILL leaves the lease row to lapse; suppressing only the graceful delete reproduces that.
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    pod.deps.stop_leading()


def _event_names(captured: list[dict[str, Any]], start: int = 0) -> set[str]:
    return {str(event.get("event")) for event in captured[start:]}


def _retention_liveness_entries(pod: Pod) -> set[str]:
    return {"leader.prune", "leader.archive_expiry"} & set(pod.deps.liveness.ages())


async def _elected_count(fleet: Fleet) -> int:
    return sum(1 for pod in fleet.pods if pod.deps.is_leader.is_set())


async def _leader_row(fleet: Fleet) -> object | None:
    rows = await fleet.fetch(
        'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
    )
    return rows[0]["worker_id"] if rows else None


async def test_exactly_one_pod_holds_the_leader_role(pg_dsn: str) -> None:
    """Three pods racing for the role produce one leader, not three.

    Every pod runs the same election loop and all three start at once,
    which is what a fleet does when a deployment rolls out. The database
    row is the arbiter, and it must name exactly one holder.

    Two leaders means every sweep, prune and cron tick runs twice: a
    schedule fires twice per interval, and reclaim sweeps race each
    other over the same rows.
    """
    schema = f"fleet_lead_one_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1", "pod-2", "pod-3"),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides=_LEADER_SETTINGS,
    ) as fleet:
        started = [_start_leader(fleet.pod(name)) for name in ("pod-1", "pod-2", "pod-3")]
        try:
            await wait_for_condition(
                lambda: any(pod.deps.is_leader.is_set() for pod in fleet.pods),
                description="a pod won the leader election",
                timeout=10.0,
            )
            # The role is settled once a pod holds it; the contract is
            # that no second pod ever joins it.
            elected = await _elected_count(fleet)
            assert elected == 1, (
                f"{elected} pods hold the leader role at once. Leader-only work - cron "
                "fires, reclaim sweeps, pruning - is running on every one of them, so "
                "scheduled jobs are enqueued once per leader and maintenance races "
                "itself over the same rows."
            )

            rows = await fleet.fetch('SELECT count(*) AS n FROM "{schema}".maintenance_leader')
            assert int(rows[0]["n"]) == 1, (
                f"the leader table holds {rows[0]['n']} rows; the role is a singleton and "
                "a second row means two pods can each believe they own it."
            )
        finally:
            for stop, _task in started:
                stop.set()
            await asyncio.gather(*(task for _stop, task in started))


async def test_the_role_passes_on_when_the_leader_pod_goes_away(
    pg_dsn: str,
) -> None:
    """A leader dying hands the role to a survivor without intervention.

    The leader is stopped the way a deploy or a node loss stops it: its
    loop ends and its pod leaves the fleet, with no hand-over step. A
    surviving pod must then take the role on its own.

    If it does not, maintenance stops at the next deploy and stays
    stopped - and nothing reports it, because every remaining pod is
    healthy and is not the leader. Expired leases go unreclaimed
    and cron stops firing, with the first symptom arriving hours later
    as work that never ran.
    """
    schema = f"fleet_lead_fail_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("incumbent", "successor"),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides=_LEADER_SETTINGS,
    ) as fleet:
        incumbent = fleet.pod("incumbent")
        successor = fleet.pod("successor")

        stop_a, task_a = _start_leader(incumbent)
        await wait_for_condition(
            incumbent.deps.is_leader.is_set,
            description="the incumbent won the initial election",
            timeout=10.0,
        )
        held_by = await _leader_row(fleet)
        assert held_by == incumbent.worker_id

        stop_b, task_b = _start_leader(successor)
        try:
            # The leader goes away. Nothing tells the successor to take
            # over; it has to notice for itself.
            stop_a.set()
            await task_a
            await fleet.stop_pod("incumbent", graceful=False)

            await wait_for_condition(
                successor.deps.is_leader.is_set,
                description="the surviving pod took over the leader role",
                timeout=20.0,
            )
            assert await _leader_row(fleet) == successor.worker_id, (
                "the leader row still names the pod that left the fleet. No live pod "
                "owns maintenance: sweeps, reclaims and cron have stopped, and every "
                "remaining pod reports itself healthy while they stay stopped."
            )
        finally:
            stop_b.set()
            await task_b


async def test_leader_only_maintenance_still_runs_after_a_failover(
    pg_dsn: str,
) -> None:
    """The work the role exists for continues across the hand-off.

    Holding the row is not the point; doing the maintenance is. After
    the incumbent is gone, a job orphaned by a dead pod must still be
    reclaimed - that reclaim is the fleet's only route back for work
    whose owner died, so a failover that hands over the title without
    the duties loses exactly that work.
    """
    schema = f"fleet_lead_work_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("incumbent", "successor"),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides=_SWEEPING_LEADER_SETTINGS,
    ) as fleet:
        incumbent = fleet.pod("incumbent")
        successor = fleet.pod("successor")
        await fleet.enqueue(4, actor=_ACTOR, queue=_QUEUE)

        # Work is claimed and then orphaned: its holder's lease is long
        # past and its process is gone.
        claimed = await incumbent.claim([_QUEUE], 4)
        assert len(claimed) == 4
        await fleet.fetch(
            'UPDATE "{schema}".jobs SET lock_expires_at = $1 '
            "WHERE locked_by_worker = $2 RETURNING id",
            datetime.now(UTC) - timedelta(minutes=5),
            incumbent.worker_id,
        )

        stop_a, task_a = _start_leader(incumbent)
        await wait_for_condition(
            incumbent.deps.is_leader.is_set,
            description="the incumbent won the initial election",
            timeout=10.0,
        )
        stop_a.set()
        await task_a
        await fleet.stop_pod("incumbent", graceful=False)

        stop_b, task_b = _start_leader(successor)
        try:
            await wait_for_condition(
                successor.deps.is_leader.is_set,
                description="the surviving pod took over the leader role",
                timeout=20.0,
            )

            async def _orphans_recovered() -> bool:
                rows = await fleet.fetch(
                    'SELECT count(*) AS n FROM "{schema}".jobs '
                    "WHERE status = 'running' AND locked_by_worker = $1",
                    incumbent.worker_id,
                )
                return int(rows[0]["n"]) == 0

            await wait_for_condition(
                _orphans_recovered,
                description=(
                    "the new leader's sweeps reclaimed the jobs orphaned by the pod that "
                    "died holding them"
                ),
                timeout=30.0,
            )
        finally:
            stop_b.set()
            await task_b


async def test_losing_an_election_is_not_reported_as_a_failure(
    pg_dsn: str,
) -> None:
    """Followers are the normal case and must not look like broken pods.

    In any fleet larger than one, most pods are followers all the time.
    If losing an election surfaced as an error - a raised exception, a
    loop that gives up - then the bigger the fleet the noisier it is
    while perfectly healthy, and the operator learns to discount the
    signal that would tell them something real.

    The observable contract is modest and exact: the follower's election
    loop keeps running, stays ready to take over, and reports itself as
    not-leader rather than as failed.
    """
    schema = f"fleet_lead_follow_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("winner", "follower"),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides=_LEADER_SETTINGS,
    ) as fleet:
        winner = fleet.pod("winner")
        follower = fleet.pod("follower")

        stop_a, task_a = _start_leader(winner)
        await wait_for_condition(
            winner.deps.is_leader.is_set,
            description="the first pod won the election",
            timeout=10.0,
        )

        stop_b, task_b = _start_leader(follower)
        try:
            # Give the follower's loop several election attempts against
            # a healthy incumbent, then require it to be alive and well.
            await wait_for_condition(
                lambda: task_b.done() or follower.deps.is_leader.is_set() is False,
                description="the follower's election loop completed an attempt",
                timeout=10.0,
            )

            assert not task_b.done(), (
                "the follower's election loop exited while another pod held the role. A "
                "pod that stops running its election on losing one can never take over, "
                f"so the fleet has no successor: {task_b.exception()!r}"
            )
            assert not follower.deps.is_leader.is_set(), (
                "both pods believe they are leader, so leader-only maintenance is running twice."
            )

            # The proof that losing was harmless: this pod can still win.
            stop_a.set()
            await task_a
            await fleet.stop_pod("winner", graceful=False)
            await wait_for_condition(
                follower.deps.is_leader.is_set,
                description="the follower took the role once it was free",
                timeout=20.0,
            )
        finally:
            stop_b.set()
            await task_b


async def test_three_leader_daily_retention_parks_followers_and_bounds_failover_catchup(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three real leaders share one daily retention schedule in PostgreSQL.

    Phase 1 proves steady-state: one elected leader archives terminal jobs
    and deletes expired archive rows at 03:00/04:00 UTC while both parked
    followers probe no retention lock and register no retention liveness.
    Phase 2 proves a failover spanning the next day's 03:00 fire catches up
    inside the derived failover window and records the INFO catch-up event.
    Phase 3 proves a daytime rolling handover at 14:00 does not run the
    missed fire off-window and leaves newly eligible rows untouched.
    """
    schema = f"fleet_retention_{new_base62()}".lower()
    day1_0300 = datetime(2026, 1, 2, 3, 0, 0, tzinfo=UTC)
    day1_0400 = datetime(2026, 1, 2, 4, 0, 0, tzinfo=UTC)
    day1_after_0400 = datetime(2026, 1, 2, 4, 0, 10, tzinfo=UTC)
    day2_0300 = datetime(2026, 1, 3, 3, 0, 0, tzinfo=UTC)
    day2_0400 = datetime(2026, 1, 3, 4, 0, 0, tzinfo=UTC)
    day2_after_0400 = datetime(2026, 1, 3, 4, 0, 10, tzinfo=UTC)
    day3_0300 = datetime(2026, 1, 4, 3, 0, 0, tzinfo=UTC)
    day3_0400 = datetime(2026, 1, 4, 4, 0, 0, tzinfo=UTC)
    clock = _VirtualUtcClock(datetime(2026, 1, 2, 2, 59, 0, tzinfo=UTC))
    _install_virtual_retention_clock(monkeypatch, clock)
    observer = _RetentionSleepObserver(monkeypatch)
    lock_prune = schema_lock_name("prune", schema)
    lock_archive = schema_lock_name("archive_expiry", schema)
    missed_events = {
        "prune-fire-missed-leaderless",
        "archive-expiry-fire-missed-leaderless",
    }
    catchup_events = {"prune-fire-catchup", "archive-expiry-fire-catchup"}

    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1", "pod-2", "pod-3"),
        actors=((_ACTOR, _QUEUE),),
        settings_overrides=_DAILY_RETENTION_SETTINGS,
    ) as fleet:
        proxies = _wrap_pod_pools(fleet)
        runners = {pod.name: _start_leader_with_handle(pod) for pod in fleet.pods}
        tasks = [task for _leader, _stop, task in runners.values()]

        phase1_terminal = "fleet-retention-phase1-terminal"
        phase1_expired = "fleet-retention-phase1-archive"
        phase2_terminal = "fleet-retention-phase2-terminal"
        phase2_expired = "fleet-retention-phase2-archive"
        phase3_terminal = "fleet-retention-phase3-terminal"
        phase3_expired = "fleet-retention-phase3-archive"

        with structlog.testing.capture_logs() as captured:
            try:
                await wait_for_condition(
                    lambda: any(pod.deps.is_leader.is_set() for pod in fleet.pods),
                    description="a pod won the initial leader election",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: (
                        observer.count_for(day1_0300) >= 1 and observer.count_for(day1_0400) >= 1
                    ),
                    description="the leader's retention loops armed their daily waits",
                    timeout=10.0,
                )
                leader_row = await _leader_row(fleet)
                leader_pod = next(pod for pod in fleet.pods if pod.worker_id == leader_row)
                followers = [pod for pod in fleet.pods if pod is not leader_pod]

                # Phase 1: a daily fire at 03:00 archives terminal rows; the
                # 04:00 archive-expiry fire deletes expired archive rows.
                await _seed_terminal_job(fleet, tag=phase1_terminal)
                await _seed_expired_archive_row(fleet, tag=phase1_expired)

                clock.advance_to(day1_0300)
                await wait_for_condition(
                    lambda: _terminal_job_archived(fleet, phase1_terminal),
                    description="the 03:00 leader archived the phase1 terminal job",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: observer.count_for(day2_0300) >= 1,
                    description="the prune loop armed the next day's fire",
                    timeout=10.0,
                )

                clock.advance_to(day1_after_0400)
                await wait_for_condition(
                    lambda: _archive_rows_expired(fleet, phase1_terminal, phase1_expired),
                    description="the 04:00 leader deleted expired archive rows",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: observer.count_for(day2_0400) >= 1,
                    description="the archive-expiry loop armed the next day's fire",
                    timeout=10.0,
                )

                assert {"prune-completed", "archive-expiry-completed"} <= _event_names(captured)
                assert _lock_probes(proxies[leader_pod.name], lock_prune) >= 1
                assert _lock_probes(proxies[leader_pod.name], lock_archive) >= 1
                for follower in followers:
                    assert _lock_probes(proxies[follower.name], lock_prune) == 0, (
                        f"follower {follower.name} probed the prune advisory lock"
                    )
                    assert _lock_probes(proxies[follower.name], lock_archive) == 0, (
                        f"follower {follower.name} probed the archive-expiry advisory lock"
                    )
                    assert _retention_liveness_entries(follower) == set()
                for pod in fleet.pods:
                    assert pod.deps.liveness.stale() == []
                assert not (_event_names(captured) & missed_events)

                # Phase 2: the leader disappears before the next day's 03:00
                # fire. A survivor wins the lapsed lease at 03:00:30 and
                # catches up the fire inside the failover window.
                clock.advance_to(datetime(2026, 1, 3, 2, 59, 55, tzinfo=UTC))
                phase2_log_start = len(captured)
                old_leader, _old_stop, old_task = runners[leader_pod.name]
                await _stop_leader_silently(old_leader, leader_pod, old_task)

                clock.advance_to(datetime(2026, 1, 3, 3, 0, 30, tzinfo=UTC))
                await _seed_terminal_job(fleet, tag=phase2_terminal)
                await _seed_expired_archive_row(fleet, tag=phase2_expired)

                await wait_for_condition(
                    lambda: _new_leader_is_not(fleet, leader_pod.worker_id),
                    description="a surviving pod won the lapsed leader lease",
                    timeout=15.0,
                )
                survivor_row = await _leader_row(fleet)
                survivor = next(pod for pod in fleet.pods if pod.worker_id == survivor_row)
                remaining = [
                    pod for pod in fleet.pods if pod is not leader_pod and pod is not survivor
                ]
                assert len(remaining) == 1
                remaining_follower = remaining[0]

                await wait_for_condition(
                    lambda: _terminal_job_archived(fleet, phase2_terminal),
                    description="the survivor caught up and archived the phase2 terminal job",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: (
                        observer.count_for(day3_0300) >= 1 and observer.count_for(day2_0400) >= 2
                    ),
                    description="the survivor's retention loops decided their next waits",
                    timeout=10.0,
                )

                phase2_events = captured[phase2_log_start:]
                catchups = [
                    event for event in phase2_events if event.get("event") == "prune-fire-catchup"
                ]
                assert len(catchups) == 1, f"expected one prune catch-up; got {phase2_events!r}"
                assert catchups[0]["scheduled_fire"] == "2026-01-03T03:00:00+00:00"
                assert catchups[0]["delay_secs"] == 30.0
                assert "prune-completed" in _event_names(captured, phase2_log_start)
                assert _lock_probes(proxies[remaining_follower.name], lock_prune) == 0
                assert _lock_probes(proxies[remaining_follower.name], lock_archive) == 0
                assert _retention_liveness_entries(remaining_follower) == set()
                assert not (_event_names(captured, phase2_log_start) & missed_events)

                # The survivor runs the normal 04:00 archive-expiry fire before
                # the daytime handover, so the 14:00 rotation is outside every
                # scheduled fire's failover window.
                clock.advance_to(day2_after_0400)
                await wait_for_condition(
                    lambda: _archive_rows_expired(fleet, phase2_terminal, phase2_expired),
                    description="the survivor ran its 04:00 archive-expiry sweep",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: observer.count_for(day3_0400) >= 1,
                    description="the archive-expiry loop armed the next day's fire",
                    timeout=10.0,
                )

                # Phase 3: daytime rolling handover at 14:00. The third pod
                # receives leadership outside the failover window, so it must
                # not catch up 03:00/04:00 or touch newly eligible rows.
                clock.advance_to(datetime(2026, 1, 3, 14, 0, 0, tzinfo=UTC))
                await _seed_terminal_job(fleet, tag=phase3_terminal)
                await _seed_expired_archive_row(fleet, tag=phase3_expired)
                phase3_log_start = len(captured)

                _survivor_leader, survivor_stop, survivor_task = runners[survivor.name]
                survivor_stop.set()
                await asyncio.wait_for(survivor_task, timeout=10.0)
                survivor.deps.stop_leading()

                await wait_for_condition(
                    lambda: _leader_is(fleet, remaining_follower.worker_id),
                    description="the third pod received leadership at 14:00",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: (
                        observer.count_for(day3_0300) >= 2 and observer.count_for(day3_0400) >= 2
                    ),
                    description="the third pod's retention loops armed without a catch-up",
                    timeout=10.0,
                )

                assert _lock_probes(proxies[remaining_follower.name], lock_prune) == 0
                assert _lock_probes(proxies[remaining_follower.name], lock_archive) == 0
                assert _retention_liveness_entries(remaining_follower) == set()
                assert await _tagged_count(fleet, "jobs", phase3_terminal) == 1
                assert await _tagged_count(fleet, "jobs_archive", phase3_terminal) == 0
                assert await _tagged_count(fleet, "jobs_archive", phase3_expired) == 1
                phase3_events = _event_names(captured, phase3_log_start)
                assert not (phase3_events & catchup_events)
                assert not (phase3_events & missed_events)
                for pod in fleet.pods:
                    assert pod.deps.liveness.stale() == []
            finally:
                for _leader, stop, _task in runners.values():
                    stop.set()
                try:
                    results = await asyncio.wait_for(
                        asyncio.gather(*tasks, return_exceptions=True), timeout=5.0
                    )
                except TimeoutError:
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    results = await asyncio.wait_for(
                        asyncio.gather(*tasks, return_exceptions=True), timeout=5.0
                    )
                for result in results:
                    if isinstance(result, BaseException) and not isinstance(
                        result, asyncio.CancelledError
                    ):
                        raise result


async def _terminal_job_archived(fleet: Fleet, tag: str) -> bool:
    return await _tagged_count(fleet, "jobs", tag) == 0 and (
        await _tagged_count(fleet, "jobs_archive", tag) == 1
    )


async def _archive_rows_expired(fleet: Fleet, *tags: str) -> bool:
    for tag in tags:
        if await _tagged_count(fleet, "jobs_archive", tag) != 0:
            return False
    return True


async def _new_leader_is_not(fleet: Fleet, worker_id: object) -> bool:
    leader_row = await _leader_row(fleet)
    return leader_row is not None and leader_row != worker_id


async def _leader_is(fleet: Fleet, worker_id: object) -> bool:
    return await _leader_row(fleet) == worker_id
