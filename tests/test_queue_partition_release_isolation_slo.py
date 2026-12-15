"""Prove tenant isolation through the shipped worker loops on PostgreSQL.

A noisy tenant holds its whole per-partition budget behind a 100x pending
backlog while a healthy tenant drains timed jobs. Baseline and contended fleets
run paired rounds with independent workers, pools, and DI scopes. The median
per-pair healthy throughput ratio must be at least 95%, no noisy row may be
claimed and denied, and the noisy backlog must remain pending.

The test is ``load_sensitive`` because its throughput assertion requires the
serial load lane. Its denial and backlog assertions are deterministic.
"""

from __future__ import annotations

import asyncio
import statistics
import time
from collections.abc import Sequence
from datetime import timedelta

import pytest

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq._ids import new_base62
from taskq.actor import ActorRef
from taskq.backend._protocol import JobId, JobRow
from taskq.backend.clock import Clock, SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.ratelimit._provider import register_rate_limit_registry
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.worker.queue_caps import refresh_subscribed_queue_caps
from taskq.worker.queue_ops import set_queue_max_concurrent_per_key, set_queue_mode
from taskq.worker.run import di_consumer_loop, producer_loop
from tests._di_scopes import BootstrappedScopes
from tests._dispatch_admission import MarkerPayload
from tests._fleet import Fleet, Pod, fleet_actor_config, open_fleet

pytestmark = [pytest.mark.integration, pytest.mark.load_sensitive]

_QUEUE = "release_isolation_q"
_ACTOR = "release_isolation_actor"
_HEALTHY_KEY = "tenant_healthy"
_NOISY_KEY = "tenant_noisy"
_PARTITION_BUDGET = 4
_LEASE = timedelta(minutes=10)

#: Measured healthy jobs per run. Large enough that a run's rate is a rate and
#: not a scheduler hiccup, small enough that warm-up plus the paired rounds
#: stay inside a load lane's budget.
_HEALTHY_JOBS = 100
#: "100x noisy-neighbour pending backlog", the acceptance criterion's shape.
_NOISY_MULTIPLIER = 100
#: One healthy job per consumer is in flight at a time, and the tenant's
#: budget equals the consumer count: the healthy tenant never denies its own
#: claims, so the only pressure on its throughput is the noisy neighbour.
_CONCURRENCY = 4
_RUN_CEILING_SECONDS = 120.0
#: One unit of healthy work per job (see the module docstring). Fifty
#: milliseconds makes the body the dominant term of a per-job cycle that also
#: pays a claim round, the DI-resolved admission and a terminal write, so the
#: comparison reads isolation rather than the loop's fixed cost.
_JOB_BODY_SECONDS = 0.05
#: Paired rounds: both fleets run a round at the same time, so an idle or a
#: busy moment on the host is paid by both sides of the pair, and the verdict
#: is the median of the pairs' ratios. Seven keeps the median an observed pair
#: (not an average of two) and gives the median enough samples to resolve a 5%
#: band on a shared host, while staying inside a load lane's budget.
_PAIRED_ROUNDS = 7
#: The measured run is seconds long, but the heartbeat loop that renews
#: reservation leases (and the LISTEN listener that would also wake the
#: producer) is not part of this composition: the holder pod's slot leases
#: must therefore outlive the measurement on their own, or the saturated
#: partition would free itself mid-run and admit the backlog.
_LOCK_LEASE_SECONDS = "600"
#: The release criterion: paired healthy throughput at or above 95%.
_MIN_THROUGHPUT_RATIO = 0.95


async def _configure_partitioned_queue(fleet: Fleet) -> None:
    pod = fleet.pod("worker")
    async with pod.deps.worker_pool.acquire() as conn:
        await set_queue_mode(conn, _QUEUE, "round_robin", schema=fleet.schema)
        await set_queue_max_concurrent_per_key(conn, _QUEUE, _PARTITION_BUDGET, schema=fleet.schema)


async def _publish_admission_policy(fleet: Fleet, pod: Pod) -> RateLimitRegistry:
    """The worker's real config refresh for the queue it consumes."""
    registry = RateLimitRegistry()
    await refresh_subscribed_queue_caps(
        pod.deps.worker_pool,
        registry,
        [_QUEUE],
        lease=_LEASE,
        schema=fleet.schema,
        acquire_timeout=30.0,
    )
    return registry


class _HealthyJobHandler:
    """The healthy tenant's job body: one unit of timed work, then a stamp.

    Completions are keyed by job id rather than appended to a run-wide list,
    so a round's rate is read from exactly its own batch whether or not
    another batch's rows are still in flight.
    """

    def __init__(self) -> None:
        self.completed: dict[JobId, float] = {}

    async def run(self, payload: MarkerPayload, ctx: JobContext[MarkerPayload]) -> None:
        del payload
        await asyncio.sleep(_JOB_BODY_SECONDS)
        self.completed[ctx.job_id] = time.monotonic()


class _HeldJobHandler:
    """The noisy tenant's job body: it never finishes during the measurement.

    Every job it starts is held until the test releases the handler, which is
    what keeps the partition at its budget the way a genuinely long-running
    tenant would. ``holding`` latches when the whole budget is in bodies, so
    the scenario waits on committed slot rows rather than on a sleep.
    """

    def __init__(self) -> None:
        self.holding = asyncio.Event()
        self.release = asyncio.Event()
        self.started = 0

    async def run(self, payload: MarkerPayload, ctx: JobContext[MarkerPayload]) -> None:
        del payload, ctx
        self.started += 1
        if self.started == _PARTITION_BUDGET:
            self.holding.set()
        await self.release.wait()


class _WorkerLoops:
    """One pod's production worker composition, running.

    ``_main`` spawns exactly this: one ``producer_loop`` and
    ``max_concurrency`` ``di_consumer_loop``s over one shared ``local_queue``
    bounded by ``max_concurrency`` and one ``slot_freed_event``, each consumer
    dispatching through the pod's DI scope chain. The loops are the shipped
    functions, so the claim rounds, the producer's slot arithmetic, the
    admission path and the terminal writes measured here are the ones a live
    worker runs. What a fleet pod does not own is ``_main``'s private shutdown
    event and its process-global signal handlers (see ``tests/_fleet.py``):
    stopping is therefore driven through ``deps.producer_stop_event``, the
    event the graceful-shutdown orchestrator sets at draining entry.
    """

    def __init__(
        self,
        *,
        pod: Pod,
        handler: _HealthyJobHandler | _HeldJobHandler,
        registry: RateLimitRegistry,
    ) -> None:
        self._pod = pod
        self._handler = handler
        self._registry = registry
        self._scopes: BootstrappedScopes | None = None
        self._tasks: list[asyncio.Task[None]] = []

    async def __aenter__(self) -> _WorkerLoops:
        di_registry = ProviderRegistry()
        register_rate_limit_registry(di_registry, self._registry)
        # di_consumer_loop resolves the Clock from the PROCESS scope instead
        # of constructing one, so the chain must carry it (`_main` bootstraps
        # the same provider before spawning its consumers).
        di_registry.register_value(Clock, Scope.PROCESS, SystemClock())
        self._scopes = await BootstrappedScopes(
            di_registry, settings=self._pod.deps.settings
        ).__aenter__()
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self._scopes is not None, "_WorkerLoops used outside its context manager"
        try:
            assert not self._tasks, "loops left running: join them before leaving the composition"
        finally:
            await self._scopes.__aexit__(*exc)

    def start(self) -> None:
        """Spawn the producer and every consumer, the way ``_main`` does."""
        assert self._scopes is not None, "loops started outside the context manager"
        assert not self._tasks, "this pod's loops are already running"
        pod = self._pod
        deps = pod.deps
        settings = deps.settings
        # A fresh event per run: this composition's stop is the shutdown
        # orchestration's own signal, so nothing else may have pre-set it.
        deps.producer_stop_event = asyncio.Event()
        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
        slot_freed = asyncio.Event()
        actor_ref: ActorRef[MarkerPayload, None] = ActorRef(
            name=_ACTOR,
            queue=_QUEUE,
            fn=self._handler.run,
            wants_ctx=True,
            dependencies={},
            payload_type=MarkerPayload,
            result_adapter=None,  # type: ignore[arg-type]  # Why: test-only; the dispatch path never reads the adapter for these outcomes.
            retry=fleet_actor_config().retry,
            result_ttl=None,
        )
        enqueuer = SubJobEnqueuer(
            backend=pod.backend, loop_scope_resolved=None, worker_pool=deps.worker_pool
        )
        scopes = self._scopes
        self._tasks = [
            asyncio.create_task(
                producer_loop(
                    deps,
                    local_queue,
                    pod.shutdown_event,
                    deps.producer_stop_event,
                    backend=pod.backend,
                    worker_id=pod.worker_id,
                    slot_freed_event=slot_freed,
                ),
                name=f"{pod.name}.producer",
            )
        ]
        for index in range(settings.max_concurrency):
            self._tasks.append(
                asyncio.create_task(
                    di_consumer_loop(
                        deps,
                        local_queue,
                        pod.shutdown_event,
                        backend=pod.backend,
                        worker_id=pod.worker_id,
                        registry=scopes.registry,
                        process_scope=scopes.process_scope,
                        thread_scope=scopes.thread_scope,
                        loop_scope=scopes.loop_scope,
                        actor_registry={_ACTOR: actor_ref},
                        enqueuer=enqueuer,
                        slot_freed_event=slot_freed,
                    ),
                    name=f"{pod.name}.consumer-{index}",
                )
            )

    def raise_if_stopped(self) -> None:
        """Surface a loop that died on its own.

        A consumer that crashed mid-run silently costs the completion count
        the rate is measured on, and the producer's death stops the batch
        from ever completing, so neither may read as a slow run.
        """
        for task in self._tasks:
            if not task.done():
                continue
            if task.cancelled():
                raise AssertionError(f"{task.get_name()} was cancelled mid-run")
            exception = task.exception()
            if exception is not None:
                raise exception
            raise AssertionError(f"{task.get_name()} exited before the measurement finished")

    def stop_claiming(self) -> None:
        """Signal the stop the graceful-shutdown orchestrator sets at draining entry."""
        self._pod.deps.producer_stop_event.set()

    async def wait_closed(self) -> None:
        """Join every loop this composition started.

        Bounded: a loop that never returned would otherwise hang the test
        instead of failing it with the composition still up.
        """
        tasks, self._tasks = self._tasks, []
        async with asyncio.timeout(60.0):
            await asyncio.gather(*tasks)


async def _seed_noisy_backlog(fleet: Fleet, count: int) -> None:
    """Put *count* due noisy jobs behind the saturated partition.

    One statement rather than *count* enqueues: the backlog's existence is
    fixture state, and the behaviour under test is the claim's treatment of
    it, which runs through the production path below. The statistics refresh
    afterwards stands in for the autovacuum every real backlog passes through;
    without it the measurement would be of a table whose planner estimates
    describe a population that never existed.
    """
    await fleet.fetch(
        'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, "
        "fairness_key, scheduled_at) "
        "SELECT gen_random_uuid(), $1, $2, jsonb_build_object('marker', 'noisy'), "
        "'pending', 3, 'transient', $3, clock_timestamp() - interval '1 second' "
        "FROM generate_series(1, $4)",
        _ACTOR,
        _QUEUE,
        _NOISY_KEY,
        count,
    )
    async with fleet.pod("worker").deps.worker_pool.acquire() as conn:
        await conn.execute(f'ANALYZE "{fleet.schema}".jobs')


async def _saturate_noisy_partition(
    loops: _WorkerLoops, fleet: Fleet, holder: Pod, handler: _HeldJobHandler
) -> None:
    """Hold the noisy partition's whole budget, through the holder's own loops.

    The slot rows these admissions write are what the claim-time damper reads,
    so the measurement is only meaningful once they are committed - which is
    what the handler's own latch (every held job entered its body) and the
    row-level ledger below establish. The rows are read back from PostgreSQL
    rather than from the harness: they must be running under the holder pod's
    own identity, which is what a never-held partition having its full budget
    looks like in the table the damper queries.
    """
    ids = set(
        await fleet.enqueue(_PARTITION_BUDGET, actor=_ACTOR, queue=_QUEUE, fairness_key=_NOISY_KEY)
    )
    deadline = time.monotonic() + 30.0
    while not handler.holding.is_set() and time.monotonic() < deadline:
        loops.raise_if_stopped()
        await asyncio.sleep(0.05)
    running = set(await fleet.rows_locked_by(holder.worker_id))
    assert running == ids, (
        "the noisy tenant's first jobs must all be claimable and running under the "
        f"holder pod: a never-held partition has its full budget of {_PARTITION_BUDGET}, "
        "so anything short of that means the holder's producer or consumers did not "
        f"take them (running={sorted(map(str, running))}, "
        f"started={handler.started}, denied={await _noisy_denials(fleet)}, "
        f"states={await _noisy_states(fleet)!r})"
    )


def _run_rate(completed: list[float]) -> float:
    """Healthy completions per second across one run's measured span.

    The span runs from the first completion to the last, so the ramp before
    the first and the harness's last observation are not charged to the rate.
    The smooth figure is deliberate: a per-window median quantizes to whole
    completions per window (5 versus 6 is a 17% step) and cannot resolve a 5%
    criterion at this run length, while the paired median over repeated
    rounds already carries the robustness the median was for.
    """
    return (len(completed) - 1) / (completed[-1] - completed[0])


async def _drain_healthy_batch(
    loops: _WorkerLoops, handler: _HealthyJobHandler, job_ids: Sequence[JobId]
) -> float:
    """Wait for one healthy batch to complete and report its rate.

    The composition runs for the whole measurement, as a worker's loops do,
    so a batch is an enqueue and a wait: the stamps come from the actor body
    and a batch reads only its own ids. Only the healthy tenant's completions
    are timed, so a noisy row claimed into a consumer slot - the regression
    this SLO exists to catch - shows up as lost time and nothing else.
    """
    deadline = time.monotonic() + _RUN_CEILING_SECONDS
    while True:
        stamps = [handler.completed[job_id] for job_id in job_ids if job_id in handler.completed]
        if len(stamps) == len(job_ids):
            return _run_rate(sorted(stamps))
        loops.raise_if_stopped()
        assert time.monotonic() < deadline, (
            f"the healthy tenant completed only {len(stamps)}/{len(job_ids)} jobs within "
            f"{_RUN_CEILING_SECONDS:.0f}s; raise the ceiling or reduce _HEALTHY_JOBS "
            "before trusting the rate below"
        )
        await asyncio.sleep(0.02)


async def _noisy_denials(fleet: Fleet) -> int:
    rows = await fleet.fetch(
        'SELECT count(*) AS n FROM "{schema}".jobs '  # Why: the schema is the fleet fixture's own identifier; the value is bound.
        "WHERE fairness_key = $1 AND rate_limit_blocked_count > 0",
        _NOISY_KEY,
    )
    return int(rows[0]["n"])


async def _noisy_states(fleet: Fleet) -> dict[str, int]:
    rows = await fleet.fetch(
        'SELECT status, count(*) AS n FROM "{schema}".jobs '  # Why: the schema is the fleet fixture's own identifier; the value is bound.
        "WHERE fairness_key = $1 GROUP BY status ORDER BY status",
        _NOISY_KEY,
    )
    return {str(row["status"]): int(row["n"]) for row in rows}


async def _paired_healthy_rates(
    baseline: Fleet,
    baseline_loops: _WorkerLoops,
    baseline_handler: _HealthyJobHandler,
    contended: Fleet,
    contended_loops: _WorkerLoops,
    contended_handler: _HealthyJobHandler,
) -> tuple[float, float]:
    """Measure both fleets' healthy throughput in one wall-clock window.

    Both batches are enqueued before either drain starts and both drains are
    awaited together, so the two rates describe the same window: ambient host
    load (other processes, a GC pause, a network blip) lands on both sides of
    the pair instead of being attributed to whichever side happened to run
    when the host was quiet. This is what makes the median of the pairs'
    ratios a comparison of the two fleets rather than of two moments.
    """
    baseline_ids = await _enqueue_healthy_batch(baseline)
    contended_ids = await _enqueue_healthy_batch(contended)
    baseline_rate, contended_rate = await asyncio.gather(
        _drain_healthy_batch(baseline_loops, baseline_handler, baseline_ids),
        _drain_healthy_batch(contended_loops, contended_handler, contended_ids),
    )
    return baseline_rate, contended_rate


async def _enqueue_healthy_batch(fleet: Fleet) -> list[JobId]:
    return await fleet.enqueue(_HEALTHY_JOBS, actor=_ACTOR, queue=_QUEUE, fairness_key=_HEALTHY_KEY)


@pytest.mark.slow
async def test_a_noisy_tenant_holding_its_budget_costs_the_healthy_one_under_5_percent(
    pg_dsn: str,
) -> None:
    """The release's second acceptance criterion, measured end to end."""
    baseline_schema = f"release_isolation_base_{new_base62()}".lower()
    contended_schema = f"release_isolation_noisy_{new_base62()}".lower()
    settings_overrides = {
        "TASKQ_MAX_CONCURRENCY": str(_CONCURRENCY),
        "TASKQ_LOCK_LEASE": _LOCK_LEASE_SECONDS,
        # The real producer claims from the queues its settings subscribe it
        # to, and this fleet serves exactly one.
        "TASKQ_QUEUES": _QUEUE,
        # Poll-only dispatch at a test cadence. The shipped wake path is a PG
        # LISTEN connection, which a fleet pod does not own (``tests/_fleet``
        # starts no notify listener); the poll fallback is a setting the
        # composition itself reads. Fifty milliseconds bounds a fresh batch's
        # first claim without busy-polling, and the saturated steady state is
        # driven by the producer's ``slot_freed`` wake either way.
        "TASKQ_NOTIFY_ENABLED": "false",
        "TASKQ_POLL_INTERVAL": "0.05",
    }
    async with (
        open_fleet(
            pg_dsn,
            schema=baseline_schema,
            pods=("worker",),
            actors=((_ACTOR, _QUEUE),),
            settings_overrides=settings_overrides,
        ) as baseline,
        open_fleet(
            pg_dsn,
            schema=contended_schema,
            pods=("worker", "holder"),
            actors=((_ACTOR, _QUEUE),),
            settings_overrides=settings_overrides,
        ) as contended,
    ):
        await _configure_partitioned_queue(baseline)
        await _configure_partitioned_queue(contended)
        baseline_worker = baseline.pod("worker")
        contended_worker = contended.pod("worker")
        holder = contended.pod("holder")
        baseline_handler = _HealthyJobHandler()
        contended_handler = _HealthyJobHandler()
        holder_handler = _HeldJobHandler()
        baseline_registry = await _publish_admission_policy(baseline, baseline_worker)
        contended_registry = await _publish_admission_policy(contended, contended_worker)
        holder_registry = await _publish_admission_policy(contended, holder)
        async with (
            _WorkerLoops(
                pod=baseline_worker, handler=baseline_handler, registry=baseline_registry
            ) as baseline_loops,
            _WorkerLoops(
                pod=contended_worker, handler=contended_handler, registry=contended_registry
            ) as contended_loops,
            _WorkerLoops(
                pod=holder, handler=holder_handler, registry=holder_registry
            ) as holder_loops,
        ):
            try:
                baseline_loops.start()
                # The holder takes its budget before the contended worker's
                # loops exist: a never-held partition is claimable by any pod
                # serving the queue, so starting the healthy worker first
                # would let it claim the noisy tenant's first jobs for its own
                # handler and quietly dissolve the scenario.
                holder_loops.start()
                await _saturate_noisy_partition(holder_loops, contended, holder, holder_handler)
                await _seed_noisy_backlog(contended, _HEALTHY_JOBS * _NOISY_MULTIPLIER)
                denied_before = await _noisy_denials(contended)
                contended_loops.start()
                # One unmeasured round with both fleets running together: the
                # first run on a fresh schema pays cold caches and first-use
                # paths that have nothing to do with the tenant under test.
                await _paired_healthy_rates(
                    baseline,
                    baseline_loops,
                    baseline_handler,
                    contended,
                    contended_loops,
                    contended_handler,
                )
                paired_ratios: list[float] = []
                baseline_rates: list[float] = []
                contended_rates: list[float] = []
                for _ in range(_PAIRED_ROUNDS):
                    baseline_rate, contended_rate = await _paired_healthy_rates(
                        baseline,
                        baseline_loops,
                        baseline_handler,
                        contended,
                        contended_loops,
                        contended_handler,
                    )
                    baseline_rates.append(baseline_rate)
                    contended_rates.append(contended_rate)
                    paired_ratios.append(contended_rate / baseline_rate)
                denied = await _noisy_denials(contended) - denied_before
                states = await _noisy_states(contended)
            finally:
                # Order matters: silence every producer before the held budget
                # is released, or the holder would refill its freed slots from
                # the noisy backlog and the untouched-backlog oracle below
                # would read a different population than the measured one.
                holder_loops.stop_claiming()
                baseline_loops.stop_claiming()
                contended_loops.stop_claiming()
                holder_handler.release.set()
                await asyncio.gather(
                    holder_loops.wait_closed(),
                    baseline_loops.wait_closed(),
                    contended_loops.wait_closed(),
                )

    assert denied == 0, (
        f"{denied} noisy-partition rows were claimed and denied while the healthy "
        "tenant drained: the claim-time partition damper is not holding them out "
        "of the consumer pool, so every one of them burned a consumer turn the "
        "healthy tenant needed"
    )
    expected_pending = _HEALTHY_JOBS * _NOISY_MULTIPLIER
    assert states.get("pending") == expected_pending, (
        "the noisy backlog must stay untouched in the pending pool: a claimed "
        "noisy row leaves it as scheduled and re-enters later, which is the "
        f"claim/deny churn the damper exists to avoid; states={states!r}"
    )
    ratio = statistics.median(paired_ratios)
    assert ratio >= _MIN_THROUGHPUT_RATIO, (
        f"paired healthy-partition throughput fell to {ratio:.1%} of baseline "
        f"(per-pair ratios={[round(r, 3) for r in paired_ratios]} from baseline "
        f"rates={[round(r, 1) for r in baseline_rates]} jobs/s and contended "
        f"rates={[round(r, 1) for r in contended_rates]} jobs/s) "
        f"under a {_NOISY_MULTIPLIER}x noisy-neighbour backlog whose partition was at "
        f"its {_PARTITION_BUDGET}-slot budget. The release criterion is "
        f"{_MIN_THROUGHPUT_RATIO:.0%}: a tenant that reaches its own budget must not "
        "slow an unrelated tenant sharing the queue, or per-tenant isolation is a "
        "label rather than a bound."
    )
