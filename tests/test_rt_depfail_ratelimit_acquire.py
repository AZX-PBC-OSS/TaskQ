"""adversarial-review pin: dependency-failure posture of the Redis rate-limit acquire path.

Constitution: fail closed where a check cannot complete; a degraded outcome
must be distinguishable, never a silent wrong answer. An infrastructure
outage (Redis unreachable) during rate-limit acquisition is not a job
outcome - burning the job's retry budget and persisting the Redis error as
the job's ``error_message`` is the misattribution class.
"""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest
import redis
import redis.asyncio as redis_async
import structlog.testing
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from pydantic import BaseModel, ConfigDict

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.constants import RATE_LIMIT_REDIS_TRANSIENT_RETRY_ATTEMPTS
from taskq.context import JobContext
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit.refs import KeyedRateLimitRef
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.testing.actor import FakeBackend, StubActorConfig, as_backend
from taskq.testing.clock import FakeClock
from taskq.testing.jobs import make_job_row
from taskq.testing.otel import counter_data_points
from taskq.worker.dispatch import dispatch_one_job
from tests._di_scopes import bootstrap_scopes, make_scopes
from tests._ratelimit_pool_doubles import RecordingCheckoutPool

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()

_ACTOR_RUNS = [0]


class _Payload(BaseModel):
    value: int = 0

    model_config = ConfigDict(extra="forbid")


class _FakeWorkerDeps:
    def __init__(self) -> None:
        self.active_jobs = None
        self.worker_pool: Any = None
        self.slot_pool: Any = None
        self.settings = WorkerSettings.load_from_dict(
            {"TASKQ_PG_DSN": "postgresql://taskq:taskq@127.0.0.1:1/taskq"}
        )
        self.settings.worker_group = "default"
        self.redis_client: Any = None
        self.progress_buffers: dict[Any, Any] = {}
        self.disowned_jobs: set[UUID] = set()


class _ScopeStack:
    def __init__(self, registry: ProviderRegistry) -> None:
        self.registry = registry

    async def __aenter__(self) -> "_ScopeStack":
        self.registry.validate()
        scopes = make_scopes(self.registry)
        self.process_scope, self.thread_scope, self.loop_scope = scopes
        await bootstrap_scopes(self.registry, *scopes)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        await self.loop_scope.shutdown()
        await self.thread_scope.shutdown()
        await self.process_scope.shutdown()


class _RaisingScript:
    """AsyncScript double: every invocation raises the injected error."""

    def __init__(self, error: Exception) -> None:
        self._error = error
        self.calls = 0

    async def __call__(self, **kwargs: object) -> object:
        self.calls += 1
        raise self._error


def _dead_redis_client(error: Exception) -> tuple[redis_async.Redis, _RaisingScript]:
    """A REAL ``redis.asyncio.Redis`` instance (dispatch resolves the client
    via ``isinstance(raw_redis, Redis)``) whose Lua script call fails with
    *error* - no container, no socket: the command surface is duck-typed.
    The registered double is handed back so tests can count invocations."""
    client = redis_async.Redis(host="127.0.0.1", port=1, decode_responses=False)
    script = _RaisingScript(error)
    client.register_script = lambda script_arg: script  # type: ignore[method-assign]  # Why: injecting the failure at the script-call seam redis-py would use; no connection exists
    return client, script


class _FakeTx:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *exc: object) -> None:
        return None


class _FakePgConn:
    """Duck-typed asyncpg connection satisfying TokenBucket._acquire_pg's
    surface: execute / fetchrow / nested transaction context managers."""

    def __init__(self) -> None:
        self.executed: list[str] = []
        self.fetched: list[str] = []

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append(sql)
        return "OK"

    async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
        assert "tokens_after" in sql, (
            f"_FakePgConn models the fused ratelimit acquire only; got {sql[:120]!r}"
        )
        self.fetched.append(sql)
        # The fused acquire's RETURNING row: the final token count
        # and the decision bit. 5.0 capacity, 1.0 spent -> 4.0 remaining,
        # granted. ``last_used_at`` is the row stamp the reclaim drain proves
        # freshness against; not modelled by this double.
        return {"tokens_after": 4.0, "granted": True, "last_used_at": None}

    def transaction(self) -> "_FakeTx":
        return _FakeTx()


class _FakePoolAcquireCtx:
    def __init__(self, conn: _FakePgConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakePgConn:
        return self._conn

    async def __aexit__(self, *exc: object) -> None:
        return None


class _FakePgPool:
    """Duck-typed asyncpg.Pool: yields a fresh recording connection."""

    def __init__(self) -> None:
        self.conns: list[_FakePgConn] = []

    def acquire(self, *, timeout: float | None = None) -> _FakePoolAcquireCtx:
        conn = _FakePgConn()
        self.conns.append(conn)
        return _FakePoolAcquireCtx(conn)


async def _noop_actor(payload: _Payload, ctx: JobContext[_Payload]) -> None:
    _ACTOR_RUNS[0] += 1


async def _dispatch_rate_limited_job(
    *,
    rl_registry: Any,
    rate_limits: list[Any],
    pg_pool: Any,
    redis_client: Any = None,
    fallback_enabled: bool = True,
    dispatcher_command_timeout: float | None = None,
) -> FakeBackend:
    """Drive the real consumer admission path for one rate-limited actor.

    The dispatch runs ``dispatch_one_job`` -> ``consume_one_job`` ->
    ``acquire_for_actor``, so a limiter store failure crosses the same
    dependency-failure boundary production uses.
    """
    from taskq.ratelimit._provider import register_rate_limit_registry

    di_registry = ProviderRegistry()
    register_rate_limit_registry(di_registry, rl_registry)
    if redis_client is not None:
        di_registry.register_value(redis_async.Redis, Scope.LOOP, redis_client)

    actor_ref = ActorRef(
        name="test_actor",
        queue="default",
        fn=_noop_actor,
        wants_ctx=True,
        dependencies={},
        payload_type=_Payload,
        result_adapter=None,  # type: ignore[arg-type]  # Why: test-only; result_adapter not used in dispatch_one_job
        retry=RetryPolicy(),
        result_ttl=None,
        rate_limits=rate_limits,
    )

    fake_backend = FakeBackend()
    fake_deps = _FakeWorkerDeps()
    fake_deps.settings.rate_limit_pg_fallback_enabled = fallback_enabled
    if dispatcher_command_timeout is not None:
        fake_deps.settings.dispatcher_command_timeout = dispatcher_command_timeout
    fake_deps.worker_pool = pg_pool

    async with _ScopeStack(di_registry) as scopes:
        await dispatch_one_job(
            backend=as_backend(fake_backend),
            deps=fake_deps,  # type: ignore[arg-type]  # Why: same Any-cast seam as test_dispatch_one_job._as_deps
            job=make_job_row(payload={"value": 42}),
            worker_id=_WORKER_ID,
            registry=scopes.registry,
            process_scope=scopes.process_scope,
            thread_scope=scopes.thread_scope,
            loop_scope=scopes.loop_scope,
            actor_ref=actor_ref,  # type: ignore[arg-type]  # Why: same ActorRef generic-widening pattern as test_dispatch_one_job
            actor_config=StubActorConfig(retry=RetryPolicy()),
            clock=FakeClock(_NOW),
            enqueuer=SubJobEnqueuer(
                backend=as_backend(fake_backend), loop_scope_resolved=None, worker_pool=None
            ),
        )
    return fake_backend


async def _dispatch_with_dead_redis(
    *,
    error: Exception,
    fallback_enabled: bool,
    pg_pool: Any = None,
) -> tuple[FakeBackend, int, _RaisingScript]:
    from taskq.ratelimit.registry import RateLimitRegistry

    bucket = TokenBucket(name="rt_dep_bucket", capacity=5, refill_per_second=1.0, backend="redis")
    rl_registry = RateLimitRegistry()
    rl_registry.register(bucket)
    client, script = _dead_redis_client(error)

    try:
        fake_backend = await _dispatch_rate_limited_job(
            rl_registry=rl_registry,
            rate_limits=[bucket],
            pg_pool=pg_pool,
            redis_client=client,
            fallback_enabled=fallback_enabled,
        )
    finally:
        await client.aclose()
    return fake_backend, _ACTOR_RUNS[0], script


@pytest.mark.parametrize(
    ("error", "fallback_enabled"),
    [
        pytest.param(
            redis.ConnectionError("redis unreachable"), False, id="conn-error-no-fallback"
        ),
        pytest.param(redis.ResponseError("redis degraded"), True, id="response-error-fallback-on"),
    ],
)
async def test_redis_outage_acquire_does_not_burn_retry_budget(
    error: Exception, fallback_enabled: bool
) -> None:
    """A Redis outage during rate-limit acquire must be fail-closed and
    NON-misattributed: the job must not land in the failure-accounting path
    (``mark_failed_or_retry`` burns an attempt and persists the Redis error
    as the job's own ``error_class``), and the actor must not run.

    Verdict asserted: FAIL-CLOSED. Current posture is fail-open-RED
    (misattribution): the outage exception escapes ``consume_one_job``'s
    ReservationUnavailable-only catch, lands in ``dispatch_one_job``'s
    generic handler, and burns the job's retry budget for an infra outage.
    """
    _ACTOR_RUNS[0] = 0
    with structlog.testing.capture_logs() as captured:
        fake_backend, actor_runs, _script = await _dispatch_with_dead_redis(
            error=error, fallback_enabled=fallback_enabled
        )

    assert actor_runs == 0, "the actor must never run when its limiter cannot answer"

    assert fake_backend.mark_failed_or_retry_calls == [], (
        "DEPENDENCY-FAILURE contract (fail-closed, no misattribution): a Redis outage "
        "during rate-limit acquire must NOT be written as the job's own failure - "
        "mark_failed_or_retry burns a retry attempt and persists error_class="
        f"{type(error).__name__} on the job row for an infrastructure outage. "
        "Verdict: FAIL-OPEN-RED - the limiter's dependency failure is misattributed "
        "to the job and consumes its retry budget."
    )
    job_exception_logs = [e for e in captured if e.get("event") == "job_exception"]
    assert job_exception_logs == [], (
        "DEPENDENCY-FAILURE contract (distinguishable degradation): a Redis outage "
        "during acquire must not be logged as job_exception blaming the actor. "
        "Verdict: FAIL-OPEN-RED - the actor is blamed for its limiter's outage."
    )

    snoozes = fake_backend.mark_snoozed_calls
    assert len(snoozes) == 1, (
        "the fail-closed outcome is the limiter's denial channel: exactly one "
        f"snooze write; got {len(snoozes)}"
    )
    assert snoozes[0]["outcome"] == "rate_limit_denied"
    assert snoozes[0]["denial_reason"] == "unavailable", (
        "DEPENDENCY-FAILURE contract (non-consuming denial): the store-outage "
        "denial must route to the NON-consuming snooze arm - denial_reason="
        "'unavailable' is what makes mark_snoozed refund the claim's attempt "
        "increment and never take a terminal arm, so an outage the job cannot "
        "control spends none of its retry budget. A 'capacity' reason here "
        "means the outage denial is being accounted as saturation backpressure "
        "and the budget burns."
    )


async def test_redis_outage_fallback_composition_runs_actor_via_pg() -> None:
    """With the PG fallback enabled (default) and a live PG pool, a dead
    Redis during acquire must degrade-and-report CLEANLY through the full
    dispatch composition: the acquire falls back to Postgres, the actor
    runs, and no failure accounting happens.

    Verdict asserted: DEGRADE-and-REPORT (fail-closed fallback, no retry
    budget burn, distinguishable via the fallback warning).
    """
    _ACTOR_RUNS[0] = 0
    pool = _FakePgPool()
    with structlog.testing.capture_logs() as captured:
        fake_backend, actor_runs, script = await _dispatch_with_dead_redis(
            error=redis.ConnectionError("redis unreachable"), fallback_enabled=True, pg_pool=pool
        )

    assert actor_runs == 1, (
        "the PG fallback must be entered cleanly: the actor runs on the "
        "fallback store's admission, exactly as it would on Redis's"
    )
    assert len(fake_backend.mark_succeeded_calls) == 1
    assert fake_backend.mark_failed_or_retry_calls == [], (
        "a cleanly-entered fallback must not touch the job's failure accounting"
    )
    fallback_warnings = [e for e in captured if e.get("event") == "rate-limit-redis-fallback"]
    assert len(fallback_warnings) == 1, (
        "DEGRADE-AND-REPORT contract: the degraded acquire must be distinguishable - "
        "exactly one rate-limit-redis-fallback warning naming the redis backend and "
        f"the postgres fallback; got {[e.get('event') for e in captured]}"
    )
    assert fallback_warnings[0].get("backend") == "redis"
    assert fallback_warnings[0].get("fallback") == "postgres"
    assert pool.conns, "the fallback must actually have gone to Postgres"
    assert any(
        "rate_limit_buckets" in sql for sql in pool.conns[0].executed + pool.conns[0].fetched
    ), (
        "the fallback acquire must have run the token-bucket PG statements, "
        "the fused acquire is one fetchrow"
    )
    assert script.calls == RATE_LIMIT_REDIS_TRANSIENT_RETRY_ATTEMPTS, (
        f"the Redis acquire ran {script.calls} times on a persistent outage: "
        "the connection family gets EXACTLY the bounded transient-retry budget "
        "(RATE_LIMIT_REDIS_TRANSIENT_RETRY_ATTEMPTS attempts, never an unbounded "
        "replay), and only AFTER the budget is spent does the fallback run as "
        "an INDEPENDENT Postgres decision - the fallback must never be a replay "
        "of the Redis acquire, a replay would spend the bucket twice for one "
        "admission (and a half-applied script state would be spent a third time)"
    )


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(
            redis.ReadOnlyError("READONLY You can't write against a read only replica."),
            id="readonly-error-replica-promotion",
        ),
        pytest.param(
            redis.OutOfMemoryError("OOM command not allowed when used memory > 'maxmemory'."),
            id="oom-error-maxmemory-breach",
        ),
    ],
)
async def test_redis_store_rejection_fallback_composition_runs_actor_via_pg(
    error: Exception,
) -> None:
    """Redis ``ResponseError`` siblings that mean "this server cannot serve
    right now" must degrade through the PG fallback exactly like a connection
    failure: a replica promoted mid-flight answers writes with
    ``ReadOnlyError``, and a maxmemory breach answers commands with
    ``OutOfMemoryError``. Both escape a catch that names only
    ``ConnectionError``/``TimeoutError`` - the worker then snoozes in a ~5s
    loop for the whole promotion/maxmemory window the PG fallback was
    designed to absorb. ``NoScriptError`` (the other ``ResponseError``
    sibling) stays excluded on purpose: redis-py 8.x handles it client-side
    in ``Script.__call__`` (re-EVAL after re-SCRIPT LOAD), so it never
    signals a store outage.

    Verdict asserted: DEGRADE-and-REPORT, identical to the
    ``ConnectionError`` composition test above.
    """
    _ACTOR_RUNS[0] = 0
    pool = _FakePgPool()
    with structlog.testing.capture_logs() as captured:
        fake_backend, actor_runs, script = await _dispatch_with_dead_redis(
            error=error, fallback_enabled=True, pg_pool=pool
        )

    assert actor_runs == 1, (
        f"a {type(error).__name__} from the store substrate must enter the "
        "PG fallback cleanly: the actor runs on the fallback store's "
        "admission, exactly as it does for ConnectionError"
    )
    assert fake_backend.mark_failed_or_retry_calls == [], (
        "a cleanly-entered fallback must not touch the job's failure accounting"
    )
    fallback_warnings = [e for e in captured if e.get("event") == "rate-limit-redis-fallback"]
    assert len(fallback_warnings) == 1, (
        "the degraded acquire must be distinguishable - exactly one "
        f"rate-limit-redis-fallback warning, same as ConnectionError; "
        f"got {[e.get('event') for e in captured]}"
    )
    assert fallback_warnings[0].get("backend") == "redis"
    assert fallback_warnings[0].get("fallback") == "postgres"
    assert pool.conns, "the fallback must actually have gone to Postgres"
    assert any(
        "rate_limit_buckets" in sql for sql in pool.conns[0].executed + pool.conns[0].fetched
    ), (
        "the fallback acquire must have run the token-bucket PG statements, "
        "the fused acquire is one fetchrow"
    )
    assert script.calls == 1, (
        f"the Redis acquire ran {script.calls} times on a "
        f"{type(error).__name__}: the fallback must be an INDEPENDENT "
        "Postgres decision, never a replay of the Redis acquire - a replay "
        "would spend the bucket twice for one admission (and a half-applied "
        "script state would be spent a third time)"
    )


# ── a saturated PostgreSQL pool is the dependency failing, not the job ──


@pytest.mark.parametrize("primitive", ["token_bucket", "sliding_window_log", "sliding_window_gcra"])
async def test_saturated_pool_checkout_reaches_the_non_consuming_dependency_path(
    primitive: str,
    acquire_dependency_failures_reader: InMemoryMetricReader,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pool checkout that lapses at ``dispatcher_command_timeout`` is the
    limiter's dependency failing, exactly like a dead Redis: the actor never
    runs, the job's retry budget is untouched, and the denial names the cause.

    Driven for every PG admission primitive (token bucket, log-style and GCRA
    sliding windows), because each is a real registration a job can carry.

    Before the checkout was bounded these acquires parked the consumer slot
    indefinitely, so no denial, no counter and no snooze ever happened.
    """
    import taskq.worker._consumer as consumer_mod
    from taskq.ratelimit.registry import RateLimitRegistry

    real_handler = consumer_mod._handle_reservation_class_denied  # pyright: ignore[reportPrivateUsage]  # Why: observe the synthetic denial's cause while delegating the real terminal path.
    denials: list[ReservationUnavailable] = []

    async def _capture_denial(*args: Any, **kwargs: Any) -> Any:
        denial = args[3]
        assert isinstance(denial, ReservationUnavailable)
        denials.append(denial)
        return await real_handler(*args, **kwargs)

    monkeypatch.setattr(
        consumer_mod,
        "_handle_reservation_class_denied",
        _capture_denial,
    )

    _ACTOR_RUNS[0] = 0
    budget = 1.25
    pool = RecordingCheckoutPool(times_out=True)
    bucket: TokenBucket | SlidingWindow
    if primitive == "token_bucket":
        bucket = TokenBucket(
            name="rt_saturated_bucket", capacity=5, refill_per_second=1.0, backend="postgres"
        )
    else:
        bucket = SlidingWindow(
            name=f"rt_saturated_{primitive}",
            limit=5,
            window=timedelta(seconds=60),
            backend="postgres",
            style=primitive.removeprefix("sliding_window_"),  # type: ignore[arg-type]  # Why: parametrized over the two real style literals
        )
    rl_registry = RateLimitRegistry()
    rl_registry.register(bucket)

    with structlog.testing.capture_logs() as captured:
        fake_backend = await _dispatch_rate_limited_job(
            rl_registry=rl_registry,
            rate_limits=[bucket],
            pg_pool=pool,
            dispatcher_command_timeout=budget,
        )

    assert _ACTOR_RUNS[0] == 0, "a job whose admission could not be checked must not run"
    assert pool.acquire_timeouts == [budget], (
        "the admission checkout must carry the operator's dispatcher budget; "
        f"got {pool.acquire_timeouts}"
    )
    assert fake_backend.mark_failed_or_retry_calls == [], (
        "a saturated pool is infrastructure backpressure: it must not be written "
        "as the job's own failure, which would burn a retry attempt"
    )
    snoozes = fake_backend.mark_snoozed_calls
    assert len(snoozes) == 1, f"expected exactly one snooze write, got {len(snoozes)}"
    assert snoozes[0]["outcome"] == "rate_limit_denied"
    assert snoozes[0]["denial_reason"] == "unavailable", (
        "the checkout timeout must take the non-consuming unavailable arm, not "
        "the capacity arm that spends the job's retry budget"
    )
    assert snoozes[0]["metadata_update"] == {"awaiting": "rate_limit:unavailable:TimeoutError"}
    assert len(denials) == 1
    assert type(denials[0].__cause__) is TimeoutError

    dependency_warnings = [
        event for event in captured if event.get("event") == "rate-limit-dependency-failure"
    ]
    assert len(dependency_warnings) == 1
    assert dependency_warnings[0]["kind"] == "rate_limit_dependency_failure"
    assert dependency_warnings[0]["error_class"] == "TimeoutError"

    points = counter_data_points(
        acquire_dependency_failures_reader, "taskq.ratelimit.acquire_dependency_failures"
    )
    assert len(points) == 1
    assert points[0].attributes == {"error_type": "TimeoutError"}


async def test_saturated_pool_checkout_on_a_keyed_limit_keeps_metadata_publish_best_effort(
    acquire_dependency_failures_reader: InMemoryMetricReader,
) -> None:
    """For a keyed ``backend="postgres"`` limit under a saturated pool, the
    admin-UI metadata publish warns and continues (it is observability, not an
    admission precondition), and the admission checkout that follows still
    fails closed into the dependency path.
    """
    from taskq.ratelimit.registry import RateLimitRegistry

    _ACTOR_RUNS[0] = 0
    budget = 0.75
    pool = RecordingCheckoutPool(times_out=True)
    ref = KeyedRateLimitRef.typed(
        _Payload,
        base_name="rt_saturated_keyed",
        key_fn=lambda payload: str(payload.value),
        capacity=5,
        refill_per_second=1.0,
        backend="postgres",
    )
    rl_registry = RateLimitRegistry()
    rl_registry.register_keyed_rate_limit_ref(ref)

    with structlog.testing.capture_logs() as captured:
        fake_backend = await _dispatch_rate_limited_job(
            rl_registry=rl_registry,
            rate_limits=[ref],
            pg_pool=pool,
            dispatcher_command_timeout=budget,
        )

    assert _ACTOR_RUNS[0] == 0
    assert pool.acquire_timeouts == [budget, budget], (
        "both the metadata publish and the admission checkout must carry the "
        f"operator's dispatcher budget; got {pool.acquire_timeouts}"
    )
    publish_failures = [
        event
        for event in captured
        if event.get("event") == "keyed-rate-limit-bucket-publish-failed"
    ]
    assert len(publish_failures) == 1, (
        "the bounded publish timeout must keep the warn-and-continue metadata "
        f"policy; got {[event.get('event') for event in captured]}"
    )
    assert publish_failures[0]["bucket_name"] == "rt_saturated_keyed:42"
    assert rl_registry._keyed_rate_limit_row_schemas == {"rt_saturated_keyed:42": "taskq"}, (
        "the reclaim capture rides the resolution, not the publish's outcome"
    )

    snoozes = fake_backend.mark_snoozed_calls
    assert len(snoozes) == 1
    assert snoozes[0]["denial_reason"] == "unavailable"
    assert snoozes[0]["metadata_update"] == {"awaiting": "rate_limit:unavailable:TimeoutError"}
    assert fake_backend.mark_failed_or_retry_calls == []

    points = counter_data_points(
        acquire_dependency_failures_reader, "taskq.ratelimit.acquire_dependency_failures"
    )
    assert len(points) == 1
    assert points[0].attributes == {"error_type": "TimeoutError"}
