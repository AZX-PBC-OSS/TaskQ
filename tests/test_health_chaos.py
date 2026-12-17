"""Chaos and property tests for health endpoints.

Unit-tier file (no ``pytestmark = integration``). Contains:
- Wedged event loop reports 503 on liveness
- PG-ping timeout chaos (saturated pool)
- Hypothesis property test on the /ready JSON schema
- redis_configured=False does not flip readiness
"""

import asyncio
import json
import subprocess
import sys
import time
from types import SimpleNamespace

import asyncpg
import httpx
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import taskq.obs._otel as otel_mod
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.deps import WorkerDeps
from taskq.worker.health import (
    HealthReport,
    build_ready_body,
    compute_health,
)
from taskq.worker.shutdown import ShutdownPhase
from tests._virtual_clock import run_virtual

pytestmark = [pytest.mark.fastapi]


@pytest.fixture(autouse=True)
def _pristine_sweep_caches(  # pyright: ignore[reportUnusedFunction] # Why: pytest autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reset process-global OTel sweep caches around every test in this module."""
    monkeypatch.setattr(otel_mod, "_sweep_success_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_batch_size_cache", {})


# ── Stubs ──────────────────────────────────────────────────────────


class _FakeConn:
    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"


class _AcquireCtx:
    def __init__(
        self,
        conn: _FakeConn | None = None,
        error: BaseException | None = None,
        delay: float = 0.0,
    ) -> None:
        self._conn = conn
        self._error = error
        self._delay = delay

    async def __aenter__(self) -> _FakeConn:
        if self._delay > 0:
            await asyncio.sleep(self._delay)
        if self._error is not None:
            raise self._error
        assert self._conn is not None
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class _StubPool:
    def __init__(self, error: BaseException | None = None, delay: float = 0.0) -> None:
        self._error = error
        self._delay = delay
        self.acquire_calls = 0

    def acquire(self, timeout: float = 30.0) -> _AcquireCtx:
        self.acquire_calls += 1
        return _AcquireCtx(
            conn=_FakeConn() if self._error is None and self._delay == 0 else None,
            error=self._error,
            delay=self._delay,
        )


def _make_deps(**overrides: object) -> WorkerDeps:  # pyright: ignore[reportReturnType] # Why: test helper returns a SimpleNamespace duck-type of WorkerDeps; constructing a real WorkerDeps requires real asyncpg pools.
    defaults: dict[str, object] = {
        "shutdown_phase": ShutdownPhase.NONE,
        "dispatcher_pool": _StubPool(),
        "heartbeat_pool": _StubPool(),
        # The per-slot transaction pool is conditional: None on every
        # shape these tests exercise, so the readiness ping skips it.
        "slot_pool": None,
        "settings": SimpleNamespace(
            health_pg_ping_timeout=0.2,
            health_host="127.0.0.1",
            health_port=None,
            health_request_timeout=2.0,
            health_max_header_bytes=16 * 1024,
            health_readiness_check_timeout=5.0,
            max_heartbeat_failures=3,
            redis_url=None,
            health_socket_path="",
            health_tasks_enabled=False,
            # Maintenance-health fields read by build_ready_body.
            sweep_interval=30.0,
            event_writer_batch_size=100,
        ),
        "is_leader": SimpleNamespace(is_set=lambda: False),
        "active_jobs": SimpleNamespace(count=lambda: 2),
        "heartbeat_failures": 0,
        # WorkerDeps.redis_client (default None) - health reads it for redis_configured.
        "redis_client": None,
        # Watchdog observability fields read by compute_health.
        "liveness": LoopLiveness(),
        "shutdown_started_at": None,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)  # type: ignore[return-value] # Why: same underlying constraint as above; pyright flags the return statement separately.


# ── Wedged event loop ───────────────────────────────────────


@pytest.mark.slow  # subprocess-timed chaos test; wall-clock bound under parallel load
def test_wedged_loop_reports_unresponsive() -> None:
    """A loop wedged by a synchronous callback reports unresponsive past its timeout.

    Spawns a subprocess whose event loop is wedged by a synchronous
    ``time.sleep(2)`` callback scheduled via ``call_later``. The subprocess
    calls the production ``check_live()`` while the loop is wedged; both the
    probe callback and the 1 s timeout callback are queued behind the wedge,
    so ``check_live`` cannot return until the wedge releases. The probe
    callback fires ~2 s past its deadline, so ``check_live`` reports the
    loop unresponsive; the test also verifies the subprocess wall-clock
    elapsed time exceeds 1.5 s - the signal that the loop was unresponsive.
    """
    code = """\
import asyncio, time

from taskq.worker.health import check_live

async def main():
    loop = asyncio.get_running_loop()
    loop.call_later(0.01, lambda: time.sleep(2))
    ok, msg = await check_live()
    assert ok is False, f"wedged loop reported live: {ok!r} ({msg!r})"
    assert "timeout after 1.0s" in msg, msg

asyncio.run(main())
"""
    t0 = time.perf_counter()
    result = subprocess.run(  # noqa: S603 # Why: test harness runs the project's own interpreter on a fixed in-memory probe; no untrusted input.
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=10,
    )
    elapsed = time.perf_counter() - t0
    assert result.returncode == 0, f"wedged-loop probe failed:\n{result.stderr}"
    assert elapsed > 1.5, (
        f"subprocess completed in {elapsed:.3f}s; expected >1.5 s blocking delay from wedged loop."
    )


# ── PG-ping timeout chaos (saturated pool) ──────────────────


def test_saturated_pool_returns_timeout() -> None:
    """PG-ping timeout when pool is saturated stays bounded by the ping budget.

    Runs on :class:`VirtualClockLoop` so the pool timeout and ``check_live``
    probe advance deterministically without wall-clock jitter.
    """

    class _SatAcquireCtx:
        def __init__(self, timeout: float) -> None:
            self._timeout = timeout

        async def __aenter__(self) -> object:
            await asyncio.sleep(self._timeout + 0.05)
            raise TimeoutError

        async def __aexit__(self, *_: object) -> None:
            pass

    class SaturatedPool:
        def __init__(self) -> None:
            self.observed_timeouts: list[float] = []

        def acquire(self, *, timeout: float) -> _SatAcquireCtx:
            self.observed_timeouts.append(timeout)
            return _SatAcquireCtx(timeout)

    pool = SaturatedPool()
    deps = _make_deps(
        dispatcher_pool=pool,
        settings=SimpleNamespace(
            health_pg_ping_timeout=0.05,
            health_host="127.0.0.1",
            health_port=None,
            health_request_timeout=2.0,
            health_max_header_bytes=16 * 1024,
            health_readiness_check_timeout=5.0,
            max_heartbeat_failures=3,
            redis_url=None,
            health_socket_path="",
            health_tasks_enabled=False,
            sweep_interval=30.0,
            event_writer_batch_size=100,
        ),
    )

    async def _run() -> tuple[HealthReport, float]:
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        report = await compute_health(deps)
        return report, loop.time() - t0

    report, virtual_elapsed = run_virtual(_run)

    assert pool.observed_timeouts == [0.05]
    assert report.pg_ping_ok is False
    assert report.live is True
    assert report.ready is False
    assert "pg_ping_timeout" in report.reasons
    # 0.10s saturated acquire + 0.01s check_live probe callback.
    assert virtual_elapsed == pytest.approx(0.11, abs=1e-6)


# ── Hypothesis property test on /ready JSON schema ──────────


_phase_strategy = st.sampled_from(
    [
        ShutdownPhase.NONE,
        ShutdownPhase.DRAINING,
        ShutdownPhase.CANCELLING,
        ShutdownPhase.FORCING,
        ShutdownPhase.RELEASING,
    ]
)

_ready_body_keys = [
    "ready",
    "live",
    "reasons",
    "redis_configured",
    "active_jobs",
    "is_leader",
    "maintenance",
    "loop_tick_ages",
    "shutdown_elapsed_seconds",
    "shutdown_phase",
]


@given(
    phase=_phase_strategy,
    active_jobs=st.integers(min_value=0, max_value=100),
    is_leader=st.booleans(),
    redis_url=st.one_of(st.none(), st.just("redis://localhost:6379/0")),
    pg_ping_ok=st.booleans(),
)
@settings(max_examples=200, suppress_health_check=[HealthCheck.function_scoped_fixture])
def test_ready_body_schema_invariant(
    phase: ShutdownPhase,
    active_jobs: int,
    is_leader: bool,
    redis_url: str | None,
    pg_ping_ok: bool,
) -> None:
    """ready response body always satisfies the schema.

    For every generated ``WorkerDeps`` state, constructs a
    ``HealthReport`` directly and calls ``build_ready_body(report, deps)``.
    Then asserts:
    (a) every body has exactly the pinned key set in canonical order,
    (b) ``shutdown_phase`` is ``None`` iff the deps phase is NONE,
        otherwise an int matching ``phase.value``,
    (c) ``ready=True`` iff ``shutdown_phase == NONE and pg_ping_ok=True``.
    """
    report = HealthReport(
        live=True,
        ready=(phase == ShutdownPhase.NONE and pg_ping_ok),
        reasons=[],
        shutdown_phase=phase,
        heartbeat_failures=0,
        max_heartbeat_failures=3,
        is_leader=is_leader,
        redis_configured=bool(redis_url),
        pg_ping_ok=pg_ping_ok,
        pg_ping_latency_ms=0.0,
        active_jobs=active_jobs,
        loop_tick_ages={},
        shutdown_elapsed_seconds=None,
    )

    deps = _make_deps(
        shutdown_phase=phase,
        active_jobs=SimpleNamespace(count=lambda: active_jobs),
        is_leader=SimpleNamespace(is_set=lambda: is_leader),
        settings=SimpleNamespace(
            health_pg_ping_timeout=0.2,
            health_host="127.0.0.1",
            health_port=None,
            health_request_timeout=2.0,
            health_max_header_bytes=16 * 1024,
            health_readiness_check_timeout=5.0,
            max_heartbeat_failures=3,
            redis_url=redis_url,
            health_socket_path="",
            health_tasks_enabled=False,
            sweep_interval=30.0,
            event_writer_batch_size=100,
        ),
    )

    body_bytes = build_ready_body(report, deps)
    body = json.loads(body_bytes)

    assert list(body.keys()) == _ready_body_keys, f"key order mismatch: {list(body.keys())}"

    assert set(body.keys()) == set(_ready_body_keys)

    if phase == ShutdownPhase.NONE:
        assert body["shutdown_phase"] is None, f"NONE phase rendered as {body['shutdown_phase']!r}"
    else:
        assert body["shutdown_phase"] == phase.value, (
            f"{phase.name} rendered as {body['shutdown_phase']} (expected {phase.value})"
        )

    expected_ready = phase == ShutdownPhase.NONE and pg_ping_ok
    assert body["ready"] is expected_ready, (
        f"ready={body['ready']}, phase={phase.name}, pg_ping_ok={pg_ping_ok}"
    )

    assert body["redis_configured"] is bool(redis_url)
    assert body["active_jobs"] == active_jobs
    assert body["is_leader"] is is_leader


# ── cross-transport parity ───────────────────────────────────


def test_cross_transport_parity() -> None:
    """HTTP router /ready body matches ``build_ready_body(await compute_health(deps), deps)``.

    Drives the FastAPI router in-process via ``httpx.ASGITransport`` on a
    :class:`VirtualClockLoop` rather than a blocking ``TestClient`` portal
    thread, keeping ``check_live`` immune to host CPU preemption under load.
    """
    pytest.importorskip("fastapi")

    from fastapi import FastAPI

    from taskq.web.health import create_health_router

    scenarios: list[dict[str, object]] = [
        {
            "label": "NONE+healthy",
            "shutdown_phase": ShutdownPhase.NONE,
            "pg_error": None,
        },
        {
            "label": "DRAINING+healthy",
            "shutdown_phase": ShutdownPhase.DRAINING,
            "pg_error": None,
        },
        {
            "label": "NONE+pg_failure",
            "shutdown_phase": ShutdownPhase.NONE,
            "pg_error": asyncpg.PostgresConnectionError("connection refused"),
        },
    ]

    async def _run() -> None:
        for scenario in scenarios:
            pg_pool = _StubPool(error=scenario["pg_error"])  # type: ignore[arg-type] # Why: None means no error - healthy pool; BaseException means raise on acquire.
            deps = _make_deps(
                shutdown_phase=scenario["shutdown_phase"],
                dispatcher_pool=pg_pool,
                active_jobs=SimpleNamespace(count=lambda: 0),
            )

            app = FastAPI()
            app.include_router(create_health_router(deps))
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                http_resp = await client.get("/jobs/health/ready")

            report = await compute_health(deps)
            helper_bytes = build_ready_body(report, deps)

            assert http_resp.content == helper_bytes, (
                f"scenario {scenario['label']}: HTTP body != helper body\n"
                f"  HTTP:   {http_resp.content.decode()!r}\n"
                f"  helper: {helper_bytes.decode()!r}"
            )

    run_virtual(_run)


# ── redis_configured=False does not flip readiness ──────────


def test_redis_unconfigured_still_ready() -> None:
    """``redis_configured=False`` does not flip readiness."""
    deps = _make_deps()
    report = run_virtual(lambda: compute_health(deps))
    assert report.ready is True
    assert report.redis_configured is False
