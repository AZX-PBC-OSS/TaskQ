"""Tests for taskq.web.health: create_health_router FastAPI router."""

import subprocess
import sys
import textwrap
from types import SimpleNamespace

import asyncpg
import pytest

pytest.importorskip("fastapi")

from fastapi import FastAPI
from fastapi.testclient import TestClient

import taskq.obs._otel as otel_mod
from taskq.web.health import create_health_router
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.health import build_ready_body, compute_health
from taskq.worker.shutdown import ShutdownPhase

# asyncio_mode = "auto" collects the async tests here; an unconditional
# asyncio marker would warn on the synchronous import check below.
pytestmark = pytest.mark.fastapi


@pytest.fixture(autouse=True)
def _pristine_sweep_caches(  # pyright: ignore[reportUnusedFunction] # Why: pytest autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reset the process-global OTel sweep caches around every test here.

    ``maintenance_health`` (reached via ``build_ready_body``) reads
    ``taskq.obs._otel``'s module-level cache singletons, so any
    sweep-recording test that ran earlier in THIS process leaks its
    success stamps and batch sizes in: a stamp older than
    ``3 * sweep_interval`` reads as "stalled" and a reduced-tier batch
    size reads as "degraded". The default-view tests below assert
    ``maintenance.degraded is False`` and the parity tests compare
    whole bodies, so they fail only when the full suite schedules sweep
    tests onto the same xdist worker first - never in a standalone run.
    Same swap-and-restore pattern as tests/test_sweep_timeout_metrics.py
    and the seeding in tests/test_health_maintenance_degraded.py.
    """
    monkeypatch.setattr(otel_mod, "_sweep_success_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_batch_size_cache", {})


class _FakeConn:
    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"


class _AcquireCtx:
    def __init__(self, conn: _FakeConn | None = None, error: BaseException | None = None) -> None:
        self._conn = conn
        self._error = error

    async def __aenter__(self) -> _FakeConn:
        if self._error is not None:
            raise self._error
        assert self._conn is not None
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class _StubPool:
    def __init__(self, error: BaseException | None = None) -> None:
        self._error = error
        self.acquire_calls = 0

    def acquire(self, timeout: float = 30.0) -> _AcquireCtx:
        self.acquire_calls += 1
        return _AcquireCtx(
            conn=_FakeConn() if self._error is None else None,
            error=self._error,
        )


def _make_deps(**overrides: object) -> SimpleNamespace:
    return SimpleNamespace(
        **{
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
                health_socket_path="/tmp/taskq_health.sock",  # noqa: S108 # Why: test-only stub; no real file operations touch this path.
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
            **overrides,
        }
    )


# ── part 1: /live returns 200 ──────────────────────────────────


async def test_live_returns_200() -> None:
    """part 1. GET /jobs/health/live returns 200 and {"status":"ok"}."""
    deps = _make_deps()
    app = FastAPI()
    app.include_router(create_health_router(deps))  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    client = TestClient(app)

    response = client.get("/jobs/health/live")  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.get return type is Any; pyright reports unknown.

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


# ── part 2: /ready returns 200 with fields ───────────────


async def test_ready_returns_200_with_fr4_fields() -> None:
    """part 2. GET /jobs/health/ready: 200; JSON; five fields;
    shutdown_phase is None when deps phase is NONE."""
    deps = _make_deps()
    app = FastAPI()
    app.include_router(create_health_router(deps))  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    client = TestClient(app)

    response = client.get("/jobs/health/ready")  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.get return type is Any; pyright reports unknown.

    assert response.status_code == 200
    body = response.json()  # pyright: ignore[reportUnknownVariableType] # Why: response.json() return type is Any; pyright reports unknown.
    assert len(body) == 10
    assert "ready" in body
    assert "redis_configured" in body
    assert "active_jobs" in body
    assert "is_leader" in body
    assert "maintenance" in body
    assert body["maintenance"]["degraded"] is False
    assert "shutdown_phase" in body
    assert body["shutdown_phase"] is None
    assert body["redis_configured"] is False
    assert body["active_jobs"] == 2
    assert body["is_leader"] is False
    assert body["ready"] is True


# ── Readiness 503 when shutdown_phase set ─────────────────────────────


async def test_ready_503_when_draining() -> None:
    """Readiness 503 when shutdown_phase=DRAINING. Body has shutdown_phase=1."""
    deps = _make_deps(shutdown_phase=ShutdownPhase.DRAINING)
    app = FastAPI()
    app.include_router(create_health_router(deps))  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    client = TestClient(app)

    response = client.get("/jobs/health/ready")  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.get return type is Any; pyright reports unknown.

    assert response.status_code == 503
    body = response.json()  # pyright: ignore[reportUnknownVariableType] # Why: response.json() return type is Any; pyright reports unknown.
    assert body["shutdown_phase"] == 1
    assert body["ready"] is False


# ── Readiness 503 when PG ping fails ──────────────────────────────────


async def test_ready_503_when_pg_ping_fails() -> None:
    """Readiness 503 when PG ping fails. Body has ready=false; pg_ping_ok is not on wire."""
    deps = _make_deps(
        dispatcher_pool=_StubPool(error=asyncpg.PostgresConnectionError("connection refused")),
    )
    app = FastAPI()
    app.include_router(create_health_router(deps))  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    client = TestClient(app)

    response = client.get("/jobs/health/ready")  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.get return type is Any; pyright reports unknown.

    assert response.status_code == 503
    body = response.json()  # pyright: ignore[reportUnknownVariableType] # Why: response.json() return type is Any; pyright reports unknown.
    assert body["ready"] is False
    # pg_ping_ok is internal - must not appear on the wire
    assert "pg_ping_ok" not in body
    # fields must all be present
    assert "ready" in body
    assert "redis_configured" in body
    assert "active_jobs" in body
    assert "is_leader" in body
    assert "maintenance" in body
    assert "shutdown_phase" in body
    assert len(body) == 10


# ── Import discipline ─────────────────────────────────────────────────

#: Import ``taskq.web.health`` in an interpreter where the ``[fastapi]`` extra
#: is genuinely absent (a ``sys.meta_path`` finder reports it missing the way
#: a core-only install would). A guarded import with a degraded fallback keeps
#: this import succeeding, so the endpoint silently not existing is the red.
_IMPORT_HEALTH_WITHOUT_FASTAPI = textwrap.dedent(
    """\
    import sys


    class _FastAPIAbsent:
        def find_spec(self, fullname, path=None, target=None):
            if fullname == "fastapi" or fullname.startswith("fastapi."):
                raise ModuleNotFoundError(f"No module named {fullname!r}", name=fullname)
            return None


    sys.meta_path.insert(0, _FastAPIAbsent())

    try:
        import taskq.web.health
    except ImportError as exc:
        assert "fastapi" in str(exc).lower(), (
            f"importing taskq.web.health without the [fastapi] extra failed "
            f"without naming FastAPI: {exc}"
        )
        if isinstance(exc, ModuleNotFoundError):
            assert exc.name == "fastapi", (
                f"importing taskq.web.health without the [fastapi] extra failed on "
                f"{exc.name!r}, not on fastapi: {exc}"
            )
    else:
        raise AssertionError(
            "taskq.web.health imported with the [fastapi] extra absent: the "
            "health router must depend on it outright, so a core-only install "
            "fails at import instead of serving without the endpoints"
        )
    """
)


def test_the_health_router_requires_the_fastapi_extra() -> None:
    """Without the ``[fastapi]`` extra, importing the health module raises
    rather than exposing a silently endpoint-less router.

    The proof is real import behaviour in a fresh interpreter, so a transitive
    or ``try``-guarded fastapi import is exercised the same way a direct,
    unguarded one is - neither can hide behind the module the test process
    already imported successfully.
    """
    result = subprocess.run(  # noqa: S603  # Why: argv is a fixed literal list - the interpreter and an in-repo check string, never user input.
        [sys.executable, "-c", _IMPORT_HEALTH_WITHOUT_FASTAPI],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, (
        f"import-discipline check failed (stdout: {result.stdout!r}, stderr: {result.stderr!r})"
    )


# ── Helper-parity behavioural test ────────────────────────────────────


async def test_ready_body_matches_helper_none_healthy() -> None:
    """DoD Router /ready body matches build_ready_body + compute_health (NONE+healthy)."""
    deps = _make_deps()
    app = FastAPI()
    app.include_router(create_health_router(deps))  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    client = TestClient(app)

    response = client.get("/jobs/health/ready")  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.get return type is Any; pyright reports unknown.
    router_bytes = response.content  # pyright: ignore[reportUnknownVariableType] # Why: response.content type is bytes; pyright sees it as unknown due to upstream Any.

    report = await compute_health(deps)  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    helper_bytes = build_ready_body(report, deps)  # pyright: ignore[reportArgumentType] # Why: test duck-type; deps is SimpleNamespace; same pattern.

    assert router_bytes == helper_bytes


async def test_ready_body_matches_helper_draining_healthy() -> None:
    """DoD Router /ready body matches build_ready_body + compute_health (DRAINING+healthy)."""
    deps = _make_deps(shutdown_phase=ShutdownPhase.DRAINING)
    app = FastAPI()
    app.include_router(create_health_router(deps))  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    client = TestClient(app)

    response = client.get("/jobs/health/ready")  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.get return type is Any; pyright reports unknown.
    router_bytes = response.content  # pyright: ignore[reportUnknownVariableType] # Why: response.content type is bytes; pyright sees it as unknown due to upstream Any.

    report = await compute_health(deps)  # pyright: ignore[reportArgumentType] # Why: test duck-type; same suppression pattern as test_health.py:53.
    helper_bytes = build_ready_body(report, deps)  # pyright: ignore[reportArgumentType] # Why: test duck-type; deps is SimpleNamespace; same pattern.

    assert router_bytes == helper_bytes
