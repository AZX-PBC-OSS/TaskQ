"""Tests for schedules/rate-limits/reservations mutating routes in ops.py.

Covers success, not-found, UndefinedTableError, and validation-error branches
for schedule enable/disable/skip/run, rate-limit reset, and the rate-limits /
reservations pages - using a scripted asyncpg pool/connection stub so we can
control fetch/fetchrow/execute results and force errors on demand.
"""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from asyncpg.exceptions import UndefinedTableError

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import taskq.web.admin.ops as ops_mod
from taskq._fire_policy import (  # pyright: ignore[reportPrivateUsage]
    _DEFAULT_RETRY_BASE,
    _DEFAULT_RETRY_CAP,
)
from taskq._ids import new_uuid
from taskq.ratelimit.decision import RateLimitState
from taskq.ratelimit.registry import registry as rl_registry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.web.admin.ops import _fetch_redis_rl_state

from . import (
    StubBackend,
    StubConnection,
    StubPipelinedRedis,
    StubRecord,
    _stub_job_row,
    is_bounded_read_setup,
)

pytestmark = [pytest.mark.fastapi]


def _get_csrf_token(client: Any) -> str:
    """GET the queues page to set the CSRF cookie, then return the token value."""
    client.get("/queues")
    return client.cookies.get("taskq_csrf_token", "")


class _ScriptedConnection(StubConnection):
    """Connection stub whose fetch/fetchrow/execute results are pre-scripted."""

    def __init__(
        self,
        *,
        fetch_results: list[list[StubRecord]] | None = None,
        fetchrow_results: list[StubRecord | None] | None = None,
        execute_results: list[str] | None = None,
        raise_on: dict[str, Exception] | None = None,
    ) -> None:
        super().__init__()
        self._fetch_results = list(fetch_results or [])
        self._fetchrow_results = list(fetchrow_results or [])
        self._execute_results = list(execute_results or [])
        self._raise_on = raise_on or {}
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        if "fetch" in self._raise_on:
            raise self._raise_on["fetch"]
        return self._fetch_results.pop(0) if self._fetch_results else []

    async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
        if "fetchrow" in self._raise_on:
            raise self._raise_on["fetchrow"]
        return self._fetchrow_results.pop(0) if self._fetchrow_results else None

    async def execute(self, query: str, *args: object) -> str:
        if is_bounded_read_setup(query):
            # The bounded-read setup statement answers the reader's discarded
            # value; a scripted mutation result must survive for the mutation
            # under test.
            return "SELECT 1"
        if "execute" in self._raise_on:
            raise self._raise_on["execute"]
        self.execute_calls.append((query, args))
        return self._execute_results.pop(0) if self._execute_results else "UPDATE 1"


class _AcquireCtx:
    def __init__(self, conn: _ScriptedConnection) -> None:
        self._conn = conn

    async def __aenter__(self) -> _ScriptedConnection:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class _ScriptedPool:
    """Pool stub that always yields the same scripted connection on acquire()."""

    def __init__(self, conn: _ScriptedConnection) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> _AcquireCtx:
        return _AcquireCtx(self._conn)


def _make_app(pool: Any, **kwargs: Any) -> Any:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import create_router, setup_admin_state

    bundle = create_router(pool, **kwargs)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)


# ── Schedule enable ──────────────────────────────────────────────────────


# NOTE (the mock-subtraction cure): the schedule-mutation success paths
# (enable/disable/skip → 303, the run-now enqueue) are deleted —
# tests/test_web_admin_integration.py owns them against real PG
# (test_schedule_enable_resets_failures, test_schedule_disable_sets_enabled_false,
# test_schedule_skip_advances_next_fire_at — the db-clock-anchored write,
# test_schedule_run_now_enqueues_job). The 404 arms stay (the stub's error
# arms); test_schedule_run_now_succeeds_and_enqueues trims to its NULL-curve
# edge (the pre-migration row shape the real pack does not seed).


def test_schedule_enable_404_when_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(execute_results=["UPDATE 0"])
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/enable", data={"csrf_token": token})
    assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]


def test_schedule_enable_redirects_when_cron_not_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(raise_on={"execute": UndefinedTableError("missing")})
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(
        f"/schedules/{sid}/enable", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "error=" in resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]


# ── Schedule disable ─────────────────────────────────────────────────────


def test_schedule_disable_404_when_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(execute_results=["UPDATE 0"])
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/disable", data={"csrf_token": token})
    assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]


def test_schedule_disable_redirects_when_cron_not_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(raise_on={"execute": UndefinedTableError("missing")})
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(
        f"/schedules/{sid}/disable", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "error=" in resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]


# ── Schedule skip ────────────────────────────────────────────────────────


def test_schedule_skip_404_when_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(fetchrow_results=[None])
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/skip", data={"csrf_token": token})
    assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]


def test_schedule_skip_redirects_when_cron_not_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(raise_on={"fetchrow": UndefinedTableError("missing")})
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/skip", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "error=" in resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]


class _RecordingConn(_ScriptedConnection):
    """Scripted connection that also records every execute() call."""

    def __init__(self, **kwargs: object) -> None:
        super().__init__(**kwargs)  # pyright: ignore[reportArgumentType]  # Why: kwargs passthrough to the scripted parent; values are typed by the parent's signature.
        self.executed: list[tuple[str, tuple[object, ...]]] = []

    async def execute(self, query: str, *args: object) -> str:
        self.executed.append((query, args))
        return await super().execute(query, *args)

    async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
        self.fetched_query = query
        return await super().fetchrow(query, *args)


def test_schedule_skip_uses_the_rows_dst_strategy(monkeypatch: pytest.MonkeyPatch) -> None:
    """An 'allof' schedule's skip target must be computed with the row's
    stored dst_strategy - the same defect class the cron loop had
    (7d7e01c): defaulting to 'skip' whatever the schedule stores makes
    the admin-computed target diverge from what the cron loop itself
    computes for allof/firstof at a DST overlap."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    now = datetime.now(UTC)
    past = now - timedelta(minutes=2)
    skip_target = now + timedelta(minutes=1)
    allof_target = now + timedelta(minutes=2)

    compute_calls: list[str] = []

    def _fake_compute_next_fire_after(
        cron_expr: str, timezone_name: str, after: datetime, dst_strategy: str = "skip"
    ) -> list[datetime]:
        compute_calls.append(dst_strategy)
        if dst_strategy == "allof":
            return [allof_target, allof_target + timedelta(minutes=5)]
        return [skip_target]

    monkeypatch.setattr(
        "taskq.web.admin.ops.compute_next_fire_after", _fake_compute_next_fire_after
    )

    row = StubRecord(
        cron_expr="30 1 * * *",
        timezone="America/New_York",
        next_fire_at=past,
        db_now=now,
        dst_strategy="allof",
    )
    conn = _RecordingConn(fetchrow_results=[row])  # pyright: ignore[reportArgumentType]  # Why: kwargs match _ScriptedConnection's keyword parameters.
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/skip", data={"csrf_token": token}, follow_redirects=False)

    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    # The stored strategy was forwarded, not defaulted to 'skip'.
    assert compute_calls and set(compute_calls) == {"allof"}, compute_calls
    # The fetch must list the column - a stub row always carries the key,
    # but only the SELECT makes real Postgres provide it.
    assert "dst_strategy" in conn.fetched_query, conn.fetched_query
    # And the written target is the row-strategy computation's result.
    skip_updates = [args for q, args in conn.executed if "next_fire_at = $2" in q]
    assert skip_updates, conn.executed
    assert skip_updates[0][1] == allof_target


# ── Schedule run-now ─────────────────────────────────────────────────────


def test_schedule_run_now_redirects_when_cron_not_installed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(raise_on={"fetchrow": UndefinedTableError("missing")})
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "error=" in resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]


def test_schedule_run_now_404_when_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(fetchrow_results=[None])
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token})
    assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]


def test_schedule_run_now_redirects_on_factory_type_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A resolve_payload TypeError (factory returned wrong type) redirects with an error."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    async def _raise_type_error(
        payload_factory: str | None, raw_metadata: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        raise TypeError("factory returned unexpected type")

    monkeypatch.setattr("taskq.web.admin.ops.resolve_payload", _raise_type_error)

    row = StubRecord(actor="cleanup", payload_factory="pkg.factory", enabled=True, metadata={})
    conn = _ScriptedConnection(fetchrow_results=[row])
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "factory+returned+unexpected+type" in resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 0


def test_schedule_run_now_redirects_on_factory_generic_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A generic exception from resolve_payload redirects with a generic error code."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    async def _raise_value_error(
        payload_factory: str | None, raw_metadata: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        raise ValueError("boom")

    monkeypatch.setattr("taskq.web.admin.ops.resolve_payload", _raise_value_error)

    row = StubRecord(actor="cleanup", payload_factory="pkg.factory", enabled=True, metadata={})
    conn = _ScriptedConnection(fetchrow_results=[row])
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "payload+factory+error" in resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 0


def test_schedule_run_now_redirects_when_actor_not_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row = StubRecord(
        actor="cleanup", payload_factory=None, enabled=True, metadata={"static_payload": {}}
    )
    conn = _ScriptedConnection(fetchrow_results=[schedule_row, None])
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "not+configured" in resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 0


def test_schedule_run_now_resolves_a_pre_migration_null_curve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The run-now edge the real pack does not seed: a PRE-MIGRATION row's
    NULL retry-curve columns resolve to the declared defaults on the
    enqueued job - the two server-side fire paths (the cron tick and the
    run-now) cannot disagree on a row that never stored an override.
    (The happy path itself - the 303, the actor/payload enqueue - is
    owned by tests/test_web_admin_integration.py::test_schedule_run_now_enqueues_job
    on real PG; the mock-subtraction cure trimmed this arm to the edge.)"""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row = StubRecord(
        actor="cleanup", payload_factory=None, enabled=True, metadata={"static_payload": {"x": 1}}
    )
    actor_config_row = StubRecord(
        queue="default",
        max_attempts=3,
        retry_kind="transient",
        retry_base=None,
        retry_cap=None,
        retry_backoff=None,
        retry_jitter=None,
        max_pending=None,
        result_ttl=None,
        default_priority=None,
        actor_tags=None,
    )
    conn = _ScriptedConnection(fetchrow_results=[schedule_row, actor_config_row])
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    enqueued = backend.enqueue_calls[0]
    assert enqueued.retry_base == _DEFAULT_RETRY_BASE
    assert enqueued.retry_cap == _DEFAULT_RETRY_CAP
    assert enqueued.retry_backoff == "exponential"
    assert enqueued.retry_jitter == 0.2


# ── Run-now cooldown map: process-lifetime growth bound ──────────────────


def test_schedule_run_now_cooldown_map_bounded_under_schedule_churn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Growth pin: N run-now clicks on distinct schedule rows keep the map bounded.

    ``_last_schedule_run`` is a process-lifetime dict keyed by schedule
    UUID, and schedule rows are created and deleted through this very UI:
    without eviction each click on a fresh UUID would leave a permanent
    entry and the map would grow monotonically for the life of the admin
    process. The eviction sweep rides the write path and drops every
    entry whose cooldown window has fully elapsed, so after each request
    only that request's own entry survives. The cooldown window here is
    shrunk to zero so every earlier entry is strictly past its window
    within the test's real-time clock.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(ops_mod, "_SCHEDULE_RUN_COOLDOWN_SECONDS", 0.0)
    monkeypatch.setattr(ops_mod, "_last_schedule_run", {})
    conn = _ScriptedConnection(fetchrow_results=[None])
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    token = _get_csrf_token(client)
    for _ in range(200):
        resp = client.post(
            f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
        )
        assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]
    assert len(ops_mod._last_schedule_run) == 1


def test_schedule_run_now_prune_keeps_live_cooldown_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fence discipline: the eviction sweep must not lose a LIVE entry.

    An entry whose cooldown window is still open is the only state the
    map exists to keep, so the sweep must prune strictly past-window
    entries and nothing else. A fix that cleared the whole map (or pruned
    by insertion count) would pass a bare growth pin while silently
    dropping an in-window cooldown and letting a double-fire through.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(ops_mod, "_last_schedule_run", {})
    live_sid = new_uuid()
    # A stamp far in the future reads as "clicked just now" to any
    # realistic loop-time value: strictly inside its cooldown window.
    ops_mod._last_schedule_run[live_sid] = 1.0e18
    stale_sid = new_uuid()
    ops_mod._last_schedule_run[stale_sid] = -1.0e18
    conn = _ScriptedConnection(fetchrow_results=[None])
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    token = _get_csrf_token(client)
    resp = client.post(
        f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]
    assert live_sid in ops_mod._last_schedule_run
    assert stale_sid not in ops_mod._last_schedule_run


async def _slow_admin_coro_factory() -> dict[str, object]:
    import asyncio

    await asyncio.sleep(0.15)
    return {"from_factory": True}


def test_schedule_run_now_honors_configured_payload_factory_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Admin run-now enforces ``TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT`` from settings."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    factory_path = f"{_slow_admin_coro_factory.__module__}.{_slow_admin_coro_factory.__qualname__}"

    # First verify the exact configured budget is forwarded to resolve_payload.
    seen_timeouts: list[float | None] = []

    async def _recording_resolve(
        payload_factory: str | None, raw_metadata: object, *, timeout_s: float | None = None
    ) -> dict[str, object]:
        seen_timeouts.append(timeout_s)
        return {"recorded": True}

    with monkeypatch.context() as patch:
        patch.setattr("taskq.web.admin.ops.resolve_payload", _recording_resolve)
        schedule_row = StubRecord(
            actor="cleanup", payload_factory=factory_path, enabled=True, metadata={}
        )
        actor_config_row = StubRecord(
            queue="default",
            max_attempts=3,
            retry_kind="transient",
            retry_base=None,
            retry_cap=None,
            retry_backoff=None,
            retry_jitter=None,
            max_pending=None,
            result_ttl=None,
            default_priority=None,
            actor_tags=None,
        )
        conn = _ScriptedConnection(fetchrow_results=[schedule_row, actor_config_row])
        backend = StubBackend(job_row=_stub_job_row(new_uuid()))
        client = _make_app(
            _ScriptedPool(conn),
            backend=backend,
            settings={"cron_payload_factory_timeout": "12.5"},
        )
        token = _get_csrf_token(client)
        resp = client.post(
            f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
        )
        assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
        assert seen_timeouts == [12.5]
        assert len(backend.enqueue_calls) == 1

    # Now drive the real resolve_payload through TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT:
    # a tight 0.03s budget rejects a 0.15s factory instead of waiting out a
    # hardcoded 5s fallback, while a 2.0s budget succeeds and enqueues the job.
    monkeypatch.setenv("TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT", "0.03")
    tight_row = StubRecord(actor="cleanup", payload_factory=factory_path, enabled=True, metadata={})
    tight_backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    tight_client = _make_app(
        _ScriptedPool(_ScriptedConnection(fetchrow_results=[tight_row])),
        backend=tight_backend,
    )
    tight_token = _get_csrf_token(tight_client)
    tight_resp = tight_client.post(
        f"/schedules/{new_uuid()}/run", data={"csrf_token": tight_token}, follow_redirects=False
    )
    assert tight_resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert "payload+factory+error" in tight_resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]
    assert len(tight_backend.enqueue_calls) == 0

    monkeypatch.setenv("TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT", "2.0")
    roomy_row = StubRecord(actor="cleanup", payload_factory=factory_path, enabled=True, metadata={})
    roomy_ac = StubRecord(
        queue="default",
        max_attempts=3,
        retry_kind="transient",
        retry_base=None,
        retry_cap=None,
        retry_backoff=None,
        retry_jitter=None,
        max_pending=None,
        result_ttl=None,
        default_priority=None,
        actor_tags=None,
    )
    roomy_backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    roomy_client = _make_app(
        _ScriptedPool(_ScriptedConnection(fetchrow_results=[roomy_row, roomy_ac])),
        backend=roomy_backend,
    )
    roomy_token = _get_csrf_token(roomy_client)
    roomy_resp = roomy_client.post(
        f"/schedules/{new_uuid()}/run", data={"csrf_token": roomy_token}, follow_redirects=False
    )
    assert roomy_resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert roomy_resp.headers["location"].endswith("/schedules")  # pyright: ignore[reportUnknownMemberType]
    assert len(roomy_backend.enqueue_calls) == 1
    assert roomy_backend.enqueue_calls[0].payload == {"from_factory": True}


# ── Rate-limit reset ─────────────────────────────────────────────────────


def test_rate_limit_reset_forbidden_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reset is disabled by default (admin_ui_allow_rate_limit_reset=False)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection()
    client = _make_app(_ScriptedPool(conn))
    token = _get_csrf_token(client)
    resp = client.post("/rate-limits/api%3Aglobal/reset", data={"csrf_token": token})
    assert resp.status_code == 403  # pyright: ignore[reportUnknownMemberType]


def test_rate_limit_reset_succeeds_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """When enabled and the bucket is memory-backed, reset succeeds and redirects."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET", "true")
    bucket = TokenBucket("api:global", capacity=3, refill_per_second=1.0, backend="memory")
    monkeypatch.setattr(rl_registry, "_rate_limits", {"api:global": bucket})
    conn = _ScriptedConnection()
    client = _make_app(_ScriptedPool(conn))
    token = _get_csrf_token(client)
    resp = client.post(
        "/rate-limits/api%3Aglobal/reset", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert resp.headers["location"].endswith("/rate-limits")  # pyright: ignore[reportUnknownMemberType]


def test_rate_limit_reset_pg_only_bucket_is_not_a_500(monkeypatch: pytest.MonkeyPatch) -> None:
    """A keyed bucket a worker published to PG renders on the rate-limits
    page (with its reset button) even in a standalone admin process whose
    registry is empty - clicking reset on such a row must answer with a
    clean, explanatory error, not the registry's raw KeyError as a 500."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET", "true")
    # The registry stays empty - the bucket exists only as a PG row.
    monkeypatch.setattr(rl_registry, "_rate_limits", {})
    conn = _ScriptedConnection()
    client = _make_app(_ScriptedPool(conn))
    token = _get_csrf_token(client)
    resp = client.post("/rate-limits/legacy-bucket/reset", data={"csrf_token": token})
    assert resp.status_code != 500  # pyright: ignore[reportUnknownMemberType]
    assert resp.status_code == 404  # pyright: ignore[reportUnknownMemberType]
    assert "not registered in this admin process" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_rate_limit_reset_timeout_is_a_503_with_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reset whose backend round trip outlives admin_acquire_timeout
    answers 503 with Retry-After - the same shape the pool checkout uses -
    never a parked request and never a raw TimeoutError 500."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET", "true")
    bucket = TokenBucket("api:global", capacity=3, refill_per_second=1.0, backend="memory")
    monkeypatch.setattr(rl_registry, "_rate_limits", {"api:global": bucket})

    async def _reset_raises_timeout(*_: object, **__: object) -> None:
        raise TimeoutError

    monkeypatch.setattr(rl_registry, "reset", _reset_raises_timeout)
    conn = _ScriptedConnection()
    client = _make_app(_ScriptedPool(conn))
    token = _get_csrf_token(client)
    resp = client.post(
        "/rate-limits/api%3Aglobal/reset", data={"csrf_token": token}, follow_redirects=False
    )
    assert resp.status_code == 503  # pyright: ignore[reportUnknownMemberType]
    assert resp.headers["retry-after"] == "2"  # pyright: ignore[reportUnknownMemberType]


# ── Rate-limits page ─────────────────────────────────────────────────────


def test_rate_limits_page_renders_with_no_configured_buckets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /rate-limits with an empty registry and empty PG rows renders successfully."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(rl_registry, "_rate_limits", {})
    conn = _ScriptedConnection(fetch_results=[[]])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_rate_limits_page_not_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """GET /rate-limits shows the not-installed notice when the table is missing."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(rl_registry, "_rate_limits", {})
    conn = _ScriptedConnection(raise_on={"fetch": UndefinedTableError("missing")})
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "rate limiting not installed" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_rate_limits_page_merges_pg_state_and_extra_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A configured bucket merges PG state; a PG-only bucket (not in registry) is appended."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bucket = TokenBucket("api:global", capacity=3, refill_per_second=1.0, backend="memory")
    monkeypatch.setattr(rl_registry, "_rate_limits", {"api:global": bucket})
    configured_row = StubRecord(
        bucket_name="api:global", kind="token_bucket", state="{}", updated_at=""
    )
    orphan_row = StubRecord(
        bucket_name="legacy-bucket", kind="token_bucket", state="{}", updated_at=""
    )
    conn = _ScriptedConnection(fetch_results=[[configured_row, orphan_row]])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "api:global" in resp.text  # pyright: ignore[reportUnknownMemberType]
    assert "legacy-bucket" in resp.text  # pyright: ignore[reportUnknownMemberType]


# ── Reservations page ────────────────────────────────────────────────────


def test_reservations_page_renders_with_no_configured_reservations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(rl_registry, "_reservations", {})
    conn = _ScriptedConnection(fetch_results=[[], []])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/reservations")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_reservations_page_not_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(rl_registry, "_reservations", {})
    conn = _ScriptedConnection(raise_on={"fetch": UndefinedTableError("missing")})
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/reservations")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "reservations not installed" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_reservations_page_merges_pg_state_and_extra_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A configured reservation merges PG counts; a PG-only bucket is appended."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    reservation = ConcurrencyReservation("premium-api", slots=5, lease=timedelta(seconds=30))
    monkeypatch.setattr(rl_registry, "_reservations", {"premium-api": reservation})

    configured_row = StubRecord(
        bucket_name="premium-api", held_count=2, free_count=3, total_slots=5
    )
    orphan_row = StubRecord(bucket_name="legacy-bucket", held_count=0, free_count=1, total_slots=1)

    # Fetch order with a configured reservation: the page reads
    # (reservations, held), sync_slots then reads per reservation
    # (existing, insert) through its own transaction - the shared stub
    # supports conn.transaction(), so the sync completes here instead of
    # erroring into the degraded no-refetch path - and the page refetches
    # (reservations, held) to render post-sync state.
    conn = _ScriptedConnection(
        fetch_results=[[configured_row, orphan_row], [], [], [], [configured_row, orphan_row], []]
    )
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/reservations")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "premium-api" in resp.text  # pyright: ignore[reportUnknownMemberType]
    assert "legacy-bucket" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_reservations_page_defaults_when_no_pg_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """A configured reservation with no matching PG row gets held=0/free=configured_slots."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    reservation = ConcurrencyReservation("premium-api", slots=5, lease=timedelta(seconds=30))
    monkeypatch.setattr(rl_registry, "_reservations", {"premium-api": reservation})
    conn = _ScriptedConnection(fetch_results=[[], []])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/reservations")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "premium-api" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_reservations_page_sync_slots_success_refetches(monkeypatch: pytest.MonkeyPatch) -> None:
    """When sync_slots succeeds, the reservations/held-slots rows are re-fetched."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    reservation = ConcurrencyReservation("premium-api", slots=5, lease=timedelta(seconds=30))
    monkeypatch.setattr(rl_registry, "_reservations", {"premium-api": reservation})

    async def _fake_sync_slots(
        reservations: object,
        pool: object,
        *,
        schema: str,
        timeout: "float | None" = None,  # noqa: ASYNC109  # Why: mirrors the production signature the route calls.
    ) -> None:
        return None

    monkeypatch.setattr("taskq.ratelimit.reservation.sync_slots", _fake_sync_slots)

    first_row = StubRecord(bucket_name="premium-api", held_count=0, free_count=5, total_slots=5)
    refetched_row = StubRecord(bucket_name="premium-api", held_count=1, free_count=4, total_slots=5)
    conn = _ScriptedConnection(fetch_results=[[first_row], [], [refetched_row], []])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/reservations")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "premium-api" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_reservations_page_excludes_foreign_schema_reservations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A registry reservation declared for a DIFFERENT schema is neither
    displayed nor passed to sync_slots - the process-global registry may
    carry foreign-schema reservations (the worker bootstrap filters for
    the same reason), and syncing one here would insert/delete rows in the
    local schema's reservation_slots table for a name it does not own."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    local = ConcurrencyReservation("local-res", slots=5, lease=timedelta(seconds=30))
    foreign = ConcurrencyReservation(
        "foreign-res", slots=5, lease=timedelta(seconds=30), schema="other_schema"
    )
    monkeypatch.setattr(rl_registry, "_reservations", {"local-res": local, "foreign-res": foreign})

    synced: list[list[str]] = []

    async def _spy_sync_slots(
        reservations: object,
        pool: object,
        *,
        schema: str,
        timeout: "float | None" = None,  # noqa: ASYNC109  # Why: mirrors the production signature the route calls.
    ) -> None:
        synced.append([r.name for r in reservations])  # type: ignore[union-attr]  # Why: test spy recording the names sync_slots was asked to reconcile.

    monkeypatch.setattr("taskq.ratelimit.reservation.sync_slots", _spy_sync_slots)

    conn = _ScriptedConnection(fetch_results=[[], [], [], []])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/reservations")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "local-res" in resp.text  # pyright: ignore[reportUnknownMemberType]
    assert "foreign-res" not in resp.text  # pyright: ignore[reportUnknownMemberType]
    assert synced == [["local-res"]]


def test_the_rate_limit_store_settings_view_is_built_once_per_schema() -> None:
    """One settings object per schema, for the process, not one per request.

    The rate-limit store delegates read exactly one setting off the object they
    are handed (``schema_name``), so the per-request
    ``WorkerSettings.load_from_dict`` the routes used to run bought model
    validation for a single string on every rate-limit view or reset. Identity
    is the contract: two views of one schema share
    the object, and a second schema gets its own (the delegates build Redis
    keys from ``schema_name``, so it must follow the router's schema rather
    than the process's env-loaded one).
    """
    from taskq.web.admin.ops import _rl_settings_for_schema

    _rl_settings_for_schema.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: the process-wide cache is the unit under test; it must start cold.

    first = _rl_settings_for_schema("taskq")
    second = _rl_settings_for_schema("taskq")
    other = _rl_settings_for_schema("tenant_b")

    assert first is second, "a second page view rebuilt the store settings"
    assert other is not first
    assert (first.schema_name, other.schema_name) == ("taskq", "tenant_b")


def test_rate_limits_route_reuses_the_cached_settings_across_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The route, not just the cache helper, avoids per-request model loads.

    A helper-only identity test would stay green if the HTTP handler went
    back to constructing ``WorkerSettings`` on every request. Drive the real
    route twice and observe the settings object crossing its store boundary:
    both calls must carry the same per-schema instance.
    """
    from taskq.web.admin.ops import _rl_settings_for_schema

    _rl_settings_for_schema.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: isolate the process-wide cache under test.
    seen: list[object] = []

    async def _peek_all(
        *,
        redis_client: object,
        pg_pool: object,
        clock: object,
        settings: object,
        timeout: object,  # noqa: ASYNC109  # Why: mirrors the registry boundary the route calls.
    ) -> dict[str, object]:
        seen.append(settings)
        return {}

    monkeypatch.setattr(rl_registry, "peek_all", _peek_all)
    monkeypatch.setattr(rl_registry, "_rate_limits", {})
    conn = _ScriptedConnection(fetch_results=[[], []])
    client = _make_app(_ScriptedPool(conn))
    try:
        first = client.get("/rate-limits")
        second = client.get("/rate-limits")

        assert first.status_code == 200  # pyright: ignore[reportUnknownMemberType]
        assert second.status_code == 200  # pyright: ignore[reportUnknownMemberType]
        assert len(seen) == 2
        assert seen[0] is seen[1], "the route rebuilt its settings for the second request"
        assert seen[0].schema_name == "taskq"  # type: ignore[attr-defined]  # Why: the route's settings boundary is the object under test.
    finally:
        _rl_settings_for_schema.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: do not leak the process-wide cache into sibling tests.


def test_reservations_page_never_re_ensures_a_keyed_reservation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Viewing the page must not resurrect a keyed bucket's reclaimed slots.

    Keyed reservation rows belong to the keyed lifecycle: the fleet sweep
    deletes them once the owning process goes idle, and the acquire path
    re-materialises them on next use. A page view that passed a keyed
    reservation into ``sync_slots`` would re-INSERT rows the sweep had just
    reclaimed - a read-only page performing the exact write it exists to
    show - so keyed primitives are display-only here. Static reservations
    still sync (the twin below), which is what keeps this a filter rather
    than a blanket skip.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    keyed = ConcurrencyReservation(
        "tenant-42:api", slots=4, lease=timedelta(seconds=30), keyed=True
    )
    static = ConcurrencyReservation("premium-api", slots=5, lease=timedelta(seconds=30))
    monkeypatch.setattr(
        rl_registry, "_reservations", {"tenant-42:api": keyed, "premium-api": static}
    )

    synced: list[list[str]] = []

    async def _spy_sync_slots(
        reservations: object,
        pool: object,
        *,
        schema: str,
        timeout: "float | None" = None,  # noqa: ASYNC109  # Why: mirrors the production signature the route calls.
    ) -> None:
        synced.append([r.name for r in reservations])  # type: ignore[union-attr]  # Why: test spy recording the names sync_slots was asked to reconcile.

    monkeypatch.setattr("taskq.ratelimit.reservation.sync_slots", _spy_sync_slots)

    conn = _ScriptedConnection(fetch_results=[[], [], [], []])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/reservations")

    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert synced == [["premium-api"]]


# ── Schedules page: UndefinedTableError branch ──────────────────────────


def test_schedules_page_not_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """GET /schedules shows the not-installed notice when cron_schedules is missing."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    conn = _ScriptedConnection(raise_on={"fetch": UndefinedTableError("missing")})
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/schedules")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "cron scheduling not installed" in resp.text  # pyright: ignore[reportUnknownMemberType]


# ── Schedule skip: cron expression never reaches a future fire time ─────


def test_schedule_skip_400_when_no_future_fire_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """The for/else 400 branch fires when compute_next_fire_after never
    advances past the database clock's now - and the skip UPDATE never runs
    (the 400 is raised before the write)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    stale = datetime(2000, 1, 1, tzinfo=UTC)
    db_now = datetime.now(UTC)

    def _fake_compute_next_fire_after(
        cron_expr: str, timezone_name: str, after: datetime, dst_strategy: str = "skip"
    ) -> list[datetime]:
        return [stale]

    monkeypatch.setattr(
        "taskq.web.admin.ops.compute_next_fire_after", _fake_compute_next_fire_after
    )
    row = StubRecord(
        cron_expr="* * * * *",
        timezone="UTC",
        dst_strategy="skip",
        next_fire_at=stale,
        db_now=db_now,
    )
    conn = _ScriptedConnection(fetchrow_results=[row])
    client = _make_app(_ScriptedPool(conn))
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/skip", data={"csrf_token": token})
    assert resp.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert not [sql for sql, _ in conn.execute_calls if "SET next_fire_at" in sql]


# ── _fetch_redis_rl_state: remaining branches ────────────────────────────


async def test_fetch_redis_rl_state_token_bucket_empty_raw_skips() -> None:
    """An empty hgetall result for a token bucket does not populate the result dict."""
    # StubPipelinedRedis's default hgetall reader is the empty-hash case.
    result = await _fetch_redis_rl_state(
        StubPipelinedRedis(), "taskq", [("api:global", "token_bucket")], read_timeout=1.0
    )
    assert result == {}


async def test_fetch_redis_rl_state_gcra_present() -> None:
    """sliding_window_gcra kind reads the TAT value via GET."""

    class _FakeRedis(StubPipelinedRedis):
        async def get(self, key: str) -> bytes:
            return b"12345.0"

    result = await _fetch_redis_rl_state(
        _FakeRedis(), "taskq", [("my_gcra", "sliding_window_gcra")], read_timeout=1.0
    )
    assert result is not None
    assert result["my_gcra"]["tat"] == "12345.0"


async def test_fetch_redis_rl_state_gcra_absent() -> None:
    """sliding_window_gcra kind with no TAT key present does not populate the result."""
    # StubPipelinedRedis's default get reader is the missing-key case.
    result = await _fetch_redis_rl_state(
        StubPipelinedRedis(), "taskq", [("my_gcra", "sliding_window_gcra")], read_timeout=1.0
    )
    assert result == {}


async def test_fetch_redis_rl_state_sliding_window_log_zero_count_skips() -> None:
    """A zero ZCARD count for sliding_window_log does not populate the result."""
    # StubPipelinedRedis's default zcard reader is the empty-zset case.
    result = await _fetch_redis_rl_state(
        StubPipelinedRedis(), "taskq", [("my_window", "sliding_window_log")], read_timeout=1.0
    )
    assert result == {}


async def test_fetch_redis_rl_state_unknown_kind_raises_value_error() -> None:
    """An unrecognized kind fails LOUD at the boundary, never silently.

    The validation runs while the pipeline's commands are built, before
    any Redis round trip, and outside the fetch's degrade-to-None guard:
    that guard exists for the transport being down, and an unknown kind
    is a caller bug (the registry only emits the three kinds) -
    swallowing it would convert a loud validation failure into a silent
    whole-page degrade. A mis-kind bucket must not masquerade as a
    bucket with no state either.
    """

    class _RecordingRedis(StubPipelinedRedis):
        def __init__(self) -> None:
            self.commands: list[object] = []

        async def hgetall(self, key: str) -> dict[str, str]:
            self.commands.append(key)
            return {}

    redis = _RecordingRedis()
    with pytest.raises(ValueError, match="unknown rate-limit kind"):
        await _fetch_redis_rl_state(redis, "taskq", [("mystery", "unknown_kind")], read_timeout=1.0)
    assert redis.commands == [], "validation must land before any Redis round trip"


# ── Rate-limits page: sliding-window / unknown-kind / redis-backend branches ──


def test_rate_limits_page_renders_sliding_window_and_unknown_kind_buckets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registry entries that are SlidingWindow or duck-typed unknown kinds render."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    sw = SlidingWindow("api:window", limit=10, window=timedelta(seconds=60), backend="redis")

    class _UnknownPrimitive:
        backend = "memory"

    monkeypatch.setattr(
        rl_registry,
        "_rate_limits",
        {"api:window": sw, "api:mystery": _UnknownPrimitive()},
    )
    conn = _ScriptedConnection(fetch_results=[[]])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "api:window" in resp.text  # pyright: ignore[reportUnknownMemberType]
    assert "api:mystery" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_rate_limits_page_live_states_populate_all_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """peek_all results with retry_after/capacity/limit/window/style/refill populate live_states."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bucket = TokenBucket("api:global", capacity=3, refill_per_second=1.0, backend="memory")
    monkeypatch.setattr(rl_registry, "_rate_limits", {"api:global": bucket})

    fake_state = RateLimitState(
        bucket_name="api:global",
        backend="memory",
        is_exhausted=True,
        tokens_remaining=0.0,
        remaining=0.0,
        retry_after=timedelta(seconds=5),
        capacity=3.0,
        limit=10,
        window=timedelta(seconds=60),
        style="log",
        refill_per_second=1.0,
    )

    fake_state_no_capacity = RateLimitState(
        bucket_name="api:window",
        backend="memory",
        is_exhausted=False,
        tokens_remaining=0.0,
        remaining=5.0,
        retry_after=None,
        capacity=None,
        limit=None,
        window=None,
        style=None,
        refill_per_second=None,
    )

    captured: dict[str, object] = {}

    async def _fake_peek_all(
        *,
        redis_client: object,
        pg_pool: object,
        clock: object,
        settings: object,
        timeout: "float | None" = None,  # noqa: ASYNC109  # Why: mirrors the production signature the route calls.
    ) -> dict[str, RateLimitState]:
        captured["timeout"] = timeout
        return {"api:global": fake_state, "api:window": fake_state_no_capacity}

    monkeypatch.setattr(rl_registry, "peek_all", _fake_peek_all)
    conn = _ScriptedConnection(fetch_results=[[]])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    # The pass is bounded by the admin UI's own backend-wait setting: a hung
    # broker must degrade the page after it, not park the request.
    assert captured["timeout"] == 5.0


def test_rate_limits_page_peek_all_failure_is_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    """A peek_all failure is caught and logged; the page still renders."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bucket = TokenBucket("api:global", capacity=3, refill_per_second=1.0, backend="memory")
    monkeypatch.setattr(rl_registry, "_rate_limits", {"api:global": bucket})

    async def _fake_peek_all_raises(
        *,
        redis_client: object,
        pg_pool: object,
        clock: object,
        settings: object,
        timeout: "float | None" = None,  # noqa: ASYNC109  # Why: mirrors the production signature the route calls.
    ) -> dict[str, RateLimitState]:
        raise RuntimeError("peek failed")

    monkeypatch.setattr(rl_registry, "peek_all", _fake_peek_all_raises)
    conn = _ScriptedConnection(fetch_results=[[]])
    client = _make_app(_ScriptedPool(conn))
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]


def test_rate_limits_page_with_redis_client_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    """When a redis_client is configured, redis_available/redis_state are populated."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bucket = TokenBucket("api:global", capacity=3, refill_per_second=1.0, backend="redis")
    monkeypatch.setattr(rl_registry, "_rate_limits", {"api:global": bucket})

    class _FakeRedis(StubPipelinedRedis):
        async def hgetall(self, key: str) -> dict[str, str]:
            return {"tokens": "2"}

    conn = _ScriptedConnection(fetch_results=[[]])
    client = _make_app(_ScriptedPool(conn), redis_client=_FakeRedis())
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "Redis State" in resp.text  # pyright: ignore[reportUnknownMemberType]


def test_rate_limits_page_redis_configured_but_fetch_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """redis_available flips back to False when _fetch_redis_rl_state returns None."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bucket = TokenBucket("api:global", capacity=3, refill_per_second=1.0, backend="redis")
    monkeypatch.setattr(rl_registry, "_rate_limits", {"api:global": bucket})

    async def _fake_fetch_redis_rl_state(
        redis_client: object, schema: str, names: object, *, read_timeout: float
    ) -> None:
        return None

    monkeypatch.setattr("taskq.web.admin.ops._fetch_redis_rl_state", _fake_fetch_redis_rl_state)

    class _FakeRedis:
        pass

    conn = _ScriptedConnection(fetch_results=[[]])
    client = _make_app(_ScriptedPool(conn), redis_client=_FakeRedis())
    resp = client.get("/rate-limits")
    assert resp.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "Redis state unavailable" in resp.text  # pyright: ignore[reportUnknownMemberType]
