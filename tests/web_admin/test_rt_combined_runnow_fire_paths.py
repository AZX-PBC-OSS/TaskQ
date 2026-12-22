"""The admin run-now fire path: singleton parity, fire-default projection,
and the worker-free request surface.

A run-now fire is the third server-side fire path beside the client enqueue
and the cron tick, and it must answer the same questions the other two do:

* a singleton actor's fire carries ``metadata["singleton"]`` (the flag the
  ``jobs_singleton_uniq`` partial index and every singleton preflight key
  on), otherwise the row is invisible to the singleton contract in both
  directions;
* the actor's declared fire defaults reach the enqueued job through the
  shared :func:`taskq._fire_policy.build_fire_enqueue_args` -- the same
  builder the cron tick uses -- with the stored ``actor_config`` row still
  authoritative for everything an operator can set;
* a live singleton job refuses the fire with a redirect naming the
  singleton collision, never the ``max_pending`` cap:
  ``SingletonCollisionError`` is a ``BackpressureError`` subclass, so the
  order of the handler's ``except`` arms is load-bearing;
* the request itself never imports ``taskq.worker`` -- a handler-local
  worker import would keep the admin package unimportable in a worker-free
  process while every module-level import check stayed green.
"""

from __future__ import annotations

import builtins
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")
from fastapi import FastAPI
from fastapi.testclient import TestClient

from taskq._fire_policy import ActorFirePolicy, project_actor_fire_policy
from taskq._ids import new_uuid
from taskq.actor import ActorRef, actor
from taskq.exceptions import SingletonCollisionError
from taskq.retry import RetryPolicy
from taskq.settings import TaskQSettings
from taskq.testing.actor import EmptyPayload
from taskq.web.admin import compile_admin_router, create_router, setup_admin_state

from . import StubBackend, StubConnection, StubPool, StubRecord, _stub_job_row
from ._fixtures import legacy_wired_admin_app

pytestmark = [pytest.mark.fastapi]


class _OneShotAcquire:
    async def __aenter__(self) -> StubConnection:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass

    def __init__(self, conn: StubConnection) -> None:
        self._conn = conn


class _ScriptedPool(StubPool):
    """StubPool handing out one scripted connection."""

    def __init__(self, conn: StubConnection) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> _OneShotAcquire:  # type: ignore[override]  # Why: the stub narrows the context type; asyncpg's real acquire returns a wider context.
        return _OneShotAcquire(self._conn)


class _CollisionBackend(StubBackend):
    """Backend whose enqueue raises the singleton collision the Layer-1
    preflight / partial index produce."""

    def __init__(self) -> None:
        super().__init__(job_row=_stub_job_row(new_uuid()))
        self.enqueue_calls: list[Any] = []

    async def enqueue(self, args: Any) -> Any:
        self.enqueue_calls.append(args)
        raise SingletonCollisionError(
            actor=args.actor,
            blocking_job_id=UUID("00000000-0000-0000-0000-000000000001"),
        )


def _make_app(pool: Any, **kwargs: Any) -> TestClient:
    bundle = create_router(pool, **kwargs)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)  # type: ignore[arg-type]


def _get_csrf_token(client: TestClient) -> str:
    client.get("/queues")
    return client.cookies.get("taskq_csrf_token") or ""


def _run_now_rows(
    *,
    max_pending: int | None = None,
    result_ttl: float | None = None,
    default_priority: int | None = None,
    actor_tags: list[str] | None = None,
) -> tuple[StubRecord, StubRecord]:
    schedule_row = StubRecord(actor="cleanup", payload_factory=None, enabled=True, metadata={})
    actor_config_row = StubRecord(
        queue="default",
        max_attempts=3,
        retry_kind="transient",
        retry_base=None,
        retry_cap=None,
        retry_backoff=None,
        retry_jitter=None,
        max_pending=max_pending,
        result_ttl=result_ttl,
        default_priority=default_priority,
        # asyncpg hands a text[] back as a list, so the stub mirrors the real
        # record and the handler's tuple conversion stays under test.
        actor_tags=actor_tags,
    )
    return schedule_row, actor_config_row


def test_run_now_on_singleton_actor_stamps_the_singleton_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A run-now fire for an actor the registry declares singleton carries
    ``metadata["singleton"]``, exactly as the client and cron fire paths
    do: without the flag the row is invisible to the ``jobs_singleton_uniq``
    index and to every later singleton preflight for the actor, and the
    "at most one active job" contract is silently gone from the admin
    surface."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": ActorFirePolicy(singleton=True)},
    )
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    assert backend.enqueue_calls[0].metadata.get("singleton") is True
    # Provenance parity is unchanged.
    assert backend.enqueue_calls[0].metadata.get("cron_schedule_id") == str(sid)


def test_run_now_singleton_collision_names_the_real_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a live singleton job blocks the fire, the redirect names the
    singleton collision, not "at max_pending cap": SingletonCollisionError
    is a BackpressureError subclass, and the catch-all answered it with a
    reason that is factually wrong."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = _CollisionBackend()
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": ActorFirePolicy(singleton=True)},
    )
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    location = resp.headers["location"]  # pyright: ignore[reportUnknownMemberType]
    assert "error=" in location
    assert "max_pending" not in location
    assert "singleton" in location
    # The refusal wrote nothing: the collision refused the enqueue.
    assert len(backend.enqueue_calls) == 1


def test_run_now_non_singleton_actor_stamps_no_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Over-refusal guard: an actor whose fire policy does not declare
    singleton enqueues exactly as before (no invented flag)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": ActorFirePolicy(singleton=False)},
    )
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    assert "singleton" not in backend.enqueue_calls[0].metadata


def test_run_now_unknown_policy_host_still_enqueues(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A host that supplies no fire-policy mapping (the registry-less
    residual on a backend-enabled router) keeps the documented behaviour: no
    flag, no refusal. Its stored zero result TTL remains an
    immediate-expiry instruction, not NULL."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows(max_pending=2, result_ttl=0.0)
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(_ScriptedPool(conn), backend=backend)
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    assert "singleton" not in backend.enqueue_calls[0].metadata
    assert backend.enqueue_calls[0].max_pending == 2
    assert backend.enqueue_calls[0].result_ttl == timedelta(0)
    assert not [
        e for e in structlog_capture if e.get("event") == "schedule-run-missing-fire-policy"
    ], "the normal setup path already emitted its router-level startup warning"


def _declared_cleanup_actor() -> ActorRef[EmptyPayload, None]:
    """The real producer of a fire policy: an ``@actor(...)`` declaration."""

    @actor(
        name="cleanup",
        singleton=True,
        max_pending=9,
        priority=4,
        start_to_close=timedelta(minutes=3),
        retry=RetryPolicy(kind="indefinite", time_budget=timedelta(hours=2)),
    )
    async def cleanup(payload: EmptyPayload) -> None:
        pass

    return cleanup


@pytest.mark.parametrize(
    ("stored_max_pending", "expected_max_pending"),
    [(None, 9), (2, 2)],
    ids=["policy-literal-falls-through", "stored-cap-wins"],
)
def test_run_now_projects_the_declared_fire_policy(
    monkeypatch: pytest.MonkeyPatch,
    stored_max_pending: int | None,
    expected_max_pending: int,
) -> None:
    """The run-now handler builds its args through the shared builder, so the
    actor's whole declared fire policy reaches the backend: priority, the
    per-attempt timeout, the indefinite retry budget's schedule-to-close
    interval, the singleton stamp -- and the ``max_pending`` resolution the
    other two fire paths apply (a stored cap is authoritative over the
    registry literal, a NULL stored cap leaves the literal standing)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    policy = project_actor_fire_policy(_declared_cleanup_actor())
    schedule_row, actor_config_row = _run_now_rows(max_pending=stored_max_pending, result_ttl=900.0)
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn), backend=backend, actor_fire_policies={"cleanup": policy}
    )
    sid = new_uuid()
    token = _get_csrf_token(client)
    resp = client.post(f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False)

    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    enqueued = backend.enqueue_calls[0]
    assert enqueued.priority == 4
    assert enqueued.start_to_close == timedelta(minutes=3)
    assert enqueued.schedule_to_close_interval == timedelta(hours=2)
    assert enqueued.result_ttl == timedelta(seconds=900)
    assert enqueued.max_pending == expected_max_pending
    assert enqueued.metadata == {"cron_schedule_id": str(sid), "singleton": True}


class _SingletonCapacityPolicy:
    """The policy shape existing hosts supplied before deadline fields existed."""

    def __init__(self, *, singleton: bool, max_pending: int | None) -> None:
        self.singleton = singleton
        self.max_pending = max_pending


def test_run_now_accepts_the_existing_singleton_and_capacity_policy_shape(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Adding declaration fields must not break an embedded host's existing
    policy objects: their singleton and capacity behavior remains intact, and
    fields they cannot know retain the enqueue defaults."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows(max_pending=None)
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": _SingletonCapacityPolicy(singleton=True, max_pending=6)},
    )
    sid = new_uuid()

    resp = client.post(
        f"/schedules/{sid}/run",
        data={"csrf_token": _get_csrf_token(client)},
        follow_redirects=False,
    )

    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    enqueued = backend.enqueue_calls[0]
    assert enqueued.max_pending == 6
    assert enqueued.metadata == {"cron_schedule_id": str(sid), "singleton": True}
    assert enqueued.priority == 0
    assert enqueued.start_to_close is None
    assert enqueued.schedule_to_close_interval is None


@pytest.mark.parametrize(
    "fire_policies",
    [
        pytest.param({}, id="empty-mapping"),
        pytest.param(
            {"some_other_actor": ActorFirePolicy(singleton=True)}, id="unrelated-actor-only"
        ),
    ],
)
def test_run_now_missing_actor_in_policy_mapping_warns_once_and_still_enqueues(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[dict[str, Any]],
    fire_policies: dict[str, ActorFirePolicy],
) -> None:
    """A supplied mapping that omits this actor is a per-actor gap the
    stored row cannot cover: exactly one ``schedule-run-missing-fire-policy``
    event per (app, actor) discloses it while the fire still lands on the
    stored row alone -- a re-trigger must not re-log the same disclosure."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn = StubConnection()
    # Four scripted rows: two fetchrows per run-now, two run-nows below.
    conn.fetchrow = _scripted_fetchrow(  # type: ignore[method-assign]
        [schedule_row, actor_config_row, schedule_row, actor_config_row]
    )
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies=fire_policies,
    )
    token = _get_csrf_token(client)

    first = client.post(
        f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
    )
    assert first.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    assert "singleton" not in backend.enqueue_calls[0].metadata, (
        "an actor missing from the mapping gets no singleton stamp, exactly "
        "the gap the warning discloses"
    )

    second = client.post(
        f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
    )
    assert second.status_code == 303  # pyright: ignore[reportUnknownMemberType]

    events = [e for e in structlog_capture if e.get("event") == "schedule-run-missing-fire-policy"]
    assert len(events) == 1, "the same (app, actor) gap warns once, not per request"
    assert events[0].get("actor") == "cleanup"
    assert "stored priority and tags still apply" in str(events[0].get("detail", ""))
    remedy = str(events[0].get("remedy", ""))
    assert "create_router(actor_fire_policies=...)" in remedy, (
        "the remedy names the legacy factory's parameter"
    )
    assert "bind(actor_fire_policies=...)" in remedy, (
        "the remedy names the blueprint bind's parameter too: a compiled "
        "router accepts actor fire policies at bind, not at compile"
    )
    assert len(backend.enqueue_calls) == 2, "the fire proceeds either way"


def test_run_now_legacy_manual_backend_without_policies_discloses_the_gap(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """Legacy manual wiring can supply the Backend only as
    ``app.state.backend``. The factory cannot see that fallback at startup,
    so the first run-now must disclose the absent policy mapping rather than
    silently enqueueing without the declaration's fire defaults."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    app, _bundle = legacy_wired_admin_app(_ScriptedPool(conn), schema="taskq", base_path="/legacy")
    # The old host wired the Backend directly into state; create_router saw
    # no backend argument and therefore could not emit its startup warning.
    app.state.backend = backend
    client = TestClient(app)
    client.get("/legacy/queues")
    token = client.cookies.get("taskq_csrf_token") or ""

    resp = client.post(
        f"/legacy/schedules/{new_uuid()}/run",
        data={"csrf_token": token},
        follow_redirects=False,
    )

    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    events = [e for e in structlog_capture if e.get("event") == "schedule-run-missing-fire-policy"]
    assert len(events) == 1
    assert events[0].get("actor") == "cleanup"


def test_run_now_legacy_policy_object_warns_once_naming_the_defaulted_fields(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A legacy two-field policy object keeps working (its singleton and
    capacity behavior intact, the newer fields at their enqueue defaults),
    but the silent fallback is disclosed: one
    ``schedule-run-legacy-fire-policy`` event naming the defaulted fields.
    With nothing synced into the stored row, priority and tags are among
    them -- nothing else can supply those two."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows(max_pending=None)
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow(  # type: ignore[method-assign]
        [schedule_row, actor_config_row, schedule_row, actor_config_row]
    )
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": _SingletonCapacityPolicy(singleton=True, max_pending=6)},
    )
    token = _get_csrf_token(client)

    first = client.post(
        f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
    )
    assert first.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert backend.enqueue_calls[0].max_pending == 6
    assert backend.enqueue_calls[0].metadata.get("singleton") is True
    assert backend.enqueue_calls[0].priority == 0
    assert backend.enqueue_calls[0].tags == ()

    second = client.post(
        f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
    )
    assert second.status_code == 303  # pyright: ignore[reportUnknownMemberType]

    events = [e for e in structlog_capture if e.get("event") == "schedule-run-legacy-fire-policy"]
    assert len(events) == 1, "the same (router, actor) legacy policy warns once"
    assert sorted(events[0].get("defaulted_fields", [])) == [
        "priority",
        "schedule_to_close_interval",
        "start_to_close",
        "tags",
    ]


def test_run_now_legacy_policy_warning_omits_fields_the_stored_row_supplies(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A standalone Admin UI deployment still syncs priority and tags into
    ``actor_config``, so a legacy policy object's disclosure must not claim
    those two were left at their enqueue defaults: the fire stamps the stored
    values, and warning about them would send the operator chasing a gap that
    does not exist. The other older fields stay reported."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows(
        max_pending=None, default_priority=5, actor_tags=["nightly", "billing"]
    )
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": _SingletonCapacityPolicy(singleton=True, max_pending=6)},
    )

    resp = client.post(
        f"/schedules/{new_uuid()}/run",
        data={"csrf_token": _get_csrf_token(client)},
        follow_redirects=False,
    )

    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    enqueued = backend.enqueue_calls[0]
    assert enqueued.priority == 5
    assert enqueued.tags == ("nightly", "billing")
    events = [e for e in structlog_capture if e.get("event") == "schedule-run-legacy-fire-policy"]
    assert len(events) == 1
    assert sorted(events[0].get("defaulted_fields", [])) == [
        "schedule_to_close_interval",
        "start_to_close",
    ]


def test_run_now_full_policy_with_default_values_emits_no_policy_warnings(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """A full ``ActorFirePolicy`` reports no missing fields whatever its
    values: ``priority=0`` and ``None`` deadlines are declared defaults, not
    silent fallbacks, so the run-now path emits no policy disclosure."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": ActorFirePolicy(priority=0)},
    )

    resp = client.post(
        f"/schedules/{new_uuid()}/run",
        data={"csrf_token": _get_csrf_token(client)},
        follow_redirects=False,
    )

    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1
    policy_events = [
        e
        for e in structlog_capture
        if e.get("event") in {"schedule-run-missing-fire-policy", "schedule-run-legacy-fire-policy"}
    ]
    assert policy_events == []


def test_two_routers_keep_independent_run_now_warn_once_state(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[dict[str, Any]],
) -> None:
    """The warn-once state is per app, never module-global: two routers
    in one process each disclose the same missing actor once -- the second
    router's disclosure must not be silenced by the first router's, nor may
    one router's second fire re-log its own."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn_a = StubConnection()
    conn_a.fetchrow = _scripted_fetchrow(  # type: ignore[method-assign]
        [schedule_row, actor_config_row, schedule_row, actor_config_row]
    )
    conn_b = StubConnection()
    conn_b.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    client_a = _make_app(
        _ScriptedPool(conn_a),
        backend=StubBackend(job_row=_stub_job_row(new_uuid())),
        actor_fire_policies={"some_other_actor": ActorFirePolicy()},
    )
    client_b = _make_app(
        _ScriptedPool(conn_b),
        backend=StubBackend(job_row=_stub_job_row(new_uuid())),
        actor_fire_policies={"some_other_actor": ActorFirePolicy()},
    )

    for client in (client_a, client_a, client_b):
        resp = client.post(
            f"/schedules/{new_uuid()}/run",
            data={"csrf_token": _get_csrf_token(client)},
            follow_redirects=False,
        )
        assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]

    events = [e for e in structlog_capture if e.get("event") == "schedule-run-missing-fire-policy"]
    assert len(events) == 2, (
        "one disclosure per app: router A's second fire is silent, router "
        "B's first fire is not swallowed by router A's state"
    )


def test_two_bound_apps_on_shared_blueprint_keep_independent_run_now_warn_once_state(
    structlog_capture: list[dict[str, Any]],
) -> None:
    """Apps sharing one compiled blueprint keep independent run-now warn-once
    latches: app A's disclosure suppresses repeats on app A only, never app B's
    first equivalent missing-policy fire."""
    dev_settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_ADMIN_ACTIONS_ENABLED": "true",
            "TASKQ_ADMIN_UI_SECURE_COOKIES": "false",
        }
    )
    schedule_row, actor_config_row = _run_now_rows()
    conn_a = StubConnection()
    conn_a.fetchrow = _scripted_fetchrow(  # type: ignore[method-assign]
        [schedule_row, actor_config_row, schedule_row, actor_config_row]
    )
    conn_b = StubConnection()
    conn_b.fetchrow = _scripted_fetchrow(  # type: ignore[method-assign]
        [schedule_row, actor_config_row, schedule_row, actor_config_row]
    )

    blueprint = compile_admin_router(enable_workflows=True)
    bundle_a = blueprint.bind(
        _ScriptedPool(conn_a),
        backend=StubBackend(job_row=_stub_job_row(new_uuid())),
        actor_fire_policies={"some_other_actor": ActorFirePolicy()},
        settings=dev_settings,
    )
    bundle_b = blueprint.bind(
        _ScriptedPool(conn_b),
        backend=StubBackend(job_row=_stub_job_row(new_uuid())),
        actor_fire_policies={"some_other_actor": ActorFirePolicy()},
        settings=dev_settings,
    )
    assert bundle_a.router is bundle_b.router

    app_a = FastAPI()
    setup_admin_state(app_a, bundle_a)
    app_a.include_router(bundle_a.router)
    app_b = FastAPI()
    setup_admin_state(app_b, bundle_b)
    app_b.include_router(bundle_b.router)

    with TestClient(app_a) as client_a, TestClient(app_b) as client_b:
        for client in (client_a, client_a, client_b, client_b):
            resp = client.post(
                f"/schedules/{new_uuid()}/run",
                data={"csrf_token": _get_csrf_token(client)},
                follow_redirects=False,
            )
            assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]

    events = [e for e in structlog_capture if e.get("event") == "schedule-run-missing-fire-policy"]
    assert len(events) == 2, (
        "one disclosure per bound app: app A's second fire is silent, app B's "
        "first fire is not swallowed by app A's shared closure latch, and app "
        "B's second fire is silent"
    )


def test_run_now_request_never_imports_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The admin package's worker-free surface must hold for the request
    path, not only at module import.

    Any suite that touches the worker already has ``taskq.worker`` in
    ``sys.modules``, so a module-level import check cannot see a
    handler-local ``from taskq.worker...`` -- the shape this handler once
    used for the shared fire-default helpers. The guard wraps
    ``builtins.__import__``, which every import statement calls even for an
    already-cached module: an import of the worker, or of any worker
    submodule, fails the request instead of passing on a cached module.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    schedule_row, actor_config_row = _run_now_rows()
    conn = StubConnection()
    conn.fetchrow = _scripted_fetchrow([schedule_row, actor_config_row])  # type: ignore[method-assign]
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    client = _make_app(
        _ScriptedPool(conn),
        backend=backend,
        actor_fire_policies={"cleanup": ActorFirePolicy(singleton=True)},
    )
    sid = new_uuid()
    # Outside the guard: this first render loads the admin templates.
    token = _get_csrf_token(client)

    worker_imports: list[str] = []
    real_import = builtins.__import__

    def guarded_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "taskq.worker" or name.startswith("taskq.worker."):
            worker_imports.append(name)
            raise ImportError(f"admin run-now must not import {name}")
        return real_import(name, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(builtins, "__import__", guarded_import)
        resp = client.post(
            f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False
        )

    assert worker_imports == []
    assert resp.status_code == 303  # pyright: ignore[reportUnknownMemberType]
    assert len(backend.enqueue_calls) == 1


def _scripted_fetchrow(results: list[StubRecord | None]) -> Any:
    async def _fetchrow(query: str, *args: object) -> StubRecord | None:
        if not results:
            return None
        return results.pop(0)

    return _fetchrow
