"""Smoke tests for the example apps' entry points.

Import, config-loading, and CLI-parsing checks need no containers.
``test_trigger_app_enqueue`` drives ``examples.app`` through ``TestClient``
against testcontainers PG + Redis to verify the trigger app can enqueue a job
and redirect to the admin sidecar. The FastAPI example's own assembly is
exercised in ``tests/test_fastapi_app.py``.
"""

import asyncio
import re
from pathlib import Path
from types import ModuleType
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_base62

pytestmark = pytest.mark.examples


# ── Actor import smoke ────────────────────────────────────────


def test_actor_imports() -> None:
    """Import all 9 actors from ``examples.actors``; each is an
    ``ActorRef`` with a ``payload_type`` that is a Pydantic ``BaseModel``
    subclass."""
    from examples.actors import (
        counter,
        deferred,
        flaky,
        inmemory_rate_limited,
        reserved,
        snoozer,
        ticker,
        token_rate_limited,
        window_rate_limited,
    )

    from taskq import ActorRef

    actors = [
        counter,
        flaky,
        snoozer,
        deferred,
        window_rate_limited,
        token_rate_limited,
        inmemory_rate_limited,
        reserved,
        ticker,
    ]
    for ref in actors:
        assert isinstance(ref, ActorRef), f"{ref!r} is not an ActorRef"
        assert issubclass(ref.payload_type, BaseModel), (
            f"{ref.name}.payload_type is not a BaseModel subclass"
        )


def test_ticker_cron_auto_registered() -> None:
    """The ``ticker`` actor's cron schedule is registered at import time
    via the ``cron()`` call in ``examples.actors.ticker``. The
    schedule appears in ``get_registered_crons()`` with the correct
    expression and actor name.

    Manual verification: after ``docker compose up``, the ticker
    schedule is visible at ``http://localhost:8001/admin/schedules``
    with ``enabled=true`` and a ``next_fire_at`` within 30 seconds
    of startup.
    """
    from examples.actors.ticker import ticker

    from taskq import ActorRef
    from taskq.scheduler import get_registered_crons

    assert isinstance(ticker, ActorRef)
    assert ticker.name == "ticker"

    specs = get_registered_crons()
    ticker_specs = [s for s in specs if s.actor == "ticker"]
    assert len(ticker_specs) >= 1, "ticker cron schedule not registered"
    spec = ticker_specs[-1]
    assert spec.cron_expr == "* * * * * */30"
    assert spec.name == "ticker"
    assert spec.enabled is True


# ── Standalone example files smoke ─────────────────────────────────────


def test_workgroup_toml_loads_and_validates() -> None:
    """``examples/workgroup.toml`` loads through TaskQ's public workgroup
    config loader: the ``examples.worker:CLI_ACTORS`` registry resolves at
    import time and both supervised children parse with their declared
    queue, concurrency, and poll budgets."""
    from taskq.worker.workgroup import load_workgroup_config

    repo_root = Path(__file__).resolve().parents[1]
    cfg = load_workgroup_config(repo_root / "examples" / "workgroup.toml")

    assert cfg.actors == "examples.worker:CLI_ACTORS"
    assert [w.name for w in cfg.workers] == ["api", "background"]
    api, background = cfg.workers
    assert api.queues == ["examples"]
    assert api.max_concurrency == 8
    assert api.poll_interval == 0.5
    assert api.health.enabled is True
    assert background.queues == ["examples"]
    assert background.max_concurrency == 2
    assert background.poll_interval == 2.0
    assert background.health.enabled is False
    assert cfg.supervisor.shutdown_grace == 100.0


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        pytest.param(
            [],
            {"backfill": None, "cancel": None, "list": False, "realworld": False},
            id="default-enqueues-one-job",
        ),
        pytest.param(
            ["--backfill", "100"],
            {"backfill": 100, "cancel": None, "list": False, "realworld": False},
            id="backfill-batch",
        ),
        pytest.param(
            ["--cancel", "0f8c6b2e-93a1-4c7d-8f3a-2b5e9d1a4c6f"],
            {
                "backfill": None,
                "cancel": UUID("0f8c6b2e-93a1-4c7d-8f3a-2b5e9d1a4c6f"),
                "list": False,
                "realworld": False,
            },
            id="cancel-by-job-id",
        ),
        pytest.param(
            ["--list"],
            {"backfill": None, "cancel": None, "list": True, "realworld": False},
            id="list-recent-jobs",
        ),
        pytest.param(
            ["--realworld"],
            {"backfill": None, "cancel": None, "list": False, "realworld": True},
            id="realworld-actors",
        ),
    ],
)
def test_client_script_cli_parses_flags(argv: list[str], expected: dict[str, object]) -> None:
    """``examples/client_script.py`` parses every declared flag through its
    extracted parser builder - real argument parsing, no TaskQ client and
    no PostgreSQL connection."""
    from examples.client_script import build_parser

    args = build_parser().parse_args(argv)

    assert args.backfill == expected["backfill"]
    assert args.cancel == expected["cancel"]
    assert args.list == expected["list"]
    assert args.realworld == expected["realworld"]


def test_otel_setup_imports_without_touching_global_providers() -> None:
    """``examples/otel_setup.py`` imports cleanly (its OTel SDK imports are
    function-local, so no [otel] extra is needed) and exposes the setup and
    entry-point callables. Importing must not initialize the global tracer
    or meter providers: only ``setup_otel()`` does that, at operator
    run time."""
    import opentelemetry.metrics as otel_metrics
    import opentelemetry.trace as otel_trace

    tracer_provider_before = otel_trace.get_tracer_provider()
    meter_provider_before = otel_metrics.get_meter_provider()

    import examples.otel_setup

    assert callable(examples.otel_setup.setup_otel)
    assert callable(examples.otel_setup.main)
    assert otel_trace.get_tracer_provider() is tracer_provider_before, (
        "importing examples.otel_setup initialized a global tracer provider"
    )
    assert otel_metrics.get_meter_provider() is meter_provider_before, (
        "importing examples.otel_setup initialized a global meter provider"
    )


# ── Trigger app enqueue smoke ──────────────────────────────────


def _fresh_trigger_app() -> ModuleType:
    """``examples.app`` imported FRESH, under the caller's settings env.

    Why this exists (a CI import-order hazard): ``examples/app.py`` freezes
    ``settings = TaskQSettings.load()`` at IMPORT time - the operator-true
    pattern (a real deployment configures via the environment, once, before
    the app serves). The operator surface stays exactly as documented; the
    TEST adapts. The hazard is import ORDER inside one xdist worker process:
    any earlier test that imports ``examples.app`` without
    ``TASKQ_PG_DSN`` set (an API-side module does - it stubs
    ``app.state.tq`` and never enters the lifespan, so the frozen DSN is
    invisible to it) leaves the module cached in ``sys.modules`` with
    settings pinned to the field DEFAULT - the one hardcoded-port surface
    left in the tree, ``postgresql://…@localhost:5432/taskq``
    (``TaskQSettings.pg_dsn``). This test's later ``from examples.app
    import app`` then hits the cache, and the lifespan dials the dead
    default ``127.0.0.1:5432`` while the shared container lives on its
    mapped port (``localhost:32768``) - the ``Connect call failed
    ('127.0.0.1', 5432)`` signature every red leg showed. Dropping the
    module and re-importing re-runs the import-time ``load()`` under THIS
    test's env, so the app's pool, migrations and redis client all
    resolve the mapped-port DSN the fixtures provisioned.

    The FastAPI example needs none of this:
    ``examples/fastapi_app/main.py`` loads its settings inside the
    lifespan, at startup, from the live environment.
    """
    import sys

    sys.modules.pop("examples.app", None)
    import examples.app

    return examples.app


async def _migrate(dsn: str, schema: str) -> None:
    """Drop the test schema and apply all migrations."""
    from taskq.migrate import apply_pending

    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()


@pytest.mark.integration
@pytest.mark.redis
def test_trigger_app_enqueue(
    pg_dsn: str,
    redis_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TestClient(app) from examples.app: GET / returns 200 with
    actor names; POST /enqueue/counter answers the one success envelope
    (201 {"job_id","url"}) whose url keys at the admin job page."""
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_REDIS_URL", redis_url)
    schema = f"tes_trigger_{new_base62()}".lower()
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_URL", "http://localhost:9999")
    monkeypatch.setenv("TASKQ_QUEUES", "examples")

    asyncio.run(_migrate(pg_dsn, schema))

    trigger_app = _fresh_trigger_app()
    app = trigger_app.app

    # The drift pin: the app's import-time settings resolved this test's
    # DSN - the container's mapped port - never the hardcoded
    # ``localhost:5432`` field default (see ``_fresh_trigger_app`` for the
    # incident). Both sides derive from the same fixture value, so exact
    # equality is the invariant; a future regression that lets a stale
    # module (default DSN) reach the lifespan fails here, naming the
    # resolved DSN, instead of as a connection refused on 5432.
    assert str(trigger_app.settings.pg_dsn) == pg_dsn, (
        f"examples.app resolved settings for {trigger_app.settings.pg_dsn}, "
        f"not this test's DSN {pg_dsn} - the import-time settings freeze "
        "regressed (see _fresh_trigger_app)"
    )

    import structlog
    from fastapi.testclient import TestClient

    with (
        structlog.testing.capture_logs() as startup_logs,
        TestClient(app, follow_redirects=False) as client,
    ):
        response = client.get("/")  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.get return type is Any; pyright reports unknown.
        assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType] # Why: response.status_code type is unknown due to upstream Any.

        actor_names = [
            "counter",
            "flaky",
            "snoozer",
            "deferred",
            "window_rate_limited",
            "token_rate_limited",
            "inmemory_rate_limited",
            "reserved",
        ]
        for name in actor_names:
            assert name in response.text, f"actor {name!r} not in GET / response"

        response = client.post(  # pyright: ignore[reportUnknownVariableType] # Why: TestClient.post return type is Any.
            "/enqueue/counter",
            data={"n": "1"},
        )
        # The one success envelope: a plain enqueue answers 201 {"job_id","url"}.
        assert response.status_code == 201  # pyright: ignore[reportUnknownVariableType] # Why: response.status_code type is unknown due to upstream Any.
        body = response.json()  # pyright: ignore[reportUnknownMemberType] # Why: response.json() return is Any.
        url = body.get("url", "")
        assert re.match(
            r"(/taskq/jobs/[0-9a-f-]{36}|http://localhost:\d+/admin/jobs/[0-9a-f-]{36})",
            url,
        ), f"url {url!r} does not match expected pattern"

        # The live lifespan's own wiring (the production path, no stub):
        # every declared actor's projected fire policy reached the admin
        # router's state -- singleton_job's singleton flag included, the
        # flag a run-now fire stamps when this app's operator uses it.
        from taskq import ActorFirePolicy

        assert app.state.taskq_backend is app.state.tq.backend, (
            "the embedded admin must serve mutations through the client's live Backend"
        )
        policies = app.state.taskq_actor_fire_policies
        assert policies is not None, "the lifespan never populated the fire policies"
        assert set(policies) == set(trigger_app.ACTORS), (
            "the router's policies must cover exactly the app's declared actors"
        )
        singleton_policy = policies["singleton_job"]
        assert isinstance(singleton_policy, ActorFirePolicy)
        assert singleton_policy.singleton is True

    # The router is backend-enabled, so the projection wiring above is what
    # keeps the registry-less startup disclosure silent.
    assert not [e for e in startup_logs if e.get("event") == "admin-ui-no-actor-fire-policies"], (
        "the trigger app passes a Backend; a registry-less router warning means "
        "the projection wiring broke"
    )
