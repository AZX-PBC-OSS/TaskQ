"""The standalone runs router must fail closed when served without auth."""

from __future__ import annotations

import pytest
import structlog.testing

pytest.importorskip("fastapi")

from taskq.settings import TaskQSettings
from taskq.web.runs import create_router

pytestmark = [pytest.mark.fastapi]


class _StubPool:
    """Duck-typed stand-in for asyncpg.Pool - the factory only stores it."""


def test_create_router_raises_without_auth_outside_dev(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")

    with pytest.raises(RuntimeError, match="auth_dependency"):
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            auth_dependency=None,
        )


def test_create_router_allows_no_auth_in_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    router = create_router(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        auth_dependency=None,
    )
    assert router is not None


def test_create_router_warns_when_serving_without_auth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    with structlog.testing.capture_logs() as logs:
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            auth_dependency=None,
        )

    entries = [log for log in logs if log.get("event") == "runs-router-no-auth"]
    assert len(entries) == 1
    assert "dev environment" in entries[0]["detail"]


def test_create_router_opt_out_logs_explicit_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_RUNS_REQUIRE_AUTH", "false")

    with structlog.testing.capture_logs() as logs:
        router = create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            auth_dependency=None,
        )

    assert router is not None
    entries = [log for log in logs if log.get("event") == "runs-router-no-auth"]
    assert len(entries) == 1
    assert "TASKQ_RUNS_REQUIRE_AUTH" in entries[0]["detail"]


def test_create_router_with_auth_dependency_succeeds_outside_dev(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _auth() -> None: ...

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")

    router = create_router(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        auth_dependency=_auth,
    )
    assert router is not None


def test_injected_non_dev_settings_fail_closed_under_ambient_dev(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    settings = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "production"})

    with pytest.raises(RuntimeError, match="auth_dependency"):
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            settings=settings,
        )


def test_injected_dev_settings_serve_without_auth_under_ambient_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_RUNS_REQUIRE_AUTH", "not-a-bool")
    settings = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "dev"})

    with structlog.testing.capture_logs() as logs:
        router = create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            settings=settings,
        )

    assert router is not None
    entries = [log for log in logs if log.get("event") == "runs-router-no-auth"]
    assert len(entries) == 1
    assert entries[0]["environment"] == "dev"
    assert "dev environment" in entries[0]["detail"]


def test_mapping_settings_drive_the_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    with pytest.raises(RuntimeError, match="auth_dependency"):
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
            settings={"environment": "production"},
        )
