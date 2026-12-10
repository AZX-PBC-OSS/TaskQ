"""The standalone progress router must fail closed when served without auth.

``taskq.web.admin.create_router`` raises ``RuntimeError`` when
``auth_dependency`` is ``None`` outside a dev environment (unless the
operator explicitly suppresses the check). ``taskq.web.progress.create_router``
exposes the same shape of surface - per-job status and progress state, plus
an SSE endpoint that holds a Redis subscription per anonymous connection -
and is documented for standalone mounting, so it must apply the same
fail-closed gate: no auth dependency outside a dev environment is a startup
error, never a silently open router.
"""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

from taskq.settings import TaskQSettings
from taskq.web.progress import create_router

pytestmark = [pytest.mark.fastapi]


class _StubPool:
    """Duck-typed stand-in for asyncpg.Pool - the factory only stores it."""


def test_create_router_raises_without_auth_outside_dev(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """auth_dependency=None in a non-dev environment must raise, as the
    admin router factory already does under identical inputs."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")

    with pytest.raises(RuntimeError, match="auth_dependency"):
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
            None,
            auth_dependency=None,
        )


def test_create_router_allows_no_auth_in_dev(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gate is environment-scoped: a dev-labeled process may serve the
    router without auth (matching the admin factory's dev carve-out)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    router = create_router(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
        None,
        auth_dependency=None,
    )
    assert router is not None


def test_create_router_warns_when_serving_without_auth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unauthenticated serving always logs a warning naming what
    suppressed the fail-closed check - the documented shipped behavior
    (progress.md), and the operator's signal that an unauthenticated
    SSE/state surface is live."""
    import structlog

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    with structlog.testing.capture_logs() as logs:
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
            None,
            auth_dependency=None,
        )

    entries = [log for log in logs if log.get("event") == "progress-router-no-auth"]
    assert len(entries) == 1
    # The suppression reason names the dev carve-out - the same
    # detail-embedded shape the admin factory's warning uses.
    assert "dev environment" in entries[0]["detail"]


def test_create_router_warns_when_check_explicitly_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The opt-out is explicit and loud: TASKQ_PROGRESS_REQUIRE_AUTH=false
    in a non-dev environment serves the router without auth, but the
    warning names the flag that suppressed the fail-closed check - an
    ingress-authenticated deployment stays distinguishable in the logs
    from a misconfigured one."""
    import structlog

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_PROGRESS_REQUIRE_AUTH", "false")

    with structlog.testing.capture_logs() as logs:
        router = create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
            None,
            auth_dependency=None,
        )

    assert router is not None
    entries = [log for log in logs if log.get("event") == "progress-router-no-auth"]
    assert len(entries) == 1
    assert "TASKQ_PROGRESS_REQUIRE_AUTH" in entries[0]["detail"]


def test_create_router_with_auth_dependency_succeeds_outside_dev(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Supplying an auth dependency satisfies the gate in any environment."""

    async def _auth() -> None: ...

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")

    router = create_router(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
        None,
        auth_dependency=_auth,
    )
    assert router is not None


# ── Injected settings own the gate ───────────────────────────────────────
#
# An embedded host that passes ``settings=`` has already decided what its
# routers enforce. A conflicting process environment - a dev-labelled shell
# running a production-bound app, or the reverse - must not move the gate.


def test_injected_non_dev_settings_fail_closed_under_an_ambient_dev_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The injected instance is production-labeled even though the process
    says ``dev``: the router must refuse to start without auth."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    settings = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "production"})

    with pytest.raises(RuntimeError, match="auth_dependency"):
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
            None,
            settings=settings,
        )


def test_injected_dev_settings_serve_without_auth_under_an_ambient_production_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The inverse conflict, and the proof that no ambient load happens: the
    malformed ambient setting below would fail ``TaskQSettings.load()``."""
    import structlog

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_PROGRESS_MAX_SSE_CONNECTIONS", "not-a-number")
    settings = TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "dev"})

    with structlog.testing.capture_logs() as logs:
        router = create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
            None,
            settings=settings,
        )

    assert router is not None
    entries = [log for log in logs if log.get("event") == "progress-router-no-auth"]
    assert len(entries) == 1
    assert entries[0]["environment"] == "dev"
    assert "dev environment" in entries[0]["detail"]


@pytest.mark.parametrize(
    ("injected_require_auth", "ambient_require_auth", "expected_error"),
    [
        pytest.param("false", "true", False, id="injected_suppression_wins"),
        pytest.param("true", "false", True, id="injected_requirement_wins"),
    ],
)
def test_injected_auth_requirement_ignores_the_ambient_requirement(
    monkeypatch: pytest.MonkeyPatch,
    injected_require_auth: str,
    ambient_require_auth: str,
    expected_error: bool,
) -> None:
    """The loaded instance's auth requirement wins in both directions; the
    process value cannot silently open or close an embedded router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_PROGRESS_REQUIRE_AUTH", ambient_require_auth)
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "production",
            "TASKQ_PROGRESS_REQUIRE_AUTH": injected_require_auth,
        }
    )

    if expected_error:
        with pytest.raises(RuntimeError, match="auth_dependency"):
            create_router(
                _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
                None,
                settings=settings,
            )
        return

    router = create_router(
        _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
        None,
        settings=settings,
    )
    assert router is not None


def test_a_mapping_settings_form_drives_the_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """The mapping form reaches the same gate: its override of the ambient
    dev label is what decides."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    with pytest.raises(RuntimeError, match="auth_dependency"):
        create_router(
            _StubPool(),  # pyright: ignore[reportArgumentType]  # Why: test duck-type.
            None,
            settings={"environment": "production"},
        )
