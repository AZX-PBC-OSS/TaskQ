"""Tests for the ``memory_jobs`` fixture and taskq.testing public surface.

``taskq.backend`` must not expose FakeClock, InMemoryBackend,
run_until_drained, or tick_cancel_polling. ``taskq.testing`` must
expose these names.

``taskq.testing`` and the ``taskq.testing.logging`` sandbox must not
transitively import pytest, asyncpg, redis, testcontainers, or the OTel SDK,
and ``taskq.testing.template`` must import without the driver or the test-only
stack until a database is touched. Verified via subprocess to avoid polluting
the running test process's ``sys.modules``.

Sanity: ``memory_jobs`` yields an InMemoryBackend whose clock starts at
``datetime(2025, 1, 1, tzinfo=UTC)``.
"""

import subprocess
import sys
from unittest.mock import Mock

import pytest

from taskq.testing import InMemoryBackend
from taskq.testing.clock import FakeClock as _FakeClock
from taskq.testing.fixtures import backend_pair
from taskq.testing.in_memory import InMemoryBackend as _InMemoryBackend
from taskq.testing.job_context import JobContext as _JobContext

# ── Sanity: memory_jobs yields InMemoryBackend with correct clock ──────


@pytest.mark.asyncio
async def test_memory_jobs_yields_in_memory_backend(memory_jobs: InMemoryBackend) -> None:
    """sanity: memory_jobs yields an InMemoryBackend."""
    assert isinstance(memory_jobs, InMemoryBackend)


@pytest.mark.asyncio
async def test_memory_jobs_clock_starts_at_epoch(memory_jobs: InMemoryBackend) -> None:
    """sanity: clock.now() == datetime(2025, 1, 1, tzinfo=UTC)."""
    from datetime import UTC, datetime

    assert memory_jobs._clock.now() == datetime(2025, 1, 1, tzinfo=UTC)  # type: ignore[reportPrivateUsage]


# ── taskq.backend must not expose test-only names ─────────────


def test_backend_does_not_expose_fake_clock() -> None:
    """FakeClock is not accessible from taskq.backend."""
    import taskq.backend

    assert not hasattr(taskq.backend, "FakeClock")


def test_backend_does_not_expose_in_memory_backend() -> None:
    """InMemoryBackend is not accessible from taskq.backend."""
    import taskq.backend

    assert not hasattr(taskq.backend, "InMemoryBackend")


def test_backend_does_not_expose_run_until_drained() -> None:
    """run_until_drained is not accessible from taskq.backend."""
    import taskq.backend

    assert not hasattr(taskq.backend, "run_until_drained")


def test_backend_does_not_expose_tick_cancel_polling() -> None:
    """tick_cancel_polling is not accessible from taskq.backend."""
    import taskq.backend

    assert not hasattr(taskq.backend, "tick_cancel_polling")


def test_testing_exposes_fake_clock() -> None:
    """FakeClock IS accessible from taskq.testing."""
    import taskq.testing

    assert hasattr(taskq.testing, "FakeClock")
    assert taskq.testing.FakeClock is _FakeClock


def test_testing_exposes_in_memory_backend() -> None:
    """InMemoryBackend IS accessible from taskq.testing."""
    import taskq.testing

    assert hasattr(taskq.testing, "InMemoryBackend")
    assert taskq.testing.InMemoryBackend is _InMemoryBackend


def test_testing_exposes_job_context() -> None:
    """JobContext IS accessible from taskq.testing."""
    import taskq.testing

    assert hasattr(taskq.testing, "JobContext")
    assert taskq.testing.JobContext is _JobContext


# ── taskq.testing must not transitively import heavy deps ────
#
# Verified in a subprocess so the running test process's ``sys.modules`` is
# not polluted by the import under test.

_HEAVY_DEPENDENCIES = ("pytest", "asyncpg", "redis", "testcontainers", "opentelemetry.sdk")


@pytest.mark.parametrize("module", ["taskq.testing", "taskq.testing.pg", "taskq.testing.logging"])
def test_testing_surface_imports_without_heavy_dependencies(module: str) -> None:
    """The test-support namespace, its PG helpers, and its logging sandbox
    import no heavy dependency."""
    script = (
        "import sys\n"
        f"import {module}\n"
        "leaked = [name for name in "
        f"{_HEAVY_DEPENDENCIES!r} "
        "if name in sys.modules]\n"
        "assert not leaked, leaked\n"
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


def test_public_retention_floor_imports_without_heavy_deps() -> None:
    """Importing promoted backend helpers from taskq/taskq.backend does not pull heavy deps."""
    script = (
        "import sys\n"
        "from taskq import JobRow, retention_policy_floor\n"
        "from taskq.backend import clear_timescaledb_availability_cache\n"
        "import taskq.testing\n"
        "assert JobRow is not None and callable(retention_policy_floor)\n"
        "assert callable(clear_timescaledb_availability_cache)\n"
        "for mod in ('asyncpg', 'redis', 'testcontainers'):\n"
        "    assert mod not in sys.modules, f'{mod} leaked into sys.modules'\n"
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed literal test script run under current interpreter, never user input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_retention_policy_floor_get_type_hints_resolves_without_asyncpg() -> None:
    """``typing.get_type_hints(retention_policy_floor)`` resolves cleanly without asyncpg."""
    script = (
        "import sys\n"
        "import typing\n"
        "from taskq.backend import retention_policy_floor\n"
        "hints = typing.get_type_hints(retention_policy_floor)\n"
        "assert {'conn', 'schema', 'table', 'partition_col', 'now', 'return'} <= set(hints)\n"
        "assert 'asyncpg' not in sys.modules, 'asyncpg leaked during get_type_hints'\n"
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed literal test script run under current interpreter, never user input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_prune_terminal_jobs_get_type_hints_resolves_without_asyncpg() -> None:
    """``typing.get_type_hints(taskq.testing.pg.prune_terminal_jobs)`` resolves
    without the driver: the helper annotates ``ConnLike`` and ``PruneResult``
    from driver-free modules, so an integration test can import and introspect
    it in a process that never loads asyncpg."""
    script = (
        "import sys\n"
        "import typing\n"
        "from taskq.testing.pg import prune_terminal_jobs\n"
        "hints = typing.get_type_hints(prune_terminal_jobs)\n"
        "assert {'conn', 'schema', 'retention', 'retention_per_status', "
        "'archive_retention', 'actor_overrides', 'batch_size', "
        "'statement_timeout_ms', 'workflows_enabled', 'return'} <= set(hints)\n"
        "assert 'asyncpg' not in sys.modules, 'asyncpg leaked during get_type_hints'\n"
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_make_job_context_get_type_hints_resolves_without_heavy_dependencies() -> None:
    """``typing.get_type_hints(taskq.testing.make_job_context)`` resolves in a
    process that never loads the driver or the test stack: the factory's
    annotations name only driver-free modules, so a consumer can introspect the
    public signature without the optional extras."""
    script = (
        "import sys\n"
        "import typing\n"
        "from taskq.testing import make_job_context\n"
        "hints = typing.get_type_hints(make_job_context)\n"
        "expected = {'payload', 'backend', 'job_id', 'actor', 'queue', 'attempt', "
        "'claim_epoch', 'snooze_count', 'cancel_event', 'cancel_origin', "
        "'abort_requested', 'span', 'worker_id', 'jobs', 'log', 'deps', "
        "'parent_id', 'root_job_id', 'return'}\n"
        "missing = expected - set(hints)\n"
        "assert not missing, sorted(missing)\n"
        "leaked = [name for name in "
        f"{_HEAVY_DEPENDENCIES!r} "
        "if name in sys.modules]\n"
        "assert not leaked, leaked\n"
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_template_module_imports_without_the_driver_or_test_stack() -> None:
    """importing taskq.testing.template is lightweight.

    The module defers the asyncpg driver, the migration runner, the text
    toolkit, and every test-only dependency, so a consumer can import the
    helper without loading them. Fingerprinting loads the migration runner
    that carries ``Phase``; database operations load the driver.
    """
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import taskq.testing.template; import sys; "
            "leaked = [name for name in "
            "('asyncpg', 'taskq.migrate', 'taskq._text', 'redis', 'testcontainers', 'pytest', 'filelock') "
            "if name in sys.modules]; "
            "assert not leaked, leaked",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0


# ── Regression: backend_pair memory param needs no containers in the unit tier ──


@pytest.mark.parametrize("backend_pair", ["memory"], indirect=True)
@pytest.mark.asyncio
async def test_backend_pair_memory_without_integration_marker(
    backend_pair: object,
) -> None:
    """Regression: backend_pair's memory param works without
    ``@pytest.mark.integration``, so the unit tier stays container-free.

    The fixture's ``pg`` param is narrowed out here on purpose: it skips
    itself without the integration marker (the guard lives in
    ``taskq.testing.fixtures.backend_pair``), and a deliberately skipped
    variant is still a skip report — which ``--fail-on-skip`` evidence lanes
    refuse. The pg branch is exercised by every integration-marked consumer.
    """
    from taskq.testing.in_memory import InMemoryBackend

    assert isinstance(backend_pair, InMemoryBackend)


@pytest.mark.asyncio
async def test_backend_pair_pg_without_integration_marker_skips_before_resolving_pg() -> None:
    """The unit-tier guard runs before the container-providing fixture chain."""
    request = Mock(spec=pytest.FixtureRequest)
    request.param = "pg"
    request.node.get_closest_marker.return_value = None
    request.getfixturevalue.side_effect = AssertionError("pg_dsn must not be resolved")
    fixture = backend_pair.__wrapped__(request)  # type: ignore[reportFunctionMemberAccess]  # Why: pytest's runtime fixture wrapper preserves __wrapped__, but its stub exposes only FunctionType.

    with pytest.raises(pytest.skip.Exception, match=r"requires @pytest\.mark\.integration"):
        await anext(fixture)

    request.getfixturevalue.assert_not_called()
