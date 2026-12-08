"""Tests for the ``memory_jobs`` fixture and taskq.testing public surface.

``taskq.backend`` must not expose FakeClock, InMemoryBackend,
run_until_drained, or tick_cancel_polling. ``taskq.testing`` must
expose these names.

``taskq.testing`` must not transitively import asyncpg, redis,
or testcontainers, and ``taskq.testing.template`` must import without the
driver or the test-only stack until a database is touched. Verified via
subprocess to avoid polluting the running test process's ``sys.modules``.

Sanity: ``memory_jobs`` yields an InMemoryBackend whose clock starts at
``datetime(2025, 1, 1, tzinfo=UTC)``.
"""

import subprocess
import sys

import pytest

from taskq.testing import InMemoryBackend
from taskq.testing.clock import FakeClock as _FakeClock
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


def test_testing_no_transitive_asyncpg() -> None:
    """importing taskq.testing does not pull in asyncpg.

    Verified via subprocess so the running test process's sys.modules
    is not polluted (research Approach A).
    """
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import taskq.testing; import sys; "
            "assert 'asyncpg' not in sys.modules, 'asyncpg leaked into sys.modules'",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0


def test_testing_no_transitive_redis() -> None:
    """importing taskq.testing does not pull in redis."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import taskq.testing; import sys; "
            "assert 'redis' not in sys.modules, 'redis leaked into sys.modules'",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0


def test_testing_no_transitive_testcontainers() -> None:
    """importing taskq.testing does not pull in testcontainers."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import taskq.testing; import sys; "
            "assert 'testcontainers' not in sys.modules, 'testcontainers leaked into sys.modules'",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0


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


# ── Regression: backend_pair pg param must not boot containers in unit tier ──


@pytest.mark.asyncio
async def test_backend_pair_memory_without_integration_marker(
    backend_pair: object,
) -> None:
    """Regression: backend_pair's memory param
    works without ``@pytest.mark.integration``. The pg param is
    automatically skipped via ``pytest.skip`` so the unit tier stays
    container-free.

    This test is intentionally not marked ``@pytest.mark.integration``.
    When collected, pytest will produce two variants:
    - ``memory``: passes (runs this body).
    - ``pg``: SKIPPED (the guard in the fixture fires).
    """
    from taskq.testing.in_memory import InMemoryBackend

    assert isinstance(backend_pair, InMemoryBackend)
