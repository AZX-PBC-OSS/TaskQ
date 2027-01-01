"""Tests for the public TaskQ capability-probe timeout control."""

from __future__ import annotations

from typing import Any

import asyncpg
import pytest

from taskq import TaskQ
from taskq.backend._pg_capabilities import FLOOR_CAPABILITIES, PgCapabilities


class _Pool:
    """Minimal pool for opening a client without a database service."""

    def acquire(self, timeout: float | None = None) -> Any:
        raise AssertionError("the patched capability probe must not acquire the pool")

    async def close(self) -> None:
        pass

    def terminate(self) -> None:
        pass


@pytest.mark.parametrize("pool_source", ["caller", "taskq"])
async def test_open_applies_probe_timeout_to_both_pool_sources(
    monkeypatch: pytest.MonkeyPatch, pool_source: str
) -> None:
    """The explicit bound reaches the probe for caller- and TaskQ-owned pools."""
    observed: list[float] = []

    async def probe(
        _self: TaskQ,
        _pool: asyncpg.Pool,
        *,
        prefer_sql: bool,
        probe_timeout: float,
        operation: str,
    ) -> PgCapabilities:
        assert prefer_sql is False
        assert operation == "open"
        observed.append(probe_timeout)
        return FLOOR_CAPABILITIES

    monkeypatch.setattr(TaskQ, "_probe_pg_floor", probe)
    if pool_source == "caller":
        tq = TaskQ(
            pool=_Pool(),  # type: ignore[arg-type]  # Why: this stub is never checked out by the patched probe.
            schema="probe_timeout_test",
            enable_redis=False,
            capability_probe_timeout=0.125,
        )
    else:
        pool = _Pool()

        async def create_pool(*_args: object, **_kwargs: object) -> _Pool:
            return pool

        monkeypatch.setattr(asyncpg, "create_pool", create_pool)
        tq = TaskQ(
            dsn="postgresql://user:password@localhost/taskq",
            schema="probe_timeout_test",
            enable_redis=False,
            capability_probe_timeout=0.125,
        )

    await tq.open()
    try:
        assert observed == [0.125]
        assert tq._capability_probe_timeout() == 0.125
    finally:
        await tq.close()


@pytest.mark.parametrize("value", [0, -1, True, float("nan"), float("inf"), "0.1"])
def test_invalid_probe_timeout_fails_during_construction(value: object) -> None:
    """Invalid bounds cannot silently disable the startup probe deadline."""
    with pytest.raises(ValueError, match="capability_probe_timeout"):
        TaskQ(
            dsn="postgresql://user:password@localhost/taskq",
            capability_probe_timeout=value,  # type: ignore[arg-type]  # Why: exercise untyped runtime inputs.
        )
