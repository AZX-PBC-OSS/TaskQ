from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest

from taskq import timescale as timescale_mod


async def _convert_archive_tables(
    monkeypatch: pytest.MonkeyPatch,
    *,
    fail_on_attempts_index: bool = False,
    operations: list[str] | None = None,
) -> list[str]:
    recorded_operations = operations if operations is not None else []

    async def no_foreign_key(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def record_ddl(
        _conn: Any,
        *,
        operation: str,
        **_kwargs: Any,
    ) -> None:
        recorded_operations.append(operation)
        if fail_on_attempts_index and operation == "convert_job_attempts_archive_add_unique":
            raise RuntimeError("simulated unique-index build failure")

    async def no_hypertable(*_args: Any, **_kwargs: Any) -> bool:
        return False

    monkeypatch.setattr(timescale_mod, "_foreign_key_validation", no_foreign_key)
    monkeypatch.setattr(timescale_mod, "_run_ddl_statement_with_deadlock_retry", record_ddl)
    monkeypatch.setattr(timescale_mod, "_to_hypertable", no_hypertable)

    settings = SimpleNamespace(archive_retention_period=timedelta(days=30))
    await timescale_mod._convert_archive_tables(  # pyright: ignore[reportPrivateUsage]
        cast(Any, object()), "test_schema", cast(Any, settings), []
    )
    return recorded_operations


@pytest.mark.asyncio
async def test_attempts_unique_index_is_installed_before_primary_key_is_dropped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    operations = await _convert_archive_tables(monkeypatch)

    assert operations.index("convert_job_attempts_archive_add_unique") < operations.index(
        "convert_job_attempts_archive_drop_primary_key"
    )


@pytest.mark.asyncio
async def test_failed_attempts_index_build_keeps_primary_key_in_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    operations: list[str] = []
    with pytest.raises(RuntimeError, match="simulated unique-index build failure"):
        await _convert_archive_tables(
            monkeypatch,
            fail_on_attempts_index=True,
            operations=operations,
        )

    assert "convert_job_attempts_archive_drop_primary_key" not in operations
