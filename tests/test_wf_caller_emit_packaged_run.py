"""Pin: the packaged one-call door (``run``) is not a caller-owned-emit host.

The ``conn=`` emit re-stamps the source row's claim lease inside the caller's
own commit, so it needs the lease the runner claimed the row with. Only the
worker-hosted construction supplies one: ``run()`` — the one-call dev driver
whose ``execute=True`` default runs the bodies in the calling process — builds
a bare ``FlowRunner``. The caller-owned emit is therefore a FLEET-ONLY surface,
and this module pins the boundary the refusal names: the refusal is
deterministic, it names both remedies (a fleet worker, or an explicit
``FlowRunner(..., lock_lease=...)``), and the importer's own application write
rolls back with the refused page.
"""

# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.

from __future__ import annotations

import enum

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.workflows import (
    DONE,
    Chain,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    WorkflowRunError,
    build,
    chain_source,
    chain_start,
    run,
)

pytestmark = pytest.mark.integration


class _Stage(enum.Enum):
    OK = "ok"


class _Importer:
    pool: asyncpg.Pool | None = None
    schema: str = ""


_IMPORTER = _Importer()


async def _normalize(ctx: StepContext, item: object) -> _Stage:
    return _Stage.OK


def _chain() -> Chain:
    return Chain(
        name="packaged-run-importer-chain",
        start="normalize",
        steps={"normalize": Step(body=_normalize, outcomes=_Stage, route=Route({_Stage.OK: DONE}))},
    )


async def _caller_tx_body(ctx: StepContext) -> None:
    """The importer body exactly as the guide teaches it: one caller-owned
    transaction per page, the application write and the emit in one commit."""
    assert _IMPORTER.pool is not None
    async with _IMPORTER.pool.acquire() as conn:
        for page in range(2):
            async with conn.transaction():
                await conn.execute(
                    f'INSERT INTO "{_IMPORTER.schema}".probe_staged (page) VALUES ($1)',  # Why: the schema is the fixture's own identifier; the value is $-bound.
                    page,
                )
                await ctx.emit_batch(
                    [
                        chain_start(
                            _chain(),
                            {"page": page},
                            map_index=page,
                            trace_id=f"probe-record-{page}",
                        )
                    ],
                    cursor={"page": page},
                    conn=conn,
                )


def _app(suffix: str) -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(f"packaged_run_caller_tx_{suffix}")
    def flow() -> Promise[None]:
        return build(chain_source(_chain(), _caller_tx_body, key="src"))

    return app


async def test_the_packaged_run_door_cannot_carry_a_caller_owned_emit(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """``run()`` supplies no claim lease, so the caller-owned emit refuses
    deterministically on the source's first attempt and the importer's own
    transaction rolls back with it."""
    await wf_conn.execute(f'CREATE TABLE IF NOT EXISTS "{wf_schema}".probe_staged (page bigint)')
    await wf_conn.execute(f'TRUNCATE "{wf_schema}".probe_staged')
    _IMPORTER.pool = wf_pool
    _IMPORTER.schema = wf_schema
    suffix = new_uuid().hex[:10]
    app = _app(suffix)
    try:
        with pytest.raises(WorkflowRunError):
            await run(app.get(f"packaged_run_caller_tx_{suffix}"), wf_pool, wf_schema)
    finally:
        _IMPORTER.pool = None
        _IMPORTER.schema = ""

    node = await wf_conn.fetchrow(
        f"SELECT status::text AS status, attempt, error_class, error_message, "
        f"(metadata->>'flow_id') AS flow_id FROM \"{wf_schema}\".jobs "
        f"WHERE step_key = 'src' ORDER BY id DESC LIMIT 1"
    )
    assert node is not None, "the packaged run created no source row"
    assert (node["status"], node["attempt"], node["error_class"]) == (
        "failed",
        1,
        "EmitTransactionError",
    ), dict(node)
    message = node["error_message"] or ""
    assert "fleet worker" in message and "lock_lease" in message, dict(node)

    staged = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".probe_staged WHERE page = 0'  # Why: see above.
    )
    assert int(staged) == 0, "the refused page's application write committed anyway"


async def test_the_packaged_run_door_allows_a_caller_owned_cursor_read(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """Cursor reads need no claim lease because they write no checkpoint.

    The fleet-only boundary belongs to ``emit_batch(conn=...)``, not to the
    read-only resume probe beside it.
    """
    observed: list[dict[str, object]] = []

    async def cursor_only_body(ctx: StepContext) -> None:
        assert _IMPORTER.pool is not None
        async with _IMPORTER.pool.acquire() as conn, conn.transaction():
            observed.append(await ctx.cursor(conn=conn))

    app = WorkflowApp()
    suffix = new_uuid().hex[:10]
    name = f"packaged_run_caller_cursor_{suffix}"

    @app.workflow(name)
    def flow() -> Promise[None]:
        return build(chain_source(_chain(), cursor_only_body, key="src"))

    _IMPORTER.pool = wf_pool
    try:
        completed = await run(app.get(name), wf_pool, wf_schema)
    finally:
        _IMPORTER.pool = None

    assert completed.outcome == "terminal"
    assert observed == [{}]
