"""The progress emitter's one-close invariant, including the typed early exit.

``ProgressEmitter.aclose``'s docstring states the contract the ``_closed`` flag
rests on: *"ONE close per emitter: every production emitter is closed exactly
once, by the attempt that owns it."* Every exit path must honour it — the
ordinary return, the body's failures, a held node, a deferral, a cancellation,
and a body returning the typed ``Exit(payload)`` sentinel.

These tests drive the shipped ``FlowRunner`` and record whether the attempt's
emitter was closed, so the invariant is measured as a property of the runner
rather than read off one branch. The last test pins the other half of the exit
tail: an unencodable ``Exit`` payload is an authoring failure the body ladder
names, never a machinery escape that leaves the node stranded ``running``.
"""

# ruff: noqa: S608  # Why: the schema identifier is the fixture-validated schema name; every caller value is $-bound.

from __future__ import annotations

import asyncio
import contextlib
from typing import Any

import asyncpg
import pytest

from taskq.workflows import Exit, FlowRunner, Promise, StepContext, WorkflowApp, build, step
from taskq.workflows._progress import ProgressEmitter

pytestmark = pytest.mark.integration


def _recorded_closes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record every ``aclose`` call by its node id, on the SHIPPED class."""
    closed: list[str] = []
    original = ProgressEmitter.aclose

    async def _spy(self: ProgressEmitter) -> None:
        closed.append(str(self._node_id))
        return await original(self)

    monkeypatch.setattr(ProgressEmitter, "aclose", _spy)
    return closed


async def _drive_one(pool: asyncpg.Pool, schema: str, name: str, body: Any) -> tuple[Any, Any]:
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[object]:
        return build(step(body, key="solo"))

    runner = FlowRunner(app.get(name), pool, schema)
    created = await runner.create_flow()
    await runner.drive(created.flow_id)
    return created.flow_id, runner


async def _node_status(conn: asyncpg.Connection, schema: str, flow_id: Any) -> str:
    status = await conn.fetchval(
        f'SELECT status::text FROM "{schema}".jobs '
        "WHERE step_key = 'solo' AND (metadata->>'flow_id')::uuid = $1::uuid",
        flow_id,
    )
    assert status is not None
    return str(status)


async def test_a_plain_return_closes_the_attempts_emitter(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The control: the ordinary body path reaches the machinery boundary."""
    closed = _recorded_closes(monkeypatch)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(40, "half", None)
        return {"ok": True}

    flow_id, _runner = await _drive_one(wf_pool, wf_schema, "probe_plain_close", body)
    assert await _node_status(wf_conn, wf_schema, flow_id) == "succeeded"
    assert len(closed) == 1, f"the plain path closed the emitter {len(closed)} times: {closed}"


def _pending_cadence_tasks() -> list[asyncio.Task[None]]:
    return [
        task
        for task in asyncio.all_tasks()
        if not task.done() and "_flush_at_cadence" in repr(task.get_coro())
    ]


async def test_an_exit_body_closes_the_attempts_emitter(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typed early exit closes its attempt's emitter exactly like every other
    exit, and leaves no cadence task behind the released claim."""
    closed = _recorded_closes(monkeypatch)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(40, "half", None)
        return Exit({"ok": True})

    inherited = set(asyncio.all_tasks())
    try:
        flow_id, _runner = await _drive_one(wf_pool, wf_schema, "probe_exit_close", body)
        assert await _node_status(wf_conn, wf_schema, flow_id) == "succeeded"
        assert len(closed) == 1, (
            f"an Exit-returning attempt must close its emitter exactly once, like every "
            f"other exit; it closed it {len(closed)} time(s): {closed}"
        )
        leaked = [task for task in _pending_cadence_tasks() if task not in inherited]
        assert not leaked, (
            f"the exit attempt left {len(leaked)} progress flush task(s) pending after the "
            "claim was released: the flush is node-keyed and unfenced"
        )
    finally:
        # Drain whatever the shipped path leaves behind so the module event loop
        # is clean for the next test, whether this run was red or green.
        for task in _pending_cadence_tasks():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_an_unencodable_exit_payload_fails_the_body_ladder(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """An ``Exit`` payload the JSON layer refuses is an authoring failure.

    The exit's finalize runs at the machinery boundary (after the emitter's one
    close), so the payload is encoded and validated inside the BODY boundary
    instead: a set-valued payload must terminal-fail the node with
    ``UnencodableValue`` on its record — the retry ladder's named disposition —
    and never strand the row ``running`` until lease expiry.
    """

    async def body(ctx: StepContext) -> object:
        return Exit({1, 2})

    flow_id, _runner = await _drive_one(wf_pool, wf_schema, "probe_exit_unencodable", body)

    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'solo' AND (metadata->>'flow_id')::uuid = $1::uuid",
        flow_id,
    )
    assert row is not None
    assert row["status"] != "running", (
        "an unencodable Exit payload left the node running: the finalize escaped the "
        f"machinery boundary instead of the body ladder naming it (error_class={row['error_class']!r})"
    )
    assert row["error_class"] == "UnencodableValue", dict(row)
