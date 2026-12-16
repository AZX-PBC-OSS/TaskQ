"""The progress emitter's one-close invariant on the attempt's exit tail.

``ProgressEmitter.aclose``'s docstring states the contract the ``_closed`` flag
rests on: *"ONE close per emitter: every production emitter is closed exactly
once, by the attempt that owns it."* The runner now owns that close
structurally: one ``finally`` around its ordinary body-execution boundary, so
every ordinary exit drains the buffer before any disposition write. The loop
driver's close and the pre-context-build cancellation close are the only other
sites.

These tests drive the shipped ``FlowRunner`` and read the node row immediately
after the close completes, so the invariant is measured as a property of the
runner: on every ordinary exit the attempt's emitter is closed exactly once,
before its disposition lands on the row, and no cadence flush task outlives the
attempt. Further pins cover the close's own failure modes: an ordinary flush failure
is counted and swallowed (the chosen disposition stands), and a caller's
cancellation arriving during the close propagates untouched (the disposition it
interrupted never lands). The last test pins the other half of the exit tail: an
unencodable ``Exit`` payload is an authoring failure the body ladder names, never
a machinery escape that leaves the node stranded ``running``.
"""

# ruff: noqa: S608  # Why: the schema identifier is the fixture-validated schema name; every caller value is $-bound.

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Callable
from datetime import datetime, timedelta
from typing import Any, NamedTuple

import asyncpg
import pytest
from pydantic import BaseModel

from taskq.backend._protocol import JobId
from taskq.exceptions import RetryAfter, Snooze
from taskq.workflows import (
    Exit,
    FlowRunner,
    GateDecl,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)
from taskq.workflows._progress import ProgressEmitter

pytestmark = pytest.mark.integration


class Approval(BaseModel):
    verdict: str


class _CloseObservation(NamedTuple):
    """One completed ``aclose`` call and the node row visible immediately after it."""

    emitter: ProgressEmitter
    status: str | None
    error_class: str | None


def _record_closes(
    monkeypatch: pytest.MonkeyPatch, pool: asyncpg.Pool, schema: str
) -> list[_CloseObservation]:
    """Record each completed close and the row visible before the runner continues.

    Reading after the real close distinguishes completed teardown from merely
    entering ``aclose`` before the disposition write.
    """
    observed: list[_CloseObservation] = []
    original = ProgressEmitter.aclose

    async def _spy(self: ProgressEmitter) -> None:
        await original(self)
        row = await pool.fetchrow(
            f'SELECT status::text AS status, error_class FROM "{schema}".jobs WHERE id = $1',
            # Why: the emitter's own node identity; the spy wraps the shipped
            # instance and the close contract is keyed by that row.
            self._node_id,
        )
        observed.append(
            _CloseObservation(
                emitter=self,
                status=None if row is None else str(row["status"]),
                error_class=None if row is None else row["error_class"],
            )
        )

    monkeypatch.setattr(ProgressEmitter, "aclose", _spy)
    return observed


def _pending_cadence_tasks() -> list[asyncio.Task[None]]:
    return [
        task
        for task in asyncio.all_tasks()
        if not task.done() and "_flush_at_cadence" in repr(task.get_coro())
    ]


@contextlib.asynccontextmanager
async def _watched_cadence_tasks() -> AsyncGenerator[Callable[[], list[asyncio.Task[None]]]]:
    """Yield a reader for the cadence tasks this test armed, then reap them.

    The reaping runs whatever the assertions did, so a red run cannot leak a
    flush task into the next test's event loop.
    """

    def armed_since_start() -> list[asyncio.Task[None]]:
        return [task for task in _pending_cadence_tasks() if task not in inherited]

    inherited = set(asyncio.all_tasks())
    try:
        yield armed_since_start
    finally:
        for task in _pending_cadence_tasks():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def _create_run(
    pool: asyncpg.Pool,
    schema: str,
    name: str,
    body: Any,
    *,
    gates: tuple[GateDecl, ...] = (),
    max_attempts: int | None = None,
) -> tuple[JobId, FlowRunner]:
    """Register a one-step workflow and create its run, unclaimed."""
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[object]:
        return build(step(body, key="solo", gates=gates, max_attempts=max_attempts))

    runner = FlowRunner(app.get(name), pool, schema)
    created = await runner.create_flow()
    return created.flow_id, runner


async def _db_now(conn: asyncpg.Connection) -> datetime:
    """The database's clock: the runner stamps its dispositions with it."""
    now = await conn.fetchval("SELECT clock_timestamp()")
    assert isinstance(now, datetime)
    return now


async def _node_row(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> asyncpg.Record:
    row = await conn.fetchrow(
        f'SELECT status::text AS status, error_class, scheduled_at FROM "{schema}".jobs '
        "WHERE step_key = 'solo' AND (metadata->>'flow_id')::uuid = $1::uuid",
        flow_id,
    )
    assert row is not None
    return row


class _UnavailableProgressPool:
    """An emitter-only database boundary that refuses every checkout."""

    def acquire(self) -> Any:
        raise ConnectionError("the pool is unavailable at teardown")


def _fail_progress_flushes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give only the emitter an unavailable pool, leaving the runner on real PostgreSQL."""

    def _emitter_with_unavailable_pool(
        pool: asyncpg.Pool, wsql: Any, **kwargs: Any
    ) -> ProgressEmitter:
        return ProgressEmitter(
            _UnavailableProgressPool(),  # pyright: ignore[reportArgumentType]  # Why: this test double owns only the emitter's external database boundary.
            wsql,
            **kwargs,
        )

    monkeypatch.setattr(
        "taskq.workflows.api._runner.ProgressEmitter", _emitter_with_unavailable_pool
    )


async def test_a_plain_return_closes_the_attempts_emitter(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The control: the ordinary body path closes once, before the finalize."""
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(40, "half", None)
        return {"ok": True}

    flow_id, runner = await _create_run(wf_pool, wf_schema, "plain_return_close", body)
    assert await runner.drive(flow_id) == "terminal"
    assert (await _node_row(wf_conn, wf_schema, flow_id))["status"] == "succeeded"
    assert len(closes) == 1, f"the plain path closed the emitter {len(closes)} times: {closes}"
    assert closes[0].status == "running", (
        "the emitter must drain before the success finalize writes the node's terminal, "
        f"but it saw the row already {closes[0].status!r}"
    )


async def test_an_exit_body_closes_the_attempts_emitter(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typed early exit closes its attempt's emitter exactly like every other
    exit, and leaves no cadence task behind the released claim."""
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(40, "half", None)
        return Exit({"ok": True})

    async with _watched_cadence_tasks() as leaked:
        flow_id, runner = await _create_run(wf_pool, wf_schema, "exit_close", body)
        assert await runner.drive(flow_id) == "terminal"
        assert (await _node_row(wf_conn, wf_schema, flow_id))["status"] == "succeeded"
        assert len(closes) == 1, (
            f"an Exit-returning attempt must close its emitter exactly once, like every "
            f"other exit; it closed it {len(closes)} time(s): {closes}"
        )
        assert closes[0].status == "running", (
            f"the exit finalize ran before the emitter's close: it saw {closes[0].status!r}"
        )
        surviving = leaked()
        assert not surviving, (
            f"the exit attempt left {len(surviving)} progress flush task(s) pending after the "
            "claim was released: the flush is node-keyed and unfenced"
        )


async def test_a_body_failure_closes_before_the_ladder_records_it(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A generic body failure drains the buffer before the ladder's retry write."""
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(10, "started", None)
        raise ValueError("the body broke")

    flow_id, runner = await _create_run(wf_pool, wf_schema, "body_failure_close", body)
    started_at = await _db_now(wf_conn)
    assert await runner.tick(flow_id) is True

    assert len(closes) == 1, f"the failure path closed the emitter {len(closes)} times: {closes}"
    assert (closes[0].status, closes[0].error_class) == ("running", None), (
        "the ladder's retry write landed before the emitter's close: the close saw "
        f"{(closes[0].status, closes[0].error_class)!r}"
    )
    row = await _node_row(wf_conn, wf_schema, flow_id)
    assert row["status"] == "scheduled", dict(row)
    assert row["scheduled_at"] > started_at, dict(row)


@pytest.mark.parametrize(
    "deferral",
    [Snooze(timedelta(hours=1)), RetryAfter(timedelta(hours=1))],
    ids=["snooze", "retry_after"],
)
async def test_a_deferral_closes_before_the_node_is_rescheduled(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
    deferral: Snooze | RetryAfter,
) -> None:
    """Both timed control-flow signals defer only after the buffer drains."""
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(50, "waiting", None)
        raise deferral

    flow_id, runner = await _create_run(
        wf_pool, wf_schema, f"{type(deferral).__name__.lower()}_close", body
    )
    assert await runner.tick(flow_id) is True

    assert len(closes) == 1, f"the deferral closed the emitter {len(closes)} times: {closes}"
    assert (closes[0].status, closes[0].error_class) == ("running", None), (
        f"the deferral write landed before the emitter's close: it saw {closes[0].status!r}"
    )
    row = await _node_row(wf_conn, wf_schema, flow_id)
    assert row["status"] == "scheduled", dict(row)
    assert row["scheduled_at"] > await _db_now(wf_conn), dict(row)


async def test_a_hold_closes_after_the_park_and_leaves_no_cadence_task(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A held node closes exactly once and keeps nothing armed.

    The hold's park is written by ``ctx.wait_signal`` BEFORE it raises, so the
    row the close sees is already ``pending``: the close is the last thing the
    attempt does, and it must not leave a cadence task writing onto a row a
    resumed claim will own.
    """
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)
    gates = (GateDecl(name="Approval", payload_models=(Approval,), timeout_s=120.0),)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(30, "waiting for review", None)
        await ctx.wait_signal(Approval, timeout_s=120.0)
        return {"approved": True}

    async with _watched_cadence_tasks() as leaked:
        flow_id, runner = await _create_run(wf_pool, wf_schema, "hold_close", body, gates=gates)
        assert await runner.drive(flow_id, until="held") == "held"
        assert len(closes) == 1, f"the hold path closed the emitter {len(closes)} times: {closes}"
        assert (await _node_row(wf_conn, wf_schema, flow_id))["status"] == "pending"
        surviving = leaked()
        assert not surviving, (
            f"the held attempt left {len(surviving)} progress flush task(s) pending"
        )


async def test_a_deterministic_refusal_closes_before_the_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An authoring refusal terminal-fails only after the buffer has drained."""
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(20, "started", None)
        # Why: an out-of-range pct is the typed refusal (a deterministic
        # authoring failure the runner routes without burning the ladder).
        await ctx.progress(999, "impossible", None)
        return {"ok": True}

    flow_id, runner = await _create_run(wf_pool, wf_schema, "refusal_close", body)
    assert await runner.tick(flow_id) is True

    assert len(closes) == 1, f"the refusal closed the emitter {len(closes)} times: {closes}"
    assert (closes[0].status, closes[0].error_class) == ("running", None), (
        f"the refusal's terminal landed before the emitter's close: it saw {closes[0].status!r}"
    )
    row = await _node_row(wf_conn, wf_schema, flow_id)
    assert row["status"] == "failed", dict(row)
    assert row["error_class"] == "ProgressRefusedError", dict(row)


async def test_a_cancelled_attempt_closes_before_the_claim_is_released(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation mid-body drains the buffer and leaves no flush task behind.

    The flush is node-keyed and unfenced, so a survivor could write this
    attempt's progress onto a row a peer now owns.
    """
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)
    entered = asyncio.Event()

    async def body(ctx: StepContext) -> object:
        await ctx.progress(70, "running", None)
        entered.set()
        await asyncio.Event().wait()  # the cancellation lands here
        return {"ok": True}

    async with _watched_cadence_tasks() as leaked:
        flow_id, runner = await _create_run(wf_pool, wf_schema, "cancel_close", body)
        attempt = asyncio.create_task(runner.tick(flow_id))
        await asyncio.wait_for(entered.wait(), timeout=30.0)
        attempt.cancel()
        with pytest.raises(asyncio.CancelledError):
            await attempt

        assert len(closes) == 1, f"the cancelled attempt closed {len(closes)} time(s): {closes}"
        assert closes[0].status == "running", (
            f"the row changed under the cancelled attempt's close: it saw {closes[0].status!r}"
        )
        assert (await _node_row(wf_conn, wf_schema, flow_id))["status"] == "running"
        surviving = leaked()
        assert not surviving, (
            f"the cancelled attempt left {len(surviving)} progress flush task(s) pending"
        )


async def test_a_flush_failure_during_close_keeps_the_chosen_disposition(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A progress write that fails at teardown is counted, never raised.

    The asymmetry's law: observability degrades first. The body succeeds, the
    buffer's final drain fails against an unavailable database, and the node
    still finalizes succeeded with the loss on the emitter's record.
    """
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)
    _fail_progress_flushes(monkeypatch)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(60, "nearly done", None)
        return {"ok": True}

    flow_id, runner = await _create_run(wf_pool, wf_schema, "flush_failure_on_success", body)
    assert await runner.drive(flow_id) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id)
    assert row["status"] == "succeeded", dict(row)
    assert len(closes) == 1
    assert closes[0].emitter.write_errors >= 1, (
        "the close swallowed the flush failure without counting it: a systematically "
        "failing flush would look healthy on the record"
    )


async def test_a_flush_failure_during_close_preserves_the_body_failure(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed final flush cannot replace the body's terminal error."""
    closes = _record_closes(monkeypatch, wf_pool, wf_schema)
    _fail_progress_flushes(monkeypatch)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(60, "nearly done", None)
        raise ValueError("the body chose this failure")

    flow_id, runner = await _create_run(
        wf_pool, wf_schema, "flush_failure_on_body_error", body, max_attempts=1
    )
    assert await runner.drive(flow_id) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id)
    assert (row["status"], row["error_class"]) == ("failed", "ValueError"), dict(row)
    assert len(closes) == 1
    assert (closes[0].status, closes[0].error_class) == ("running", None)
    assert closes[0].emitter.write_errors >= 1


async def test_a_cancellation_during_close_wins_over_the_chosen_disposition(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling the running attempt during close outranks its deferral.

    The close pauses at a deterministic barrier and receives a real task
    cancellation. Its cleanup still drains the emitter, then the original
    cancellation propagates and the deferral write never runs.
    """
    closed: list[str] = []
    close_started = asyncio.Event()
    original = ProgressEmitter.aclose

    async def _pausing_close(self: ProgressEmitter) -> None:
        closed.append(str(self._node_id))
        close_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await original(self)

    monkeypatch.setattr(ProgressEmitter, "aclose", _pausing_close)

    async def body(ctx: StepContext) -> object:
        await ctx.progress(50, "waiting", None)
        raise Snooze(timedelta(hours=1))

    async with _watched_cadence_tasks() as leaked:
        flow_id, runner = await _create_run(wf_pool, wf_schema, "cancel_in_close", body)
        attempt = asyncio.create_task(runner.tick(flow_id))
        await asyncio.wait_for(close_started.wait(), timeout=30.0)
        attempt.cancel("cancelled during emitter close")
        with pytest.raises(asyncio.CancelledError, match="cancelled during emitter close"):
            await attempt

        assert len(closed) == 1, f"the close ran {len(closed)} time(s): {closed}"
        row = await _node_row(wf_conn, wf_schema, flow_id)
        assert row["status"] == "running", (
            "the deferral landed despite the cancellation during the close: the close's caller "
            f"cancellation must outrank the body's chosen disposition ({dict(row)})"
        )
        assert row["error_class"] is None, dict(row)
        assert not leaked(), "the cancelled close left a cadence flush task pending"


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

    flow_id, runner = await _create_run(wf_pool, wf_schema, "exit_unencodable", body)
    await runner.drive(flow_id)

    row = await _node_row(wf_conn, wf_schema, flow_id)
    assert row["status"] != "running", (
        "an unencodable Exit payload left the node running: the finalize escaped the "
        f"machinery boundary instead of the body ladder naming it (error_class={row['error_class']!r})"
    )
    assert row["error_class"] == "UnencodableValue", dict(row)
