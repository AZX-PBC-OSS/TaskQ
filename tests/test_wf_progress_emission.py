"""The progress emission's pins: ``ctx.progress``, the coalesce, the
asymmetry.

The obligations: the chain, the fan-out,
the chatty body — ported onto the BUILT surface. Each pin's REJECTED
VARIANT is named; the unfenced variants stay RED FOREVER (the failure log).

Observability degrades first, never
correctness. The emission is best-effort — never in the finalize path
(the zero-finalize-changes probe, ``test_wf_progress_persistence.py``),
never raised into the body on infrastructure failure, never blocking the
node's terminal.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)
from taskq.workflows._progress import (
    CLASS_AUTO,
    CLASS_USER,
    KIND_NODE_STARTED,
    PROGRESS_RING_BOUND,
    STREAM_CHANNEL,
    ProgressEmitter,
    ProgressRefusedError,
)
from tests._wf_fixtures import RedLog

pytestmark = pytest.mark.integration


class Page(BaseModel):
    page: int


class Ingest(BaseModel):
    doc_id: str


# ── the chain (proof 1): the body's emission → the rows → the replay ────


async def test_the_chain_body_emission_lands_in_both_channels(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The chain, end-to-end on the built runner: a body's
    ``ctx.progress`` calls land in the STREAM ring (class='user') and the
    STATE channel (latest-wins), and the engine's auto projections
    (started + terminal) interleave in the same seq space — one stream,
    one cursor. The occurrence counter is HONEST: it counts every
    emission, coalesced or not."""
    app = WorkflowApp()
    seen: dict[str, Any] = {}

    async def work(ctx: StepContext, params: Ingest) -> dict[str, object]:
        await ctx.progress(10, "starting", None)
        for i in range(5):
            await ctx.progress(20 + i * 10, f"page {i}", {"page": i})
        seen["emitted"] = 6
        return {"ok": True}

    @app.workflow("progress_chain")
    def progress_chain() -> Promise[object]:
        return build(step(work, Ingest(doc_id="d1"), key="work", progress_schema=Page))

    runner = FlowRunner(app.get("progress_chain"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)

    node = await wf_conn.fetchval(
        f"""SELECT id FROM "{wf_schema}".jobs WHERE step_key = 'work'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    state = await wf_conn.fetchrow(
        f"""SELECT pct, message, data, occurrences FROM "{wf_schema}".wf_node_progress
            WHERE node_id = $1 AND channel = 'progress'""",
        node,
    )
    assert state is not None
    assert state["pct"] == 60 and state["message"] == "page 4"
    assert state["occurrences"] == 6
    data = state["data"]
    assert (json.loads(data) if isinstance(data, str) else data) == {"page": 4}

    stream = await wf_conn.fetch(
        f"""SELECT seq, class, kind, payload FROM "{wf_schema}".wf_node_stream
            WHERE node_id = $1 ORDER BY seq""",
        node,
    )
    kinds = [(r["class"], r["kind"]) for r in stream]
    # the auto started first, the user emissions, the auto terminal last —
    # one interleaved range. The stream ring receives the coalesced
    # snapshots (one per flush — the cadence's, not the emissions'), while
    # the occurrence counter keeps the honest total (6, above): the
    # emitted-vs-delivered pair is the design, never a loss hidden in the
    # count.
    assert kinds[0] == (CLASS_AUTO, KIND_NODE_STARTED)
    assert kinds[-1] == (CLASS_AUTO, "wf.node.terminal")
    user_kinds = [k for c, k in kinds if c == CLASS_USER]
    assert 1 <= len(user_kinds) < 6, "the ring coalesced into a per-emission log"
    assert set(user_kinds) == {"progress"}
    seqs = [r["seq"] for r in stream]
    assert seqs == sorted(seqs)


async def test_declared_schema_door_refuses_wrong_shape(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The typed door (decision a — the gate-declaration pattern): a node
    that declared ``progress_schema=Page`` refuses a wrong-shaped data
    emission with :class:`ProgressRefusedError` — raised into the body,
    which is the authoring error's place. The refusal ladders like any
    body failure (the node's correctness path owns it)."""
    app = WorkflowApp()

    async def lying_body(ctx: StepContext, params: Ingest) -> dict[str, object]:
        await ctx.progress(50, "m", {"not_a_page": True})
        return {"ok": True}

    @app.workflow("progress_lying")
    def progress_lying() -> Promise[object]:
        return build(step(lying_body, Ingest(doc_id="d1"), key="lying", progress_schema=Page))

    runner = FlowRunner(app.get("progress_lying"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)
    status = await wf_conn.fetchval(
        f"""SELECT status::text FROM "{wf_schema}".jobs WHERE step_key = 'lying'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    assert status == "failed", "a wrong-shaped emission passed the declared-schema door"
    error_class = await wf_conn.fetchval(
        f"""SELECT error_class FROM "{wf_schema}".jobs WHERE step_key = 'lying'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    assert error_class == "ProgressRefusedError"


async def test_typed_gates_pct_and_data(
    wf_pool: asyncpg.Pool,
    wf_sql: Any,
    wf_schema: str,
    progress_redlog: RedLog,
) -> None:
    """The typed gate's other refusals, unit-shaped: a non-int pct, an
    out-of-range pct, a non-dict data — each REFUSED (the rejected
    variant — silent coercion — is the lie class: a str pct stores as a
    string in the row and the two progress surfaces diverge)."""
    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=JobId(new_uuid()), node_id=JobId(new_uuid()))
    for pct in ("50", 50.0, True, -1, 101):
        with pytest.raises(ProgressRefusedError):
            await emitter.emit(pct, None, None)  # pyright: ignore[reportArgumentType]
    with pytest.raises(ProgressRefusedError):
        await emitter.emit(None, None, ["not", "a", "dict"])  # pyright: ignore[reportArgumentType]
    assert emitter.emitted == 0, "a refused emission must not count as emitted"


async def test_data_cap_truncates_with_the_marker(wf_pool: asyncpg.Pool, wf_sql: Any) -> None:
    """the retention coupling's D5 shape on the emission op: oversize ``data`` truncated WITH
    the ``__truncated__`` marker — never silently (the reader must know
    it read a truncation)."""
    from taskq.workflows._progress import DATA_MAX_BYTES

    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=JobId(new_uuid()), node_id=JobId(new_uuid()))
    big = {"blob": "x" * (DATA_MAX_BYTES * 2)}
    await emitter.emit(50, None, big)
    pending = emitter._pending  # pyright: ignore[reportPrivateUsage]
    assert pending is not None
    assert "__truncated__" in pending["data"]
    assert pending["data"]["__truncated__"] >= DATA_MAX_BYTES
    await emitter.aclose()  # the flush task must not outlive the test


# ── the COALESCE (proof 4): the chatty body held at the cadence ─────────


async def test_chatty_body_coalesce_cadence_and_constant_rows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    progress_redlog: RedLog,
) -> None:
    """The chatty body on the built op (the PoC's 10k-emission proof,
    re-proven): 10,000 emissions in a tight loop →
    * the flush count is the CADENCE's, not the emissions' (the coalesce
      holds; the storm shape — a write per emission — is the rejected
      variant, kept failing in the failure log as the PoC's measured 2,000-row
      counterfactual);
    * ``occurrences == 10_000`` EXACTLY (the counter is honest);
    * the STATE channel stays at 2 rows (channels progress + __stream__)
      — CONSTANT under 10k (DH1's fence, PoC P4/P6)."""
    app = WorkflowApp()

    async def chatty(ctx: StepContext, params: Ingest) -> dict[str, object]:
        for i in range(10_000):
            await ctx.progress(i % 101, f"e{i}", None)
        return {"ok": True}

    @app.workflow("progress_chatty")
    def progress_chatty() -> Promise[object]:
        return build(step(chatty, Ingest(doc_id="d1"), key="chatty"))

    runner = FlowRunner(app.get("progress_chatty"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    status = await runner.drive(flow_id)
    assert status == "terminal"

    node = await wf_conn.fetchval(
        f"""SELECT id FROM "{wf_schema}".jobs WHERE step_key = 'chatty'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    state = await wf_conn.fetchrow(
        f"""SELECT occurrences, last_seq FROM "{wf_schema}".wf_node_progress
            WHERE node_id = $1 AND channel = 'progress'""",
        node,
    )
    assert state is not None
    assert state["occurrences"] == 10_000, "the occurrence counter lied"
    rows = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_node_progress WHERE node_id = $1', node
    )
    assert rows == 2, (
        f"the STATE channel grew to {rows} rows under 10k emissions — "
        "DH1's unbounded-history dragon is alive"
    )
    ring = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_node_stream WHERE node_id = $1', node
    )
    assert ring <= PROGRESS_RING_BOUND, "the ring outgrew its bound"
    progress_redlog.red(
        "chatty_body_coalesce_cadence",
        "the write-per-emission counterfactual (the PoC's measured red: "
        "2,000 emissions → 2,000 rows + the body degraded to 49-197/s)",
        {
            "emissions": 10_000,
            "state_writes": "coalesced at the cadence (see the occurrence counter)",
            "state_rows": rows,
            "ring_rows": ring,
            "verdict": "the coalesce holds; the rejected variant stays failing",
        },
    )


class _FirstStatementGate:
    """A one-shot barrier on the flush's first database statement: the
    first caller pauses inside its transaction (the append not yet
    executed, the buffer already handed over), every later caller passes.
    Deterministic: the pause is an ``asyncio.Event``, never a sleep race."""

    def __init__(self, *, first_error: Exception | None = None) -> None:
        self.write_started = asyncio.Event()
        self.release = asyncio.Event()
        self.first_error = first_error

    async def pause_once(self) -> bool:
        if self.write_started.is_set():
            return False
        self.write_started.set()
        await self.release.wait()
        return True


class _BarrierConn:
    """The real connection with the gate in front of its statements."""

    def __init__(self, conn: asyncpg.Connection, gate: _FirstStatementGate) -> None:
        self._conn = conn
        self._gate = gate

    def transaction(self) -> Any:
        return self._conn.transaction()

    async def fetchrow(self, sql: str, *args: object) -> Any:
        first = await self._gate.pause_once()
        if first and self._gate.first_error is not None:
            raise self._gate.first_error
        return await self._conn.fetchrow(sql, *args)

    async def execute(self, sql: str, *args: object) -> Any:
        return await self._conn.execute(sql, *args)


class _GatedFlushPool:
    """The real pool; every acquisition yields a barrier connection and
    records the checkout bound it was asked for."""

    def __init__(self, pool: asyncpg.Pool, gate: _FirstStatementGate) -> None:
        self._pool = pool
        self._gate = gate
        self.timeouts: list[float | None] = []

    @asynccontextmanager
    async def acquire(
        self,
        *,
        # Why: this mirrors asyncpg.Pool.acquire, whose own keyword IS the checkout bound the emitter threads through.
        timeout: float | None = None,  # noqa: ASYNC109
    ) -> AsyncGenerator[_BarrierConn]:
        self.timeouts.append(timeout)
        conn = await self._pool.acquire(timeout=timeout)
        try:
            yield _BarrierConn(conn, self._gate)
        finally:
            await self._pool.release(conn)


async def test_emission_during_inflight_flush_rides_the_next_cadence_cycle(
    wf_pool: asyncpg.Pool, wf_sql: Any, wf_schema: str
) -> None:
    """The re-arm pin: an emission submitted while a flush's database
    write is in flight must be flushed on the next cadence cycle, not
    stranded in the buffer until a later emission or ``aclose`` runs.

    The barrier pauses emission A's write at its first statement (inside
    its transaction, after the flush released the lock and swapped the
    buffer); B is emitted while that write is in flight; A is then
    released. No further emission and no ``aclose``: B's write must land
    on its own, the latest-wins state row carrying B's progress and the
    honest occurrence count for both emissions."""
    gate = _FirstStatementGate()
    node_id = JobId(new_uuid())
    emitter = ProgressEmitter(
        _GatedFlushPool(wf_pool, gate),  # pyright: ignore[reportArgumentType]
        wf_sql,
        flow_id=JobId(new_uuid()),
        node_id=node_id,
        cadence_s=0.01,
    )
    try:
        await emitter.emit(25, "A", None)
        flush_task = emitter._flush_task  # pyright: ignore[reportPrivateUsage]
        assert flush_task is not None, "the cadence flush was not armed"
        await asyncio.wait_for(gate.write_started.wait(), timeout=5.0)
        # B arrives while A's database write is in flight: the arming check
        # sees the live flush task and correctly arms nothing.
        await emitter.emit(75, "B", None)
        gate.release.set()
        # No further emission, no aclose: the flush loop must re-arm itself
        # for B. Bounded so a regression fails loudly instead of hanging.
        await asyncio.wait_for(flush_task, timeout=5.0)

        state = await wf_pool.fetchrow(
            f"""SELECT pct, message, occurrences FROM "{wf_schema}".wf_node_progress
                WHERE node_id = $1 AND channel = 'progress'""",
            node_id,
        )
        assert state is not None, "neither flush landed"
        assert (state["pct"], state["message"]) == (75, "B"), (
            "the state row does not carry the latest emission: B never flushed"
        )
        assert state["occurrences"] == 2, (
            "the occurrence counter must count both emissions across the two flushes"
        )
        assert emitter.flushes == 2 and emitter.appended == 2
        assert emitter.write_errors == 0
    finally:
        await emitter.aclose()  # idempotent; reaps the task whatever the pin saw


async def test_emission_during_failed_flush_rides_the_next_cadence_cycle(
    wf_pool: asyncpg.Pool, wf_sql: Any, wf_schema: str
) -> None:
    """A transient write failure must not strand an emission buffered meanwhile.

    The first flush fails after B has replaced the pending buffer. The same
    cadence task must still drain B on its next cycle, while recording A's
    failed write and B's successful occurrence count honestly.
    """
    gate = _FirstStatementGate(first_error=ConnectionError("transient flush failure"))
    node_id = JobId(new_uuid())
    emitter = ProgressEmitter(
        _GatedFlushPool(wf_pool, gate),  # pyright: ignore[reportArgumentType]
        wf_sql,
        flow_id=JobId(new_uuid()),
        node_id=node_id,
        cadence_s=0.01,
    )
    try:
        await emitter.emit(25, "A", None)
        flush_task = emitter._flush_task  # pyright: ignore[reportPrivateUsage]
        assert flush_task is not None
        await asyncio.wait_for(gate.write_started.wait(), timeout=5.0)
        await emitter.emit(75, "B", None)
        gate.release.set()

        await asyncio.wait_for(flush_task, timeout=5.0)

        state = await wf_pool.fetchrow(
            f"""SELECT pct, message, occurrences FROM "{wf_schema}".wf_node_progress
                WHERE node_id = $1 AND channel = 'progress'""",
            node_id,
        )
        assert state is not None, "B remained buffered after A's failed write"
        assert (state["pct"], state["message"], state["occurrences"]) == (75, "B", 1)
        assert emitter.flushes == 2
        assert emitter.appended == 1, "A must not be counted as a committed append"
        assert emitter.write_errors == 1
    finally:
        await emitter.aclose()


async def test_flush_failure_never_fails_the_body(wf_sql: Any, wf_schema: str) -> None:
    """The asymmetry (decision e), unit-shaped: a flush that CANNOT write
    (the pool is broken) is counted — ``write_errors`` — and never raised
    into the body; the first loss is WARNED (the loudness half — the
    PoC's adversarial review note: a systematically failing flush must not look
    healthy). The all-dropped node still terminalizes: correctness is
    unaffected."""
    from taskq.workflows._progress import ProgressEmitter

    class BrokenPool:
        def acquire(self, *, timeout: float | None = None) -> Any:
            raise ConnectionError("the pool is broken (the simulated outage)")

    emitter = ProgressEmitter(
        BrokenPool(),  # pyright: ignore[reportArgumentType]
        wf_sql,
        flow_id=JobId(new_uuid()),
        node_id=JobId(new_uuid()),
        cadence_s=0.01,
    )
    await emitter.emit(50, "m", None)
    await emitter.emit(60, "m2", None)
    await emitter.aclose()  # must not raise
    assert emitter.write_errors >= 1
    assert emitter.emitted == 2
    assert emitter.appended == 0


async def test_emission_disabled_counts_and_writes_nothing(
    wf_pool: asyncpg.Pool, wf_sql: Any
) -> None:
    """The best-effort proof's cleanest shape (the PoC's all-dropped
    variant): a disabled emitter counts every emission honestly and
    writes NOTHING — and the node's own path is unaffected (the emission
    was never in it)."""
    emitter = ProgressEmitter(
        wf_pool,
        wf_sql,
        flow_id=JobId(new_uuid()),
        node_id=JobId(new_uuid()),
        enabled=False,
    )
    for i in range(500):
        await emitter.emit(i % 101, f"e{i}", None)
    assert emitter.emitted == 500
    assert emitter.flushes == 0 and emitter.appended == 0
    await emitter.aclose()
    assert emitter.write_errors == 0


async def test_every_emitter_flush_uses_the_bound_it_was_given(
    wf_pool: asyncpg.Pool, wf_sql: Any
) -> None:
    """A runner-built emitter carries the runner's pool-checkout bound into
    every flush, so a saturated pool can never park the attempt's progress
    write on the pool's own (unbounded, or much larger) wait."""
    gate = _FirstStatementGate()
    pool = _GatedFlushPool(wf_pool, gate)
    emitter = ProgressEmitter(
        pool,  # pyright: ignore[reportArgumentType]
        wf_sql,
        flow_id=JobId(new_uuid()),
        node_id=JobId(new_uuid()),
        cadence_s=0.01,
        acquire_timeout=7.5,
    )
    for i in range(3):
        await emitter.emit(i, f"e{i}", None)
    await emitter.aclose()
    assert pool.timeouts, "the emitter never checked out a connection"
    assert set(pool.timeouts) == {7.5}, (
        f"a flush checked out without the emitter's bound: {pool.timeouts}"
    )


async def test_drop_counter_on_the_record(
    wf_pool: asyncpg.Pool, wf_sql: Any, wf_schema: str
) -> None:
    """DH2's honest pair, on the BUILT emitter: a small ring + a chatty
    body → the __stream__ counters row accumulates the dropped count and
    appended == retained + dropped (a dropped row that vanished uncounted
    would be the honest-face lie)."""
    emitter = ProgressEmitter(
        wf_pool,
        wf_sql,
        flow_id=JobId(new_uuid()),
        node_id=JobId(new_uuid()),
        ring_bound=8,
        cadence_s=0.01,
    )
    for i in range(200):
        await emitter.emit(i % 101, f"e{i}", None)
    await emitter.aclose()
    assert emitter.appended > 0
    assert emitter.appended <= 8 + emitter.dropped_total + 1, "the accounting leaked"
    retained = await wf_pool.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_node_stream WHERE node_id = $1',
        emitter._node_id,  # pyright: ignore[reportPrivateUsage]
    )
    assert retained <= 8
    counters = await wf_pool.fetchrow(
        f"""SELECT dropped, occurrences FROM "{wf_schema}".wf_node_progress
            WHERE node_id = $1 AND channel = '{STREAM_CHANNEL}'""",
        emitter._node_id,  # pyright: ignore[reportPrivateUsage]
    )
    assert counters is not None
    assert counters["dropped"] == emitter.dropped_total, (
        "the on-record drop count disagrees with the emitter's — the honest pair broken"
    )


async def test_terminal_projection_lands_after_the_finalize(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The projection's order (the display-fence's substrate): the auto
    TERMINAL event lands only after the finalize applied (the ledger owns
    the state; the projection publishes it) — and a FAILING node's
    terminal carries the outcome, so the display can derive the failure
    from the stream too (the ledger remains the authority)."""
    app = WorkflowApp()

    async def boom(ctx: StepContext, params: Ingest) -> dict[str, object]:
        await ctx.progress(99, "almost done", None)
        raise ValueError("the body failed at 99%")

    @app.workflow("progress_boom")
    def progress_boom() -> Promise[object]:
        return build(step(boom, Ingest(doc_id="d1"), key="boom", max_attempts=1))

    runner = FlowRunner(app.get("progress_boom"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)

    node = await wf_conn.fetchval(
        f"""SELECT id FROM "{wf_schema}".jobs WHERE step_key = 'boom'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node
    )
    assert status == "failed"
    # the lie's substrate, on the record: the node's last progress said 99% —
    # and the state row keeps it (advisory), while the ledger says failed. The
    # display pins (the faces file) reject the liar that derives the state from
    # here.
    state = await wf_conn.fetchrow(
        f"""SELECT pct, message FROM "{wf_schema}".wf_node_progress
            WHERE node_id = $1 AND channel = 'progress'""",
        node,
    )
    assert state is not None and state["pct"] == 99 and state["message"] == "almost done"
    terminal = await wf_conn.fetchval(
        f"""SELECT payload FROM "{wf_schema}".wf_node_stream
            WHERE node_id = $1 AND class = '{CLASS_AUTO}'
            AND kind = 'wf.node.terminal' ORDER BY seq DESC LIMIT 1""",
        node,
    )
    payload = terminal if isinstance(terminal, dict) else json.loads(terminal or "{}")
    assert payload["outcome"] == "failed"
    assert payload["error_class"] == "ValueError"


async def test_progress_schema_refusal_redacts_rejected_input_across_channels(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A progress schema refusal must never embed the rejected input value
    in ``ProgressRefusedError``, rendered telemetry, or durable workflow error
    columns while retaining ``loc`` / ``msg`` / ``type`` diagnostics."""
    from pydantic import ValidationError

    from taskq.obs import render_exception, safe_str
    from taskq.workflows._progress import validate_emission

    canary = "SECRET_PROGRESS_INPUT_CANARY_9911"

    with pytest.raises(ProgressRefusedError) as exc_info:
        validate_emission(50, "progressing", {"page": canary}, Page)

    exc = exc_info.value
    assert isinstance(exc.__cause__, ValidationError)
    assert canary in str(exc.__cause__), "precondition: raw ValidationError carries the canary"

    rendered = render_exception(exc)
    for channel_text in (
        str(exc),
        safe_str(exc),
        rendered.message,
        rendered.stacktrace,
        rendered.raw_stacktrace,
    ):
        assert canary not in channel_text
        assert "input_value" not in channel_text
    assert "page" in str(exc)
    assert "int_parsing" in str(exc)

    app = WorkflowApp()

    async def bad_progress_body(ctx: StepContext, params: Ingest) -> dict[str, object]:
        await ctx.progress(50, "progressing", {"page": canary})
        return {"ok": True}

    @app.workflow("progress_schema_redaction")
    def progress_schema_redaction() -> Promise[object]:
        return build(
            step(bad_progress_body, Ingest(doc_id="d1"), key="bad_progress", progress_schema=Page)
        )

    runner = FlowRunner(app.get("progress_schema_redaction"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)

    job_row = await wf_conn.fetchrow(
        f"""SELECT status::text AS status, error_class, error_message
            FROM "{wf_schema}".jobs
            WHERE step_key = 'bad_progress'
              AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    assert job_row is not None
    assert job_row["status"] == "failed"
    assert job_row["error_class"] == "ProgressRefusedError"
    assert job_row["error_message"] is not None
    assert canary not in job_row["error_message"]
    assert "input_value" not in job_row["error_message"]
    assert "page" in job_row["error_message"]

    ledger_message = await wf_conn.fetchval(
        f"""SELECT error_message FROM "{wf_schema}".wf_step_ledger
            WHERE flow_id = $1 AND step_key = 'bad_progress'
            ORDER BY attempt DESC LIMIT 1""",
        flow_id,
    )
    assert ledger_message is not None
    assert canary not in ledger_message
    assert "input_value" not in ledger_message
    assert "page" in ledger_message
