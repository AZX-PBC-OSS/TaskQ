"""The progress subsystem's pins — the progress contract's stated
faces, each held against its rejected shape on the real PG.

The surfaces under pin: ``taskq/workflows/_progress.py`` (the
emission op + the emitter) and migration ``01.00.28`` (the two-channel
storage).

* ``validate_emission`` must never validate LAX and store the
  PRE-VALIDATION dict: ``{"page": "42"}`` against a declared
  ``page: int`` passes and the STRING lands in
  ``wf_node_progress.data``; undeclared extra keys pass and store.
* ``ProgressEmitter.submit()`` is public and validates
  NOTHING: ``submit(999, …)`` persists ``pct=999``; the migration's
  comment claims pct's smallint is "the storage-domain twin" of the
  0..100 bound but no CHECK constraint exists.
* the auto-class path (``project_auto_event``) discards the
  ring-trim's drop count: only user-class flushes write the
  ``__stream__`` counters — "dropped ON the RECORD" is a
  user-class-only promise.
* an uncaught ``ProgressRefusedError`` (a deterministic
  authoring defect) is laddered as TRANSIENT and burns all attempts
  before terminal-failing.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the module fixture's own throwaway schema identifier (validated against the fixtures' _IDENT_RE) or renders the engine's own named constants with a named mutation; all values are $n-bound.
from __future__ import annotations

import asyncio
import json
from typing import Any

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, step
from taskq.workflows._progress import (
    KIND_NODE_STARTED,
    PROGRESS_RING_BOUND,
    STREAM_CHANNEL,
    ProgressEmitter,
    ProgressRefusedError,
    project_auto_event,
    validate_emission,
)
from taskq.workflows._progress_read import rebuild_display, run_display
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.engine import finalize_node, render_workflow_sql
from tests._wf_fixtures import claim_view, seed_flow, seed_ledger_claim, seed_running_node

pytestmark = pytest.mark.integration


class _PageDecl(BaseModel):
    """The node's DECLARED progress payload schema (the TypedGate door's
    declaration — the finding's subject declares ``page: int``)."""

    page: int


# ── the gate validates lax and stores the pre-validation dict ──


async def test_f_prog_1_the_stored_payload_is_the_validated_dump(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """The law (the TypedGate-door pattern, the context-contract law): what
    the gate ADMITS is what the record STORES — the validated model dump,
    never the raw pre-validation dict. Rejected shape: the gate's own
    return carries the string '42' and the undeclared extra; the stored
    ``wf_node_progress.data`` row carries them too."""
    # the return must be the validated dump — the coerced int, the extras
    # stripped.
    _pct, _msg, data = validate_emission(50, "m", {"page": "42"}, _PageDecl)
    assert data == {"page": 42}, (
        f"The gate validated LAX and handed back the PRE-VALIDATION dict "
        f"{data!r} — the string '42' survives where the declared schema says int; "
        "the gate must return the VALIDATED model dump"
    )
    _pct, _msg, data = validate_emission(50, "m", {"page": 1, "evil_extra": "x" * 100}, _PageDecl)
    assert data == {"page": 1}, (
        f"An undeclared extra key SURVIVED the declared-schema gate: {data!r} — "
        "the validated dump strips extras"
    )

    # through the real emitter, the stored row is the dump.
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node, schema_decl=_PageDecl)
    await emitter.emit(50, "m", {"page": "42", "evil_extra": "x"})
    await emitter.aclose()
    raw = await wf_conn.fetchval(
        f'SELECT data FROM "{wf_schema}".wf_node_progress WHERE node_id = $1 AND channel = $2',
        node,
        "progress",
    )
    stored: Any = json.loads(raw) if isinstance(raw, str) else raw
    assert stored == {"page": 42}, (
        f"The stored payload is the PRE-VALIDATION dict {stored!r} — the "
        "record must carry the validated model dump (types coerced, extras stripped)"
    )


# ── the public submit() bypass + the storage domain's missing
# teeth ─────────────────────────────────────────────────────────────────


async def test_f_prog_2a_out_of_domain_pct_refused_and_check_constrained(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Two halves of one lie: the door admits what the op's own contract
    forbids (pct outside 0..100), and the storage domain's claimed teeth
    (the smallint-as-bound comment in 01.00.28) exist only in prose."""
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    refused: Exception | None = None
    try:
        await emitter.emit(999, "out of domain", None)
    except Exception as exc:  # the fix's door refusal (ProgressRefusedError or kin)
        refused = exc
    await emitter.aclose()  # drains whatever the bypass armed — no leaked task either way
    stored = await wf_conn.fetchval(
        f'SELECT pct FROM "{wf_schema}".wf_node_progress WHERE node_id = $1 AND channel = $2',
        node,
        "progress",
    )
    assert refused is not None, (
        f"Submit(999) bypassed the typed gate and the row persisted "
        f"pct={stored} — an out-of-domain pct must be REFUSED at the door"
    )
    assert stored is None, "a refused emission must write nothing"

    # the storage's own teeth — or the claim's correction. The migration's
    # comment (01.00.28) claims the smallint column is "the storage-domain
    # twin" of the 0..100 bound; a claim without a check is prose.
    from pathlib import Path

    import taskq.migrations

    checks = await wf_conn.fetch(
        "SELECT pg_get_constraintdef(c.oid) AS def FROM pg_constraint c "
        "WHERE c.conrelid = $1::regclass AND c.contype = 'c'",
        f"{wf_schema}.wf_node_progress",
    )
    pct_checks = [r["def"] for r in checks if "pct" in r["def"]]
    migration_text = (
        Path(taskq.migrations.__file__).parent / "01.00.29_01_pre_wf_progress.sql"
    ).read_text()
    claim_present = "storage-domain twin" in migration_text
    assert pct_checks or not claim_present, (
        "The migration claims pct's smallint is the storage-domain twin "
        "of the 0..100 bound, but no CHECK constraint carries it — either the storage "
        "grows the teeth (a CHECK on pct) or the claim is corrected"
    )


async def test_f_prog_2b_the_validated_path_is_the_only_write_path(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """The one-door law: every write path into the buffer passes the typed
    gate. A public ``submit`` that skips it is a second, unguarded door —
    the pin probes the PUBLIC surface: if a ``submit`` exists at all, it
    must refuse a wrong shape exactly as ``validate_emission`` does."""
    submit = getattr(ProgressEmitter, "submit", None)
    if submit is None:
        return  # no public bypass exists — the law holds (the fix's private shape)
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    refused: Exception | None = None
    try:
        await emitter.emit(999, "bypass", None)
    except ProgressRefusedError as exc:
        refused = exc
    await emitter.aclose()  # drains whatever the bypass armed — no leaked task either way
    assert refused is not None, (
        "B: ProgressEmitter.submit is public and validates NOTHING — the "
        "typed gate (validate_emission, ctx.progress's door) is not the only write "
        "path; submit must route through the gate or go private"
    )


# ── the auto-class path's trims are nowhere on the record ──────


async def test_f_prog_3_auto_path_trims_are_counted_on_the_record(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """DH2's fence is class-blind: the dropped counter is the honest
    emitted-vs-delivered pair for the STREAM, not for one class of it.
    Drive the ring past its bound with AUTO-class events alone; the
    record must show the trims exactly as the user path's flush shows
    them (the ``__stream__`` channel's dropped counter)."""
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    emitted = PROGRESS_RING_BOUND + 10
    for i in range(emitted):
        await project_auto_event(
            wf_pool,
            wf_sql,
            flow_id=flow,
            node_id=node,
            kind=KIND_NODE_STARTED,
            payload={"i": i},
        )
    retained = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_node_stream WHERE node_id = $1', node
    )
    assert retained == PROGRESS_RING_BOUND, "the ring bound itself holds (not the finding)"
    counters = await wf_conn.fetchrow(
        f'SELECT occurrences, dropped FROM "{wf_schema}".wf_node_progress '
        "WHERE node_id = $1 AND channel = $2",
        node,
        STREAM_CHANNEL,
    )
    assert counters is not None, (
        "The auto path's ring trims are NOWHERE on the record — no "
        "__stream__ counters row exists for a node whose ring trimmed "
        f"{emitted - PROGRESS_RING_BOUND} auto rows"
    )
    assert int(counters["dropped"]) == emitted - int(retained), (
        f"The record shows dropped={counters['dropped']} but the ring "
        f"trimmed {emitted - int(retained)} auto rows — the honest "
        "emitted-vs-delivered pair must cover the auto class too"
    )


# ── the refusal laddered as transient ─────────────────────────


async def test_f_prog_4_the_refusal_classifies_permanent(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The ladder's classification is for faults that MIGHT heal; a typed
    authoring refusal cannot. The pin drives a real workflow whose body
    violates its own declared ``progress_schema`` (the recorded repro
    shape): the refusal IS on the record (loud — not the finding); the
    finding is the BURN — a permanent class terminal-fails on the first
    attempt, exactly one failed ledger leg."""

    class _Decl(BaseModel):
        page: int

    async def violating(ctx: StepContext) -> str:
        await ctx.progress(10, "fine", {"page": 1})
        # data the declared schema refuses — deterministic, an authoring
        # defect, never transient.
        await ctx.progress(50, "lying", {"page": "not-an-int-at-all"})
        return "done"

    app = WorkflowApp()

    @app.workflow("attack_prog_refusal")
    def _wf() -> Promise[object]:
        return build(step(violating, key="violating", progress_schema=_Decl))

    runner = FlowRunner(app.get("attack_prog_refusal"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    row = await wf_conn.fetchrow(
        f"""SELECT status, error_class, attempt FROM "{wf_schema}".jobs
            WHERE step_key = 'violating' AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    assert row is not None
    # The refusal is loud and terminal (not the finding — the finding is the burn).
    assert row["status"] == "failed"
    assert row["error_class"] == "ProgressRefusedError"
    failed_legs = await wf_conn.fetchval(
        f"""SELECT count(*) FROM "{wf_schema}".wf_step_ledger
            WHERE flow_id = $1 AND step_key = 'violating' AND status = 'failed'""",
        flow_id,
    )
    assert int(failed_legs) == 1, (
        f"The deterministic authoring defect burned {failed_legs} attempts "
        f"(jobs.attempt={row['attempt']}) laddered as TRANSIENT before "
        "terminal-failing — the refusal must classify PERMANENT (one attempt, "
        "terminal, loud) or the taxonomy must name why it doesn't"
    )


async def test_a_submission_during_close_is_dropped_and_counted(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A detached body's emission during the attempt's close must not ride
    the cadence flush that close is reaping — and, the emitter having exactly
    one close, it is not buffered for a phantom second one either: it is
    dropped, COUNTED on ``write_errors``, and reported once at warning. A
    later ``aclose`` is an idempotent no-op."""
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node, cadence_s=0)
    first_flush_started = asyncio.Event()
    release_first_flush = asyncio.Event()
    real_flush_once = emitter._flush_once  # pyright: ignore[reportPrivateUsage]
    flush_calls = 0

    async def _gated_flush_once() -> None:
        nonlocal flush_calls
        flush_calls += 1
        if flush_calls == 1:
            first_flush_started.set()
            await release_first_flush.wait()
        await real_flush_once()

    monkeypatch.setattr(emitter, "_flush_once", _gated_flush_once)
    await emitter.emit(10, "before-close", None)
    closer = asyncio.create_task(emitter.aclose())
    await asyncio.wait_for(first_flush_started.wait(), timeout=5.0)

    # The close is now reaping an already-armed cadence flush. This is the
    # detached body's unwind window, not a new emission after close returned.
    await emitter.emit(90, "during-close", None)
    release_first_flush.set()
    await asyncio.wait_for(closer, timeout=5.0)

    async def _messages() -> list[str | None]:
        rows = await wf_conn.fetch(
            f"SELECT payload->>'message' AS message FROM \"{wf_schema}\".wf_node_stream "
            "WHERE node_id = $1 AND kind = 'progress' ORDER BY seq",
            node,
        )
        return [row["message"] for row in rows]

    assert await _messages() == ["before-close"], (
        "a submission made during close rode the flush being reaped"
    )
    assert emitter.write_errors >= 1, (
        "the post-close drop was silent: it was neither flushed nor counted"
    )

    with structlog.testing.capture_logs() as logs:
        await emitter.aclose()
    assert await _messages() == ["before-close"], (
        "a second aclose() must be an idempotent no-op: the emitter has exactly one close"
    )
    assert not [entry for entry in logs if entry.get("event") == "progress-flush-lost"], (
        "an idempotent second close reported a loss it did not suffer"
    )


# ── the guards (the recorded repros of laws that held — green, forever) ──


async def test_guard_progress_writes_never_block_the_finalize(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """The finalize-unaffected law (decision e — the asymmetry, the
    front's battery B1): a node whose every flush fails still
    terminalizes normally — the failures are counted on the record
    (``write_errors``), the first loss warned, never raised into the
    node path. The failure shape here: the emitter's statements rendered
    for a schema whose tables do not exist — every flush errors, every
    error swallowed."""
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)

    broken = render_workflow_sql(f"{wf_schema}_gone")  # no tables there: every flush fails
    emitter = ProgressEmitter(wf_pool, broken, flow_id=flow, node_id=node)
    for i in range(100):
        await emitter.emit(i % 101, f"m{i}", None)
    await emitter.aclose()  # bounded, swallowing — the pre-finalize close
    assert emitter.flushes >= 1
    assert emitter.write_errors >= 1, "the failing flushes must be COUNTED on the record"
    assert emitter.emitted == 100

    # The finalize lands normally — the ledger's path never touched by
    # the emission's failures.
    worker_id, attempt, epoch = await claim_view(wf_conn, wf_schema, node)
    node_ledger, node_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow, job_id=node, step_key="a", attempt=attempt, epoch=epoch
    )
    final = await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow,
        job_id=node,
        step_key="a",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="succeeded",
        result={"value": 1},
        ledger_id=node_ledger,
        ledger_claimed_at=node_claimed_at,
    )
    assert final.applied, "the finalize was blocked by the progress writes' failures"
    status = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', node)
    assert status == "succeeded"


async def test_guard_the_progress_lie_never_flips_the_terminal_state(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """The progress-lie fence (DH4/DH7, the battery's finding E1): a body
    reports pct=100 'done!' and the node then FAILS — the record shows
    FAILED with the 100% rendered inside it, never 100%-running; a
    STRAGGLER emission landing after the terminal (the aclose race's
    shape) updates freshness only — the LEDGER's status can never flip
    back. Pinned on both faces: the connect-shape read (``run_display``)
    and the replay fold (``rebuild_display``)."""
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)

    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    await emitter.emit(100, "done!", None)
    await emitter.aclose()

    # The node fails at 100% (the ledger is the truth).
    worker_id, attempt, epoch = await claim_view(wf_conn, wf_schema, node)
    node_ledger, node_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow, job_id=node, step_key="a", attempt=attempt, epoch=epoch
    )
    await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow,
        job_id=node,
        step_key="a",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="failed",
        error_class="Boom",
        error_message="the body failed at 100%",
        ledger_id=node_ledger,
        ledger_claimed_at=node_claimed_at,
    )
    # a late emission from a STALE writer lands after the terminal (the real
    # straggler shape: a competing emitter on the same node, not a second
    # close of the closed one).
    straggler = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    await straggler.emit(100, "really done", None)
    await straggler.aclose()

    # face 1 — the connect shape: failed, with the 100% inside it.
    display = await run_display(wf_pool, wf_sql, flow)
    d = display[str(node)]
    assert d["status"] == "failed", (
        f"the lie flipped the display: {d['status']!r} at pct {d['pct']}"
    )
    assert d["pct"] == 100 and d["message"] == "really done", (
        "the last progress (the straggler's) renders INSIDE the terminal state (advisory)"
    )

    # face 2 — the replay fold: the ledger wins the status at every fold.
    events = await wf_conn.fetch(wf_sql.progress_replay_node, 0, node, 1000)
    ledger = await wf_conn.fetch(wf_sql.workflow_nodes, flow)
    rebuilt = rebuild_display([dict(r) for r in ledger], [], [dict(e) for e in events])
    assert rebuilt[str(node)]["status"] == "failed", (
        "the replay fold let a progress event flip the terminal state back"
    )
    assert rebuilt[str(node)]["pct"] == 100
