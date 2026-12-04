# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the schema name the test harness passes to the worker process; all values are $-bound.
"""The acceptance fleet's probe app: real workflow bodies the fleet executes.

The workflow registry is process-global and refuses a second registration of
one name, so every scenario's runs carry their own names: ``_TAG`` comes from
``TASKQ_PROBE_TAG``, which the test sets before importing this module and
passes to every worker process it starts. Importing it twice in one process
(``importlib.reload`` under a fresh tag) is the test's own re-registration.

Two channels carry what the fleet did, and both are the REAL ones:

* the append-only ledger at ``TASKQ_PROBE_EVENTS`` — one JSON line per event a
  body observes, written by the body itself in the worker process. The run-level
  terminal hook records the whole validated :class:`RunTerminalEvent` it
  received, so an assertion on a field is an assertion on what the fleet
  actually delivered, not on what the test hoped it would;
* the run's own same-database domain settlement. When ``TASKQ_PROBE_DOMAIN=1``
  the hook settles the run's domain state with the application's own marker and
  effect in ONE transaction on its own connection — the completed-once pattern
  the engine documents (at-least-once delivery, exactly one domain effect per
  run incarnation).

Bodies park on files under ``TASKQ_PROBE_GATES`` rather than sleeping, so a
scenario decides every interleaving instead of racing a wall clock.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import json
import os
import time
from datetime import timedelta
from pathlib import Path
from typing import Any, cast

import asyncpg
from pydantic import BaseModel

from taskq.retry import RetryPolicy
from taskq.workflows import (
    Chain,
    ExecutionPolicy,
    ExhaustionEvent,
    Exit,
    Promise,
    Refine,
    RetrySpec,
    RunTerminalEvent,
    Step,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    loop,
    step,
)

_TAG = os.environ.get("TASKQ_PROBE_TAG") or "unset"

#: Every body, node and hook in this app runs on the queue the fleet consumes.
QUEUE = "default"

#: The one actor name every workflow's run-level hook is addressed at. One actor
#: name, one queue (the schema's own law), so a single name keeps the boot
#: projection's cohort set trivial.
HOOK_ACTOR = f"wf_acceptance_hook_{_TAG}"

NAMES = {
    "succeed": f"wf_acceptance_succeed_{_TAG}",
    "exit_early": f"wf_acceptance_exit_{_TAG}",
    "node_exhaustion": f"wf_acceptance_node_exhaustion_{_TAG}",
    "loop_exhaustion": f"wf_acceptance_loop_exhaustion_{_TAG}",
    "gated_peer_exhaustion": f"wf_acceptance_gated_peer_exhaustion_{_TAG}",
    "gated_peer_loop": f"wf_acceptance_gated_peer_loop_{_TAG}",
    "crash_reclaim": f"wf_acceptance_crash_reclaim_{_TAG}",
    "operator_cancel": f"wf_acceptance_operator_cancel_{_TAG}",
    "reopen_hold": f"wf_acceptance_reopen_hold_{_TAG}",
    "effect_obligation": f"wf_acceptance_effect_obligation_{_TAG}",
    "loop_escalation": f"wf_acceptance_loop_escalation_{_TAG}",
    "producer_edges": f"wf_acceptance_producer_edges_{_TAG}",
}

#: ``producer_edges`` declares the workflow's own admission bound; the test
#: reads the same number so its expectations cannot drift from the declaration.
PRODUCER_MAX_ACTIVE_RUNS = 2
PRODUCER_UNIQUE_FOR = timedelta(hours=1)


class Out(BaseModel):
    key: str = ""


def _note(event: str, **fields: object) -> None:
    record = {"event": event, "t": time.time(), "pid": os.getpid(), **fields}
    with Path(os.environ["TASKQ_PROBE_EVENTS"]).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True, default=str) + "\n")


async def _await_file(path: Path) -> None:
    """Block until the test creates *path*.

    The file IS the channel: the test runs in another process, so there is no
    object to await. The 10 ms cadence is one ``stat`` per tick, not a sleep
    standing in for a handshake.
    """
    released = asyncio.Event()

    async def _watch() -> None:
        while not path.exists():  # noqa: ASYNC110, ASYNC240  # Why: a file the test creates is the only cross-process release channel; one stat per 10 ms tick is the mechanism, not a shortcut.
            await asyncio.sleep(0.01)
        released.set()

    watcher = asyncio.create_task(_watch())
    try:
        await released.wait()
    finally:
        watcher.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await watcher


def gate_path(flow: object, key: str) -> Path:
    return Path(os.environ["TASKQ_PROBE_GATES"]) / f"{key.replace(':', '_')}-{flow}.release"


async def _gate(ctx: StepContext) -> None:
    _note("gated", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    await _await_file(gate_path(ctx.flow_id, ctx.node_key))


# ── the run-level hook ───────────────────────────────────────────────────


async def _settle_domain_once(event: RunTerminalEvent) -> str:
    """The application's completed-once settlement, in ONE transaction.

    The marker and the effect commit together, so a redelivered hook (the
    engine promises at-least-once execution) observes the marker and settles
    nothing twice. This is the pattern the docs prescribe for same-database
    exactly-once domain effects; the connection is the application's own, which
    is what makes it the application's transaction.
    """
    dsn = os.environ["TASKQ_PG_DSN"]
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction():
            inserted = await conn.fetchval(
                f'INSERT INTO "{schema}".wf_acceptance_domain '
                "(flow_id, run_epoch, flow_name, outcome) VALUES ($1, $2, $3, $4) "
                "ON CONFLICT (flow_id, run_epoch) DO NOTHING RETURNING flow_id",
                event.flow_id,
                event.run_epoch,
                event.flow_name,
                event.outcome,
            )
            if inserted is None:
                return "duplicate"
            await conn.execute(
                f'INSERT INTO "{schema}".wf_acceptance_domain_state (name, settled) '
                "VALUES ($1, 1) ON CONFLICT (name) DO UPDATE "
                "SET settled = wf_acceptance_domain_state.settled + 1",
                event.flow_name,
            )
            return "settled"
    finally:
        await conn.close()


async def _on_terminal(ctx: StepContext, event: RunTerminalEvent) -> None:
    """The run-level terminal hook body.

    Records the delivered event, settles the run's domain state once, and — only
    when the scenario asks for it — crashes AFTER its own transaction commits,
    which is the at-least-once delivery window the completed-once pattern exists
    for.
    """
    _note(
        "hook_delivered",
        flow=str(event.flow_id),
        epoch=event.run_epoch,
        key=ctx.node_key,
        attempt=ctx.attempt,
        terminal_event=event.model_dump(mode="json"),
    )
    if os.environ.get("TASKQ_PROBE_DOMAIN") != "1":
        return
    verdict = await _settle_domain_once(event)
    _note("hook_domain", flow=str(event.flow_id), epoch=event.run_epoch, verdict=verdict)
    if verdict == "settled" and os.environ.get("TASKQ_PROBE_HOOK_CRASH") == "after_commit":
        _note("hook_crashed", flow=str(event.flow_id), epoch=event.run_epoch)
        raise RuntimeError("the hook body crashed after its domain transaction committed")


def _hook_effect() -> TerminalEffect:
    return TerminalEffect(
        body=_on_terminal,
        policy=ExecutionPolicy(
            actor=HOOK_ACTOR,
            queue=QUEUE,
            retry=RetrySpec(
                policy=RetryPolicy(
                    max_attempts=2,
                    base=timedelta(seconds=0.05),
                    cap=timedelta(seconds=0.05),
                    jitter=0,
                )
            ),
        ),
    )


# ── the bodies ───────────────────────────────────────────────────────────


async def _leaf_holds(ctx: StepContext) -> Out:
    """A body that does its work only once the test releases it.

    It is how a scenario holds a real run mid-execution without a sleep: the
    node is genuinely running (claimed, heartbeating, leased) until the test
    creates the release file.
    """
    await _gate(ctx)
    _note("body_ended", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    return Out(key=ctx.node_key)


async def _leaf_after_exit(ctx: StepContext, prior: Out) -> Out:
    _note("body_ran", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    return Out(key=ctx.node_key)


async def _leaf_exit(ctx: StepContext) -> Exit[Out]:
    """A typed early exit: the run succeeds and the downstream node is skipped."""
    _note("body_ran", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    return Exit(Out(key=ctx.node_key))


async def _leaf_fails(ctx: StepContext) -> Out:
    _note("body_raised", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    raise RuntimeError(f"deliberate failure of {ctx.node_key} (attempt {ctx.attempt})")


async def _leaf_fails_then_holds(ctx: StepContext) -> Out:
    """Fails its first attempt, then holds the re-armed attempt open.

    A manual reopen lands the second attempt here, so a scenario can inspect the
    run in its NEW incarnation before it terminalises.
    """
    if ctx.attempt == 1:
        _note("body_raised", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
        raise RuntimeError(f"deliberate first-attempt failure of {ctx.node_key}")
    await _gate(ctx)
    _note("body_ended", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    return Out(key=ctx.node_key)


async def _leaf_parks(ctx: StepContext) -> Out:
    """A body that waits for the operator's cancel and unwinds."""
    _note("parked", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    origin = await ctx.wait_cancelled()
    _note("cancel_observed", flow=str(ctx.flow_id), key=ctx.node_key, origin=origin.name)
    raise asyncio.CancelledError


async def _loop_refines(ctx: StepContext, carry: Any) -> Refine[dict[str, int]]:
    _note("loop_iteration", flow=str(ctx.flow_id), key=ctx.node_key, carry=carry)
    return Refine({"n": int(cast("dict[str, int]", carry or {"n": 0})["n"]) + 1})


async def _obligation_parks(ctx: StepContext, event: ExhaustionEvent) -> None:
    """A post-terminal terminal-effect leaf that parks, then fails.

    It is the run's OWN work, released after the run ended: a scenario pins that
    it can stay live without holding — or poisoning — the run-level hook, and
    that its own later retry never reopens the run.
    """
    _note(
        "obligation_parked",
        flow=str(ctx.flow_id),
        key=ctx.node_key,
        attempt=ctx.attempt,
        epoch=event.run_epoch,
    )
    await _gate(ctx)
    raise RuntimeError(f"deliberate failure of obligation {ctx.node_key}")


async def _escalation_parks(ctx: StepContext, escalation: dict[str, object]) -> None:
    """The loop escalation step: a page that never comes back."""
    _note(
        "obligation_parked",
        flow=str(ctx.flow_id),
        key=ctx.node_key,
        attempt=ctx.attempt,
        escalation=escalation,
    )
    await _gate(ctx)


def _obligation_effect() -> TerminalEffect:
    return TerminalEffect(
        body=_obligation_parks,
        policy=ExecutionPolicy(
            actor=HOOK_ACTOR,
            queue=QUEUE,
            retry=RetrySpec(policy=RetryPolicy(max_attempts=1, jitter=0)),
        ),
    )


class Record(enum.Enum):
    OK = "ok"


async def _chain_work(ctx: StepContext, record: object) -> Record:
    _note("body_raised", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    raise RuntimeError(f"deliberate chain-step failure of {ctx.node_key}")


#: The record chain whose single step declares the run's ``on_exhaustion``
#: obligation: a chain step is the wiring that carries a full ``RetrySpec``, so
#: this is the public shape a real author writes for a node-level terminal effect.
_OBLIGATION_CHAIN = Chain(
    name=f"wf_acceptance_obligation_chain_{_TAG}",
    start="work",
    steps={
        "work": Step(
            body=_chain_work,
            outcomes=Record,
            policy=ExecutionPolicy(
                actor="wf",
                retry=RetrySpec(
                    policy=RetryPolicy(max_attempts=1, jitter=0),
                    on_exhaustion=_obligation_effect(),
                ),
            ),
        )
    },
)


async def _emit_one_record(ctx: StepContext) -> None:
    await ctx.emit_batch(
        [chain_start(_OBLIGATION_CHAIN, {"record": 0}, map_index=0, trace_id=str(ctx.flow_id))],
        cursor={"page": 0},
    )


# ── the probe app ────────────────────────────────────────────────────────

app = WorkflowApp()


@app.workflow(NAMES["succeed"], on_terminal=_hook_effect())
def _succeed_flow() -> Promise[object]:
    return build(step(_leaf_holds, key="leaf"))


@app.workflow(NAMES["exit_early"], on_terminal=_hook_effect())
def _exit_early_flow() -> Promise[object]:
    first = step(_leaf_exit, key="first")
    return build(step(_leaf_after_exit, first, key="after"))


@app.workflow(NAMES["node_exhaustion"], on_terminal=_hook_effect())
def _node_exhaustion_flow() -> Promise[object]:
    return build(step(_leaf_fails, key="boom", max_attempts=1))


@app.workflow(NAMES["loop_exhaustion"], on_terminal=_hook_effect())
def _loop_exhaustion_flow() -> Promise[object]:
    return build(loop("spin", _loop_refines, max_iterations=1, on_exhausted="fail"))


@app.workflow(NAMES["gated_peer_exhaustion"], on_terminal=_hook_effect())
def _gated_peer_exhaustion_flow() -> Promise[object]:
    return build(
        step(_leaf_fails, key="boom", max_attempts=1),
        step(_leaf_holds, key="peer"),
    )


@app.workflow(NAMES["gated_peer_loop"], on_terminal=_hook_effect())
def _gated_peer_loop_flow() -> Promise[object]:
    return build(
        loop("spin", _loop_refines, max_iterations=1, on_exhausted="fail"),
        step(_leaf_holds, key="peer"),
    )


@app.workflow(NAMES["crash_reclaim"], on_terminal=_hook_effect())
def _crash_reclaim_flow() -> Promise[object]:
    return build(step(_leaf_holds, key="stuck", max_attempts=1))


@app.workflow(NAMES["reopen_hold"], on_terminal=_hook_effect())
def _reopen_hold_flow() -> Promise[object]:
    return build(step(_leaf_fails_then_holds, key="boom", max_attempts=2))


@app.workflow(NAMES["operator_cancel"], on_terminal=_hook_effect())
def _operator_cancel_flow() -> Promise[object]:
    return build(step(_leaf_parks, key="park"))


@app.workflow(NAMES["effect_obligation"], on_terminal=_hook_effect())
def _effect_obligation_flow() -> Promise[object]:
    return build(chain_source(_OBLIGATION_CHAIN, _emit_one_record, key="source"))


@app.workflow(NAMES["loop_escalation"], on_terminal=_hook_effect())
def _loop_escalation_flow() -> Promise[object]:
    return build(
        loop(
            "spin",
            _loop_refines,
            max_iterations=1,
            on_exhausted="escalate",
            escalates_to=_escalation_parks,
        )
    )


@app.workflow(
    NAMES["producer_edges"],
    max_active_runs=PRODUCER_MAX_ACTIVE_RUNS,
    unique_for=PRODUCER_UNIQUE_FOR,
    on_terminal=_hook_effect(),
)
def _producer_edges_flow() -> Promise[object]:
    return build(step(_leaf_holds, key="hold"))


#: ``--actors`` resolves this empty registry; the imported WorkflowApp is what
#: the worker dispatches (the CLI's workflow-only boot).
ACTORS: dict[str, object] = {}
