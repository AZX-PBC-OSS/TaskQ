"""The run-reservation fleet probe app the acceptance fleet executes.

The workflow registry is process-global and refuses a second registration of one
name, so every scenario's runs carry their own names and buckets: ``_TAG`` comes
from ``TASKQ_PROBE_TAG``, which the test sets before importing this module and
passes to every worker process it starts. Importing it twice in one process
(``importlib.reload`` under a fresh tag) is the test's own re-registration.

Bodies report what they did to the append-only ledger at ``TASKQ_PROBE_EVENTS``
and park on files under ``TASKQ_PROBE_GATES``, so a scenario decides every
interleaving instead of racing a sleep.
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

from pydantic import BaseModel

from taskq.ratelimit.refs import KeyedReservationRef
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.workflows import (
    Chain,
    ExecutionPolicy,
    Expired,
    Promise,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    step,
)
from taskq.workflows.api._runner_errors import RunReservationAncestorConflictError

_TAG = os.environ.get("TASKQ_PROBE_TAG") or "unset"

BUCKETS = {
    "serial": f"fleet_serial_{_TAG}",
    "keyed": f"fleet_keyed_{_TAG}",
    "ladder": f"fleet_ladder_{_TAG}",
    "exhaust": f"fleet_exhaust_{_TAG}",
    "multi_a": f"fleet_multi_a_{_TAG}",
    "multi_b": f"fleet_multi_b_{_TAG}",
    "parallel": f"fleet_parallel_{_TAG}",
    "headroom": f"fleet_headroom_{_TAG}",
    "spawn_static": f"fleet_spawn_static_{_TAG}",
    "spawn_keyed": f"fleet_spawn_keyed_{_TAG}",
}

#: The spawn chain's depth: two hops past the default spawn-depth cap, so the
#: ancestor walk the denial probe runs must not be truncated at the default.
CHAIN_DEPTH = 34

NAMES = {
    "serial": f"wf_fleet_serial_{_TAG}",
    "keyed": f"wf_fleet_keyed_{_TAG}",
    "ladder": f"wf_fleet_ladder_{_TAG}",
    "exhaust": f"wf_fleet_exhaust_{_TAG}",
    "exhaust_retry": f"wf_fleet_exhaust_retry_{_TAG}",
    "multi_ab": f"wf_fleet_multi_ab_{_TAG}",
    "multi_ba": f"wf_fleet_multi_ba_{_TAG}",
    "parallel": f"wf_fleet_parallel_{_TAG}",
    "headroom_holder": f"wf_fleet_headroom_holder_{_TAG}",
    "vanilla": f"wf_fleet_vanilla_{_TAG}",
    "spawn_parent_static": f"wf_fleet_spawn_parent_static_{_TAG}",
    "spawn_parent_keyed": f"wf_fleet_spawn_parent_keyed_{_TAG}",
    "spawn_child_static_run": f"wf_fleet_spawn_child_static_run_{_TAG}",
    "spawn_child_static_step": f"wf_fleet_spawn_child_static_step_{_TAG}",
    "spawn_child_keyed": f"wf_fleet_spawn_child_keyed_{_TAG}",
    "spawn_grandchild": f"wf_fleet_spawn_grandchild_{_TAG}",
}
CHAIN = [f"wf_fleet_chain_{_TAG}_{index}" for index in range(CHAIN_DEPTH)]


def _reservation(key: str, slots: int = 1) -> ConcurrencyReservation:
    """A declared bucket: the boot collects the INSTANCE and materialises its
    slot rows, so a bare name here would never get rows."""
    return ConcurrencyReservation(name=BUCKETS[key], slots=slots, lease=timedelta(seconds=30))


def _note(event: str, **fields: object) -> None:
    record = {"event": event, "t": time.time(), "pid": os.getpid(), **fields}
    with Path(os.environ["TASKQ_PROBE_EVENTS"]).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True, default=str) + "\n")


def _env(name: str, default: str | None = None) -> str | None:
    return os.environ.get(name) or default


async def _await_file(path: Path) -> None:
    """Block on an asyncio.Event the test sets by creating *path*.

    The file IS the channel: the test runs in another process, so there is no
    object to await. The 10 ms cadence is the harness's own poll — one ``stat``
    per tick, no I/O queue to hop to.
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


def _release_path(ctx: StepContext, kind: str) -> Path:
    return Path(os.environ["TASKQ_PROBE_GATES"]) / f"{kind}-{ctx.flow_id}.release"


async def _gate(ctx: StepContext) -> None:
    _note("gated", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    await _await_file(_release_path(ctx, ctx.node_key.replace(":", "_")))


class Out(BaseModel):
    key: str = ""
    #: A resolved default, because the compile resolves a keyed step
    #: reservation from the DECLARED payload; the runtime resolves the real key
    #: from the executing step's result, which is what makes the child's bucket
    #: spawn-time UNKNOWABLE (the runtime deadlock proof's premise).
    tenant: str = "unset"


class In(BaseModel):
    tenant: str = "acme"
    #: The run's own script: comma-separated ``kind:step[+step]`` entries where
    #: kind is ``park`` (wait for the cancellation), ``gate`` (wait for the
    #: test's release file), ``hold`` (wait for a human signal) or ``timer``
    #: (wait for the clock). Per-RUN, so a waiter created later in the same
    #: fleet runs its bodies outright.
    mode: str = "plain"


class Decision(BaseModel):
    verdict: str = "approved"


def _script(mode: str, key: str) -> set[str]:
    """The kinds this step's run scripted for it: ``kind:step[+step]`` entries."""
    kinds: set[str] = set()
    for entry in mode.split(","):
        kind, _, steps = entry.partition(":")
        if steps and key in steps.split("+"):
            kinds.add(kind)
    return kinds


async def _behave(ctx: StepContext) -> None:
    """The fleet bodies' shared script: the injection this RUN asks for."""
    key = ctx.node_key
    flow = str(ctx.flow_id)
    scripted = _script(_run_input(ctx).mode, key)
    _note("step_start", flow=flow, key=key, attempt=ctx.attempt)
    fail_attempts = int(_env("TASKQ_PROBE_FAIL_ATTEMPTS", "0") or 0)
    if _env("TASKQ_PROBE_FAIL_KEY") == key and ctx.attempt <= fail_attempts:
        _note("failing", flow=flow, key=key, attempt=ctx.attempt)
        raise RuntimeError(f"injected transient failure for {key} attempt {ctx.attempt}")
    if "hold" in scripted:
        _note("holding", flow=flow, key=key, attempt=ctx.attempt)
        timeout_s = 600.0  # Longer than any scenario: the test resolves the hold.
        outcome = await ctx.wait_signal((Decision,), timeout_s=timeout_s)
        _note(
            "delivered",
            flow=flow,
            key=key,
            attempt=ctx.attempt,
            expired=isinstance(outcome, Expired),
            verdict=getattr(outcome, "verdict", None),
        )
    if "timer" in scripted:
        # The clock's own hold: the node takes the held representation until the
        # timer fires, exactly as the human wait does.
        _note("timing", flow=flow, key=key, attempt=ctx.attempt)
        wake = await ctx.wait_until(float(_env("TASKQ_PROBE_TIMER_S", "2") or 2))
        _note("woken", flow=flow, key=key, attempt=ctx.attempt, fired_by=wake.fired_by)
    if "gate" in scripted and ctx.attempt == 1:
        await _gate(ctx)
    if "park" in scripted and ctx.attempt == 1:
        _note("parked", flow=flow, key=key, attempt=ctx.attempt)
        origin = await ctx.wait_cancelled()
        _note("cancel_observed", flow=flow, key=key, origin=origin.name, attempt=ctx.attempt)
        unwind = _env("TASKQ_PROBE_UNWIND")
        if unwind:
            # A real cleanup still runs after the cancel: the body keeps working
            # until its own unwind is done, so further cancellation deliveries
            # are absorbed rather than ending the node early.
            _note("unwinding", flow=flow, key=key)
            target = Path(unwind) / f"{flow}.unwind"
            while not target.exists():
                try:
                    await asyncio.sleep(0.02)
                except asyncio.CancelledError:
                    _note("unwind-continues", flow=flow, key=key)
            _note("unwound", flow=flow, key=key)
        raise asyncio.CancelledError
    _note("step_end", flow=flow, key=key, attempt=ctx.attempt)


def _body(key: str):
    async def body(ctx: StepContext) -> Out:
        await _behave(ctx)
        return Out(key=key)

    return body


def _follow(key: str):
    """The sequential arm: one wired source, so the second node runs after it."""

    async def body(ctx: StepContext, prior: Out) -> Out:
        await _behave(ctx)
        return Out(key=key, tenant=prior.tenant)

    return body


async def _join(ctx: StepContext, left: Out, right: Out) -> Out:
    await _behave(ctx)
    return Out(key=ctx.node_key)


async def _spawn_grandchild(ctx: StepContext) -> None:
    if _env("TASKQ_PROBE_SPAWN_GRANDCHILD_KEY") == ctx.node_key:
        handle = await ctx.spawn_flow(
            NAMES["spawn_grandchild"],
            input=In(tenant=_env("TASKQ_PROBE_CHILD_TENANT", "acme") or "acme"),
            result=Out,
        )
        _note("spawned", flow=str(ctx.flow_id), key=ctx.node_key, child=str(handle.flow_id))


def _run_input(ctx: StepContext) -> In:
    return In.model_validate(ctx.input)


_KEYED_RUN_RESERVATION = KeyedReservationRef.typed(
    In,
    base_name=BUCKETS["keyed"],
    key_fn=lambda value: value.tenant,
    slots=1,
    lease=timedelta(seconds=30),
)
_KEYED_STEP_RESERVATION = KeyedReservationRef.typed(
    Out,
    base_name=BUCKETS["spawn_keyed"],
    key_fn=lambda value: value.tenant,
    slots=1,
    lease=timedelta(seconds=30),
)
#: The spawn parent's run-level bucket: the SAME keyed family as the child's
#: per-record step, so the two runs' concrete names can collide (or not).
_KEYED_SPAWN_RUN_RESERVATION = KeyedReservationRef.typed(
    In,
    base_name=BUCKETS["spawn_keyed"],
    key_fn=lambda value: value.tenant,
    slots=1,
    lease=timedelta(seconds=30),
)


class Record(enum.Enum):
    OK = "ok"


async def _work_record(ctx: StepContext, record: Out) -> Record:
    """One per-record chain step: its keyed reservation resolves from THIS
    record's payload, which exists only once the emit runs."""
    await _behave(ctx)
    await _spawn_grandchild(ctx)
    return Record.OK


#: The child's per-record work: a chain step whose keyed reservation is
#: resolved from the record the parent-level body emits at RUNTIME — so no
#: spawn-time reader can know the child's bucket.
_RECORD_CHAIN = Chain(
    name=f"fleet_record_chain_{_TAG}",
    start="record",
    steps={
        "record": Step(
            body=_work_record,
            outcomes=Record,
            policy=ExecutionPolicy(reservations=(_KEYED_STEP_RESERVATION,)),
        )
    },
)


async def _emit_record(ctx: StepContext) -> None:
    """The child's entry: emit one record and finish (the chain step owns the
    run's per-record bucket)."""
    _note("step_start", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    await ctx.emit_batch(
        [
            chain_start(
                _RECORD_CHAIN,
                {"tenant": _run_input(ctx).tenant},
                map_index=0,
                trace_id=str(ctx.flow_id),
            )
        ],
        cursor={"page": 0},
    )
    _note("step_end", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)


async def _spawn(ctx: StepContext) -> Out:
    """The parent body: every spawn shape the acceptance scenarios exercise."""
    mode = _env("TASKQ_PROBE_SPAWN_MODE", "wait") or "wait"
    tenant = _run_input(ctx).tenant
    child_tenant = _env("TASKQ_PROBE_CHILD_TENANT", tenant) or tenant
    _note("step_start", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt, mode=mode)
    if mode == "refuse":
        outcomes: list[str] = []
        for child in ("spawn_child_static_run", "spawn_child_static_step"):
            try:
                await ctx.spawn_flow(NAMES[child], input=In(tenant=child_tenant), result=Out)
                outcomes.append(f"{child}:spawned")
            except RunReservationAncestorConflictError:
                outcomes.append(f"{child}:conflict")
        _note("spawn_outcomes", flow=str(ctx.flow_id), key=ctx.node_key, outcomes=outcomes)
    elif mode == "fire_forget":
        handle = await ctx.spawn_flow(
            NAMES["spawn_child_keyed"], input=In(tenant=child_tenant), result=Out
        )
        _note("spawned", flow=str(ctx.flow_id), key=ctx.node_key, child=str(handle.flow_id))
        if _env("TASKQ_PROBE_HOLD_PARENT_UNTIL") == "released":
            await _gate(ctx)
    elif mode == "chain":
        handle = await ctx.spawn_flow(
            CHAIN[0],
            input=In(tenant=child_tenant),
            result=Out,
            max_depth=CHAIN_DEPTH * 2,
        )
        _note("spawned", flow=str(ctx.flow_id), key=ctx.node_key, child=str(handle.flow_id))
        outcome = await handle.wait()
        _note("joined", flow=str(ctx.flow_id), key=ctx.node_key, outcome=type(outcome).__name__)
    elif mode == "bounded":
        handle = await ctx.spawn_flow(
            NAMES["spawn_child_keyed"], input=In(tenant=child_tenant), result=Out
        )
        outcome = await handle.wait(timeout_s=float(_env("TASKQ_PROBE_WAIT_TIMEOUT", "3") or 3))
        _note("joined", flow=str(ctx.flow_id), key=ctx.node_key, outcome=type(outcome).__name__)
    else:  # "wait"/"deadlock": the unbounded join
        handle = await ctx.spawn_flow(
            NAMES["spawn_child_keyed"], input=In(tenant=child_tenant), result=Out
        )
        _note("spawned", flow=str(ctx.flow_id), key=ctx.node_key, child=str(handle.flow_id))
        outcome = await handle.wait()
        _note("joined", flow=str(ctx.flow_id), key=ctx.node_key, outcome=type(outcome).__name__)
    _note("step_end", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
    return Out(key=ctx.node_key)


def _hop(child: str):
    async def hop(ctx: StepContext) -> Out:
        """One link of the deep chain: spawn the next level, wait unbounded."""
        _note("step_start", flow=str(ctx.flow_id), key=ctx.node_key, attempt=ctx.attempt)
        handle = await ctx.spawn_flow(
            child,
            input=In(tenant=_run_input(ctx).tenant),
            result=Out,
            max_depth=CHAIN_DEPTH * 2,
        )
        _note("spawned", flow=str(ctx.flow_id), key=ctx.node_key, child=str(handle.flow_id))
        outcome = await handle.wait()
        _note("joined", flow=str(ctx.flow_id), key=ctx.node_key, outcome=type(outcome).__name__)
        return Out(key=ctx.node_key)

    return hop


app = WorkflowApp()


@app.workflow(NAMES["serial"], run_reservations=(_reservation("serial"),))
def _serial_flow() -> Promise[object]:
    first = step(_body("first"), key="first")
    return build(step(_follow("second"), first, key="second"))


@app.workflow(NAMES["keyed"], run_reservations=(_KEYED_RUN_RESERVATION,))
def _keyed_flow() -> Promise[object]:
    first = step(_body("first"), key="first")
    return build(step(_follow("second"), first, key="second"))


@app.workflow(NAMES["ladder"], run_reservations=(_reservation("ladder"),))
def _ladder_flow() -> Promise[object]:
    flaky = step(_body("flaky"), key="flaky")
    held = step(_follow("hold"), flaky, key="hold")
    return build(step(_follow("nap"), held, key="nap"))


@app.workflow(NAMES["exhaust"], run_reservations=(_reservation("exhaust"),))
def _exhaust_flow() -> Promise[object]:
    return build(step(_body("boom"), key="boom"))


@app.workflow(NAMES["exhaust_retry"], run_reservations=(_reservation("exhaust"),))
def _exhaust_retry_flow() -> Promise[object]:
    return build(step(_body("work"), key="work"))


@app.workflow(
    NAMES["multi_ab"], run_reservations=(_reservation("multi_a"), _reservation("multi_b"))
)
def _multi_ab_flow() -> Promise[object]:
    first = step(_body("first"), key="first")
    return build(step(_follow("second"), first, key="second"))


@app.workflow(
    NAMES["multi_ba"], run_reservations=(_reservation("multi_b"), _reservation("multi_a"))
)
def _multi_ba_flow() -> Promise[object]:
    first = step(_body("first"), key="first")
    return build(step(_follow("second"), first, key="second"))


@app.workflow(NAMES["parallel"], run_reservations=(_reservation("parallel", slots=2),))
def _parallel_flow() -> Promise[object]:
    left = step(_body("left"), key="left")
    right = step(_body("right"), key="right")
    return build(step(_join, left, right, key="join"))


@app.workflow(NAMES["headroom_holder"], run_reservations=(_reservation("headroom"),))
def _headroom_holder_flow() -> Promise[object]:
    return build(step(_body("hold"), key="hold"))


@app.workflow(NAMES["vanilla"])
def _vanilla_flow() -> Promise[object]:
    return build(step(_body("work"), key="work", reservations=(_reservation("headroom"),)))


@app.workflow(NAMES["spawn_parent_static"], run_reservations=(_reservation("spawn_static"),))
def _spawn_parent_static_flow() -> Promise[object]:
    return build(step(_spawn, key="spawn"))


@app.workflow(NAMES["spawn_parent_keyed"], run_reservations=(_KEYED_SPAWN_RUN_RESERVATION,))
def _spawn_parent_keyed_flow() -> Promise[object]:
    return build(step(_spawn, key="spawn"))


@app.workflow(NAMES["spawn_child_static_run"], run_reservations=(_reservation("spawn_static"),))
def _spawn_child_static_run_flow() -> Promise[object]:
    return build(step(_body("leaf"), key="leaf"))


@app.workflow(NAMES["spawn_child_static_step"])
def _spawn_child_static_step_flow() -> Promise[object]:
    return build(step(_body("leaf"), key="leaf", reservations=(_reservation("spawn_static"),)))


@app.workflow(NAMES["spawn_child_keyed"])
def _spawn_child_keyed_flow() -> Promise[object]:
    return build(chain_source(_RECORD_CHAIN, _emit_record, key="source"))


@app.workflow(NAMES["spawn_grandchild"])
def _spawn_grandchild_flow() -> Promise[object]:
    return build(chain_source(_RECORD_CHAIN, _emit_record, key="source"))


def _chain_factory(child: str):
    def factory() -> Promise[object]:
        return build(step(_hop(child), key="hop"))

    return factory


for _index, _name in enumerate(CHAIN):
    _child = CHAIN[_index + 1] if _index + 1 < len(CHAIN) else NAMES["spawn_child_keyed"]
    app.workflow(_name)(_chain_factory(_child))

#: ``--actors`` resolves this empty registry; the imported WorkflowApp is what
#: the worker dispatches (the CLI's workflow-only boot).
ACTORS: dict[str, object] = {}
