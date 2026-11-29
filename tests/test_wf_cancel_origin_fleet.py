"""The assembled fleet-level proof of workflow cancellation-origin parity (#720).

Unit and slice pins verify each channel where it lives. This file assembles the
system an operator actually runs — real worker processes spawned from the
production CLI on a real migrated Postgres schema, the real dispatcher / notify
listener / ``CancelController`` heartbeat loop, the real ``SIGTERM`` shutdown
orchestration, and real bodies running through the queue-is-the-runtime
execution door — and proves the acceptance scenarios together:

* **shutdown parity across all five body kinds** — a running static step, map
  item, chain step, chain source and loop body each observe
  ``cancellation_requested`` + ``CancelOrigin.SHUTDOWN`` within the bound, the
  claim is released back to the fleet without an operator-cancel terminal, and
  a restarted worker resumes each kind from its durable checkpoint and
  completes the run;
* **operator parity across all five body kinds** — ``cancel_workflow_run``
  wakes the holding worker through the real ``pg_notify`` channel, every body
  observes ``CancelOrigin.OPERATOR`` plus the operator's principal and reason,
  and the node and run terminalise ``cancelled`` with zero re-pend, zero
  reservation residue and zero held leases;
* **distinguishability** — the same body, driven once by each channel, records
  distinct ``(cancellation_requested, cancel_origin, cancel_reason,
  cancel_principal)`` tuples;
* **ignoring-flag safety** — a body that never reads the flag cannot commit an
  emitted page past the cancel fence, and its clean return cannot land
  ``succeeded`` on the cancelled run;
* **backpressure interaction (#718)** — a ``chain_source`` parked on
  ``EmitBackpressure`` is terminalised by ``cancel_workflow_run``, and one
  retrying a backpressured page mid-body observes the operator's cancel within
  the bound, leaving no stale rows, reservations or leases.

Observations come only from the real surfaces: the bodies' own event ledger,
the durable rows, and the machinery's derived capacity observation. No
collaborator graph is assembled by hand and no SQL is faked.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import importlib
import json
import os
import subprocess
import sys
import time
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from types import ModuleType
from typing import Any, cast

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.workflows import FlowRunner
from taskq.workflows._emit import EmitCapacityObservation, observe_emit_capacity
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api._runner_exit import cancel_workflow_run

pytestmark = pytest.mark.integration

#: The watched body kinds: one compiled workflow each.
_KINDS = ("static_step", "map_item", "chain_step", "chain_source", "loop_body")

_CANCEL_REASON = "retention hold expired"
_CANCEL_PRINCIPAL = "ops@example.com"

#: The observation bound the initiative promises on both transport paths.
_LATENCY_BOUND_S = 1.0

_PROBE_MODULE = '''"""The fleet probe app: real workflow bodies that record what they observe.

Every body writes one JSON line per event to ``TASKQ_FLEET_EVENTS`` so a
parent test process — and an operator — can read what the running worker
actually saw. ``TASKQ_FLEET_PARK=1`` makes the five watched bodies park on
their first attempt (the shutdown/cancel window); the resumed run executes
the same bodies with it unset and completes from the durable checkpoints.
"""

from __future__ import annotations

import asyncio
import enum
import json
import os
import time
from pathlib import Path
from typing import Any

from taskq.workflows import (
    Chain,
    Done,
    EmitBackpressure,
    Promise,
    Refine,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    loop,
    map_source,
    step,
)
from taskq.workflows._emit import EmitFencedError


def _note(event: str, **fields: object) -> None:
    record = {"event": event, "t": time.time(), "pid": os.getpid(), **fields}
    path = Path(os.environ["TASKQ_FLEET_EVENTS"])
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True, default=str) + "\\n")


def _parking(attempt: int) -> bool:
    """The channel's park window: the test that is exercising cancellation sets
    ``TASKQ_FLEET_PARK``, every watched body parks on its first attempt, and the
    restarted worker runs with it unset. The attempt leg keeps the window to the
    first attempt; a released chain source's public attempt is its LOGICAL
    attempt (the physical claim's counter is the row's own), so the environment
    gate — not the attempt — is what ends that body's window."""
    return os.environ.get("TASKQ_FLEET_PARK") == "1" and attempt == 1


async def _observe_cancel(ctx: StepContext, kind: str, **extra: object) -> None:
    """Announce the park, record the live tuple the body observed, unwind."""
    started = time.monotonic()
    _note(
        "parked",
        kind=kind,
        flow=str(ctx.flow_id),
        attempt=ctx.attempt,
        map_index=ctx.map_index,
        started_t=started,
        **extra,
    )
    origin = await ctx.wait_cancelled()
    _note(
        "observed",
        kind=kind,
        flow=str(ctx.flow_id),
        attempt=ctx.attempt,
        map_index=ctx.map_index,
        started_t=started,
        observed_t=time.monotonic(),
        cancellation_requested=ctx.cancellation_requested,
        cancel_origin=origin.name,
        cancel_reason=ctx.cancel_reason,
        cancel_principal=ctx.cancel_principal,
        **extra,
    )
    raise asyncio.CancelledError


async def _stage(kind: str) -> int:
    """One durable substep: the step ledger's memoised checkpoint."""
    _note("substep", kind=kind)
    return 7


class _Outcome(enum.Enum):
    OK = "ok"


# ── the five watched body kinds ──────────────────────────────────────────

async def _static_body(ctx: StepContext) -> dict[str, int]:
    _note("body_start", kind="static_step", flow=str(ctx.flow_id), attempt=ctx.attempt)
    value = await ctx.substep("stage", _stage, "static_step")
    if _parking(ctx.attempt):
        await _observe_cancel(ctx, "static_step")
    _note("done", kind="static_step", flow=str(ctx.flow_id), attempt=ctx.attempt)
    return {"value": value}


async def _seeds(ctx: StepContext) -> list[dict[str, int]]:
    return [{"record": 0}, {"record": 1}]


async def _map_item(ctx: StepContext, item: dict[str, int]) -> dict[str, int]:
    kind = "map_item"
    _note(
        "body_start",
        kind=kind,
        flow=str(ctx.flow_id),
        attempt=ctx.attempt,
        map_index=ctx.map_index,
    )
    value = await ctx.substep("stage", _stage, f"{kind}:{ctx.map_index}")
    if _parking(ctx.attempt):
        await _observe_cancel(ctx, kind)
    _note("done", kind=kind, flow=str(ctx.flow_id), map_index=ctx.map_index)
    return {"value": value + int(item["record"])}


async def _chain_leaf(ctx: StepContext, item: object) -> _Outcome:
    kind = "chain_step"
    _note("body_start", kind=kind, flow=str(ctx.flow_id), attempt=ctx.attempt)
    await ctx.substep("stage", _stage, kind)
    if _parking(ctx.attempt):
        await _observe_cancel(ctx, kind)
    _note("done", kind=kind, flow=str(ctx.flow_id))
    return _Outcome.OK


async def _quiet_leaf(ctx: StepContext, item: object) -> _Outcome:
    """A chain step that completes at once: the interaction shapes' children
    must hold capacity or land, never join the watched park set."""
    _note("child", kind="chain_child", flow=str(ctx.flow_id), attempt=ctx.attempt)
    return _Outcome.OK


_chain_step_chain = Chain(
    name="wf-fleet-chain-step",
    start="leaf",
    steps={"leaf": Step(body=_chain_leaf, outcomes=_Outcome)},
)

_chain_source_chain = Chain(
    name="wf-fleet-chain-source",
    start="screen",
    steps={"screen": Step(body=_quiet_leaf, outcomes=_Outcome)},
)


async def _chain_step_source(ctx: StepContext) -> None:
    await ctx.emit_batch(
        [chain_start(_chain_step_chain, {"record": 0}, map_index=0, trace_id="step-0")],
        cursor={"page": 0},
    )


async def _chain_source_body(ctx: StepContext) -> None:
    kind = "chain_source"
    cursor = await ctx.cursor()
    page = int(cursor.get("page", -1)) + 1
    _note("page", kind=kind, flow=str(ctx.flow_id), attempt=ctx.attempt, page=page)
    await ctx.emit_batch(
        [chain_start(_chain_source_chain, {"record": page}, map_index=page, trace_id=f"src-{page}")],
        cursor={"page": page},
    )
    if _parking(ctx.attempt):
        await _observe_cancel(ctx, kind)
    _note("done", kind=kind, flow=str(ctx.flow_id), attempt=ctx.attempt)


async def _loop_body(ctx: StepContext, carry: Any) -> Done[Any] | Refine[Any]:
    kind = "loop_body"
    _note("iteration", kind=kind, flow=str(ctx.flow_id), attempt=ctx.attempt, carry=carry)
    if carry == 0:
        return Refine(1)
    if _parking(ctx.attempt):
        await _observe_cancel(ctx, kind, carry=carry)
    if carry == 1:
        return Refine(2)
    return Done(carry)


# ── the #718 interaction shapes ──────────────────────────────────────────

async def _bp_child_body(ctx: StepContext, item: object) -> _Outcome:
    """The emitted chain step: it holds its row open (and therefore the run's
    emit capacity) until the run is cancelled."""
    _note("bp_child_parked", kind="bp_child", flow=str(ctx.flow_id), attempt=ctx.attempt)
    origin = await ctx.wait_cancelled()
    _note(
        "bp_child_observed",
        kind="bp_child",
        flow=str(ctx.flow_id),
        cancel_origin=origin.name,
        observed_t=time.time(),
    )
    raise asyncio.CancelledError


_bp_chain = Chain(
    name="wf-fleet-bp",
    start="screen",
    steps={"screen": Step(body=_bp_child_body, outcomes=_Outcome)},
)

_FIRST_PAGE = [
    chain_start(_bp_chain, {"record": 0}, map_index=0, trace_id="bp-0"),
    chain_start(_bp_chain, {"record": 1}, map_index=1, trace_id="bp-1"),
]
_SECOND_PAGE = [chain_start(_bp_chain, {"record": 2}, map_index=2, trace_id="bp-2")]


async def _bp_park_body(ctx: StepContext) -> None:
    """Page 0 fills the run's whole bound; page 1 cannot fit, so the admission
    raises and the runner parks the source through its own deferral arm."""
    _note("body_start", kind="bp_park", flow=str(ctx.flow_id), attempt=ctx.attempt)
    await ctx.emit_batch(_FIRST_PAGE, cursor={"page": 0})
    _note("page_committed", kind="bp_park", flow=str(ctx.flow_id), page=0)
    try:
        await ctx.emit_batch(_SECOND_PAGE, cursor={"page": 1})
    except EmitBackpressure as exc:
        _note(
            "parked_by_capacity",
            kind="bp_park",
            flow=str(ctx.flow_id),
            width=exc.page_width,
            bound=exc.bound,
            outstanding=exc.outstanding,
        )
        raise
    _note("emit_committed", kind="bp_park", flow=str(ctx.flow_id), page=1)


async def _bp_running_body(ctx: StepContext) -> None:
    """Fill the run's bound with page 0, then retry a second page mid-body:
    the body watches its own cancellation between admission attempts (the
    documented operator-cancel pattern) while the page keeps not fitting."""
    kind = "bp_running"
    _note("body_start", kind=kind, flow=str(ctx.flow_id), attempt=ctx.attempt)
    await ctx.emit_batch(_FIRST_PAGE, cursor={"page": 0})
    started = time.monotonic()
    _note("parked", kind=kind, flow=str(ctx.flow_id), started_t=started)
    while not ctx.cancellation_requested:
        try:
            await ctx.emit_batch(_SECOND_PAGE, cursor={"page": 1})
        except (EmitBackpressure, EmitFencedError):
            await asyncio.sleep(0.02)
    _note(
        "observed",
        kind=kind,
        flow=str(ctx.flow_id),
        started_t=started,
        observed_t=time.monotonic(),
        cancellation_requested=ctx.cancellation_requested,
        cancel_origin=ctx.cancel_origin.name,
        cancel_reason=ctx.cancel_reason,
        cancel_principal=ctx.cancel_principal,
    )
    raise asyncio.CancelledError


# ── the fence-safety shape: a body that never reads the flag ─────────────

_ignoring_chain = Chain(
    name="wf-fleet-ignoring",
    start="screen",
    steps={"screen": Step(body=_quiet_leaf, outcomes=_Outcome)},
)


async def _ignoring_body(ctx: StepContext) -> None:
    _note("body_start", kind="ignoring", flow=str(ctx.flow_id), attempt=ctx.attempt)
    await ctx.emit_batch(
        [chain_start(_ignoring_chain, {"record": 0}, map_index=0, trace_id="ig-0")],
        cursor={"page": 0},
    )
    _note("page_committed", kind="ignoring", flow=str(ctx.flow_id), page=0)
    # A body doing real work past the flag: it never reads
    # ``cancellation_requested``. The parent releases it only after the
    # operator's cancel verb has committed, so the next page is ordered after
    # the fence by an explicit cross-process hand-off rather than a sleep.
    release = Path(os.environ["TASKQ_FLEET_EVENTS"] + ".release")
    while not release.exists():
        await asyncio.sleep(0.02)
    _note("emit_attempt", kind="ignoring", flow=str(ctx.flow_id), attempt_t=time.monotonic())
    try:
        await ctx.emit_batch(
            [
                chain_start(_ignoring_chain, {"record": 1}, map_index=1, trace_id="ig-1"),
                chain_start(_ignoring_chain, {"record": 2}, map_index=2, trace_id="ig-2"),
            ],
            cursor={"page": 1},
        )
        _note("emit_committed", kind="ignoring", flow=str(ctx.flow_id), page=1)
    except EmitFencedError as exc:
        _note(
            "fenced",
            kind="ignoring",
            flow=str(ctx.flow_id),
            error_class=type(exc).__name__,
            fenced_t=time.time(),
        )
    _note("done", kind="ignoring", flow=str(ctx.flow_id), attempt=ctx.attempt)


app = WorkflowApp()


@app.workflow(__STATIC__)
def _static_flow() -> Promise[object]:
    return build(step(_static_body, key="solo"))


@app.workflow(__MAP__)
def _map_flow() -> Promise[object]:
    return build(map_source(step(_seeds, key="seeds"), _map_item))


@app.workflow(__CHAIN_STEP__)
def _chain_step_flow() -> Promise[object]:
    return build(chain_source(_chain_step_chain, _chain_step_source, key="source"))


@app.workflow(__CHAIN_SOURCE__)
def _chain_source_flow() -> Promise[object]:
    return build(chain_source(_chain_source_chain, _chain_source_body, key="source"))


@app.workflow(__LOOP__)
def _loop_flow() -> Promise[object]:
    return build(loop("spin", _loop_body, initial=0, max_iterations=4))


@app.workflow(__BP_PARK__, max_in_flight=2)
def _bp_park_flow() -> Promise[object]:
    return build(chain_source(_bp_chain, _bp_park_body, key="source"))


@app.workflow(__BP_RUNNING__, max_in_flight=2)
def _bp_running_flow() -> Promise[object]:
    return build(chain_source(_bp_chain, _bp_running_body, key="source"))


@app.workflow(__IGNORING__)
def _ignoring_flow() -> Promise[object]:
    return build(chain_source(_ignoring_chain, _ignoring_body, key="source"))


#: ``--actors`` resolves this empty registry; the imported WorkflowApp is what
#: the worker dispatches (the CLI's workflow-only boot).
ACTORS: dict[str, object] = {}
'''


def _workflow_names(suffix: str) -> dict[str, str]:
    """One run of the probe app's workflow names. The definition registry is
    process-global and refuses a second registration of one name, so each
    rendered module carries its own suffixed names."""
    return {
        **{kind: f"wf_fleet_{kind}_{suffix}" for kind in _KINDS},
        "bp_park": f"wf_fleet_bp_park_{suffix}",
        "bp_running": f"wf_fleet_bp_running_{suffix}",
        "ignoring": f"wf_fleet_ignoring_{suffix}",
    }


def _write_probe_module(tmp_path: Path) -> tuple[ModuleType, str, dict[str, str]]:
    """Render the probe module for this test and import it into the parent
    process — the run rows' producer. Returns the module, its
    ``module:ACTORS`` reference for the child's ``--actors``, and the
    workflow names it declared."""
    suffix = new_uuid().hex[:10]
    names = _workflow_names(suffix)
    source = _PROBE_MODULE
    for marker, key in (
        ("__STATIC__", "static_step"),
        ("__MAP__", "map_item"),
        ("__CHAIN_STEP__", "chain_step"),
        ("__CHAIN_SOURCE__", "chain_source"),
        ("__LOOP__", "loop_body"),
        ("__BP_PARK__", "bp_park"),
        ("__BP_RUNNING__", "bp_running"),
        ("__IGNORING__", "ignoring"),
    ):
        source = source.replace(marker, repr(names[key]))
    module_name = f"wf_cancel_fleet_probe_{suffix}"
    (tmp_path / f"{module_name}.py").write_text(source, encoding="utf-8")
    sys.path.insert(0, os.fspath(tmp_path))
    try:
        module = importlib.import_module(module_name)
    finally:
        sys.path.remove(os.fspath(tmp_path))
    return module, f"{module_name}:ACTORS", names


# ── real worker processes ────────────────────────────────────────────────


class _Worker:
    """One real worker from the production CLI, with its two captured output
    streams kept for honest failure messages."""

    def __init__(self, proc: subprocess.Popen[bytes], stdout: Path, stderr: Path) -> None:
        self.proc = proc
        self.stdout = stdout
        self.stderr = stderr

    @property
    def returncode(self) -> int | None:
        return self.proc.poll()

    async def wait(self, *, budget_s: float = 90.0) -> int:
        """Await the child's exit, failing with its output when it dies instead
        of letting a crashed worker look like a slow one."""
        try:
            return await asyncio.to_thread(self.proc.wait, budget_s)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            await asyncio.to_thread(self.proc.wait, 10)
            raise AssertionError(
                f"the worker did not exit within {budget_s}s:\n{self.output}"
            ) from (None)

    async def stop(self, *, budget_s: float = 60.0) -> int:
        """The supervisor's own stop shape: SIGTERM, bounded wait, hard kill as
        the last resort — the process is never orphaned."""
        if self.proc.poll() is None:
            with suppress(ProcessLookupError):
                self.proc.terminate()
            try:
                return await asyncio.to_thread(self.proc.wait, budget_s)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                await asyncio.to_thread(self.proc.wait, 10)
                raise
        returncode = self.proc.returncode
        assert returncode is not None, "the stopped worker has no exit code"
        return returncode

    @property
    def output(self) -> str:
        parts = []
        for label, path in (("stdout", self.stdout), ("stderr", self.stderr)):
            with suppress(FileNotFoundError):
                text = path.read_text(encoding="utf-8", errors="replace")
                parts.append(f"--- {label} ---\n{text[-6000:]}")
        return "\n".join(parts)


def _worker_environment(
    module_pg_schema: ModulePgSchema,
    tmp_path: Path,
    *,
    tag: str,
    events: Path,
    park: bool,
) -> dict[str, str]:
    """The child's own environment: the test's DSN/schema, the event ledger it
    writes, and only the knobs this file's claims depend on. Every inherited
    ``TASKQ_*`` is dropped so a developer's shell can never change what the
    fleet proof means."""
    env = {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}
    env.update(
        {
            "TASKQ_PG_DSN": module_pg_schema.pg_dsn,
            "TASKQ_SCHEMA_NAME": module_pg_schema.schema_name,
            "TASKQ_QUEUES": "default",
            "TASKQ_MAX_CONCURRENCY": "8",
            "TASKQ_POLL_INTERVAL": "0.05",
            # 1.0 is the settings floor; a run's own terminal is written by the
            # leader sweep, so a scenario waiting for a completed run waits at
            # most one tick past its last node.
            "TASKQ_SWEEP_INTERVAL": "1.0",
            # The shipped 10 s heartbeat stays: a sub-second operator
            # observation therefore proves the NOTIFY wake path, because the
            # poll backstop alone cannot explain it.
            "TASKQ_HEARTBEAT_INTERVAL": "10.0",
            "TASKQ_HEALTH_ENABLED": "false",
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path(tag),
            "TASKQ_WATCHDOG_ENABLED": "false",
            "TASKQ_LOOP_LAG_WARN_BUDGET": "9999",
            "TASKQ_LOOP_LAG_BUDGET": "9999",
            "TASKQ_FLEET_EVENTS": os.fspath(events),
            "TASKQ_FLEET_PARK": "1" if park else "0",
            "PYTHONPATH": os.fspath(tmp_path),
        }
    )
    return env


def _spawn_worker(
    *,
    module_pg_schema: ModulePgSchema,
    tmp_path: Path,
    tag: str,
    actors: str,
    events: Path,
    park: bool,
    until_idle: bool = False,
) -> _Worker:
    """One real worker from the `taskq worker` CLI entry an operator runs, with
    the probe app as its ``--actors`` module."""
    command = [
        sys.executable,
        "-m",
        "taskq",
        "worker",
        "--actors",
        actors,
        "--queues",
        "default",
        "--poll-interval",
        "0.05",
        "--max-concurrency",
        "8",
        "--worker-label",
        tag,
        "--health-socket-path",
        unique_health_sock_path(tag),
    ]
    if until_idle:
        command.extend(
            [
                "--until-idle",
                "--idle-settle-window",
                "0.5",
                "--idle-poll-interval",
                "0.1",
                "--idle-max-runtime",
                "180",
            ]
        )
    env = _worker_environment(module_pg_schema, tmp_path, tag=tag, events=events, park=park)
    stdout = tmp_path / f"{tag}.stdout"
    stderr = tmp_path / f"{tag}.stderr"
    with stdout.open("wb") as out_fh, stderr.open("wb") as err_fh:
        proc = subprocess.Popen(command, env=env, stdout=out_fh, stderr=err_fh)  # noqa: S603  # Why: fixed argv, this repository's own module entry point.
    return _Worker(proc, stdout, stderr)


@asynccontextmanager
async def _worker(
    *,
    module_pg_schema: ModulePgSchema,
    tmp_path: Path,
    tag: str,
    actors: str,
    events: Path,
    park: bool,
    until_idle: bool = False,
) -> AsyncGenerator[_Worker]:
    worker = _spawn_worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag=tag,
        actors=actors,
        events=events,
        park=park,
        until_idle=until_idle,
    )
    try:
        yield worker
    finally:
        if worker.returncode is None:
            with suppress(Exception):
                await worker.stop()


def _assert_clean_exit(worker: _Worker, returncode: int) -> None:
    assert returncode == 0, f"the worker exited rc={returncode}:\n{worker.output}"


# ── event-ledger + row helpers ───────────────────────────────────────────


def _events(events: Path) -> list[dict[str, Any]]:
    if not events.exists():
        return []
    return [
        cast("dict[str, Any]", json.loads(line))
        for line in events.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def _of(
    entries: Sequence[dict[str, Any]],
    event: str,
    *,
    kind: str | None = None,
    flow: JobId | str | None = None,
) -> list[dict[str, Any]]:
    return [
        entry
        for entry in entries
        if entry["event"] == event
        and (kind is None or entry.get("kind") == kind)
        and (flow is None or entry.get("flow") == str(flow))
    ]


async def _wait_for_events(
    events: Path,
    predicate: Callable[[list[dict[str, Any]]], bool],
    *,
    description: str,
    worker: _Worker | None = None,
    budget_s: float = 90.0,
) -> list[dict[str, Any]]:
    """Wait for the probe ledger to satisfy *predicate*, failing at once if the
    worker dies first — a dead worker never gets to look like a slow one."""

    def _ready() -> bool:
        if worker is not None and worker.returncode is not None:
            raise AssertionError(
                f"the worker exited rc={worker.returncode} before {description}:\n{worker.output}"
            )
        return bool(predicate(_events(events)))

    try:
        await wait_for_condition(
            _ready, description=description, timeout=budget_s, poll_interval=0.02
        )
    except AssertionError as exc:
        if worker is not None:
            raise AssertionError(f"{exc}\n{worker.output}") from None
        raise
    return _events(events)


async def _create_run(pool: asyncpg.Pool, schema: str, compiled: Any) -> JobId:
    """The run's rows through the runner's own ``create_flow`` — the production
    producer the fleet's dispatch claims."""
    async with FlowRunner(compiled, pool, schema) as runner:
        return (await runner.create_flow()).flow_id


async def _flow_rows(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f"SELECT id, step_key, map_index::int AS map_index, status::text AS status, "
        "attempt::int AS attempt, interrupt_count::int AS interrupt_count, "
        "cancel_phase::int AS cancel_phase, error_class, locked_by_worker, "
        "lock_expires_at, metadata "
        f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 "
        "ORDER BY step_key, map_index NULLS FIRST",
        flow_id,
    )
    decoded: list[dict[str, Any]] = []
    for row in rows:
        record = dict(row)
        raw = record["metadata"]
        record["metadata"] = json.loads(raw) if isinstance(raw, str) else raw
        decoded.append(record)
    return decoded


def _node(
    rows: Sequence[dict[str, Any]], step_key: str, *, map_index: int | None = None
) -> dict[str, Any]:
    matches = [row for row in rows if row["step_key"] == step_key]
    if map_index is not None:
        matches = [row for row in matches if row["map_index"] == map_index]
    assert len(matches) == 1, f"expected one {step_key!r} row, got {matches}"
    return matches[0]


async def _root_status(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> str:
    status = await conn.fetchval(
        f'SELECT status::text AS status FROM "{schema}".jobs '
        "WHERE id = $1 AND step_key = '__flow__'",
        flow_id,
    )
    assert status is not None, f"run {flow_id} lost its root row"
    return str(status)


async def _wait_for_root(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, status: str, *, budget_s: float = 90.0
) -> None:
    """Wait for the run's own root row to reach *status* (the leader sweep
    writes a completed run's terminal, so this waits at most one sweep tick
    past its last node)."""
    deadline = time.monotonic() + budget_s
    seen = "missing"
    while time.monotonic() < deadline:
        seen = await _root_status(conn, schema, flow_id)
        if seen == status:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"run {flow_id} never reached root status {status!r}; saw {seen!r}")


async def _ledger_rows(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f"SELECT step_key, status::text AS status, error_class, map_index::int AS map_index, "
        f'attempt::int AS attempt FROM "{schema}".wf_step_ledger WHERE flow_id = $1 '
        "ORDER BY step_key, map_index NULLS FIRST, attempt",
        flow_id,
    )
    return [dict(row) for row in rows]


async def _cancelled_events(conn: asyncpg.Connection, schema: str, job_id: Any) -> int:
    count = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1 '
        "AND kind = 'state_change' AND detail->>'to_state' = 'cancelled'",
        job_id,
    )
    return int(count)


async def _capacity(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> EmitCapacityObservation:
    return await observe_emit_capacity(conn, WorkflowSql.build(schema), flow_id=flow_id)


def _assert_released_for_the_fleet(
    rows: Sequence[dict[str, Any]],
    ledger: Sequence[dict[str, Any]],
    *,
    step_key: str,
    map_index: int | None = None,
) -> dict[str, Any]:
    """The shutdown disposition on one claim: back to ``pending`` for the
    fleet, interruption counted, lease cleared, and no operator-cancel
    terminal anywhere."""
    row = _node(rows, step_key, map_index=map_index)
    assert row["status"] == "pending", row
    assert row["interrupt_count"] == 1, row
    assert row["locked_by_worker"] is None and row["lock_expires_at"] is None, row
    assert row["cancel_phase"] == 0, row
    assert row["error_class"] in (None, "Interrupted"), row
    failed = [entry for entry in ledger if entry["status"] == "failed"]
    assert failed == [], f"the shutdown release wrote a failure: {failed}"
    cancelled = [entry for entry in ledger if entry["status"] == "cancelled"]
    assert cancelled == [], f"the shutdown release recorded an operator cancel: {cancelled}"
    return row


async def _assert_cancelled_node(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    rows: Sequence[dict[str, Any]],
    *,
    step_key: str,
    map_index: int | None = None,
    claimed: bool = True,
) -> None:
    """One operator-cancelled claim's whole estate: the workflow node terminal,
    its ledger claim terminalised, the lease released, the reservation key
    gone, and exactly one cancelled event. *claimed* is whether a running
    attempt owned the row when the cancel landed (a parked row has no
    attempt row to settle)."""
    row = _node(rows, step_key, map_index=map_index)
    assert row["status"] == "cancelled", row
    assert row["error_class"] == "WorkflowCancelled", row
    assert row["locked_by_worker"] is None and row["lock_expires_at"] is None, row
    assert "wf_emit_reservation" not in row["metadata"], row["metadata"]
    ledger = [
        entry
        for entry in await _ledger_rows(conn, schema, flow_id)
        if entry["step_key"] == step_key and (map_index is None or entry["map_index"] == map_index)
    ]
    live = [entry for entry in ledger if entry["status"] in ("running", "awaited", "crashed")]
    assert live == [], f"the cancelled claim left a live ledger row: {live}"
    # A running attempt's own claim is terminalised ``cancelled``; a claim
    # this cancel reached while it rested (the parked source) is ``fenced``.
    # Both are the workflow cancel's own vocabulary on the ledger.
    assert any(
        entry["status"] in ("cancelled", "fenced") and entry["error_class"] == "WorkflowCancelled"
        for entry in ledger
    ), f"the cancelled claim's ledger row is not the workflow verdict: {ledger}"
    assert await _cancelled_events(conn, schema, row["id"]) == 1, row
    attempts = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1', row["id"]
    )
    assert attempts == (1 if claimed else 0), (
        f"the terminal wrote {attempts} attempt rows for a claim that ran={claimed}"
    )


async def _assert_no_live_rows_and_zero_capacity(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> None:
    """No non-terminal row, no held lease and no reservation/charge left on
    the run — the "zero stale rows, reservations, or leases" clause."""
    rows = await _flow_rows(conn, schema, flow_id)
    live = [row for row in rows if row["status"] not in ("succeeded", "failed", "cancelled")]
    assert live == [], f"non-terminal rows left on the run: {live}"
    leases = [
        row
        for row in rows
        if row["locked_by_worker"] is not None or row["lock_expires_at"] is not None
    ]
    assert leases == [], f"held leases left on the run: {leases}"
    live_ledger = [
        entry
        for entry in await _ledger_rows(conn, schema, flow_id)
        if entry["status"] in ("running", "awaited", "crashed")
    ]
    assert live_ledger == [], f"non-terminal ledger rows left on the run: {live_ledger}"
    keys = [row for row in rows if "wf_emit_reservation" in row["metadata"]]
    assert keys == [], f"emit reservation keys left on the run: {keys}"
    observation = await _capacity(conn, schema, flow_id)
    assert observation.live_rows == 0 and observation.reservations == 0, observation


def _assert_within_bound(observed: dict[str, Any], requested_at: float, *, channel: str) -> None:
    # Both sides read the host's monotonic clock (the body's note in the
    # worker process, the request stamp in this one), so NTP adjustments
    # cannot manufacture a negative or artificially small latency.
    latency = float(observed["observed_t"]) - requested_at
    assert 0.0 <= latency <= _LATENCY_BOUND_S, (
        f"the body observed the {channel} cancel {latency:.3f}s after it was requested "
        f"(bound {_LATENCY_BOUND_S}s): {observed}"
    )


def _assert_shutdown_tuple(observed: dict[str, Any]) -> None:
    assert observed["cancellation_requested"] is True, observed
    assert observed["cancel_origin"] == "SHUTDOWN", observed
    assert observed["cancel_reason"] is None, observed
    assert observed["cancel_principal"] is None, observed


def _assert_operator_tuple(observed: dict[str, Any], *, reason: str, principal: str) -> None:
    assert observed["cancellation_requested"] is True, observed
    assert observed["cancel_origin"] == "OPERATOR", observed
    assert observed["cancel_reason"] == reason, observed
    assert observed["cancel_principal"] == principal, observed


# ── scenario 1: shutdown parity across all five body kinds ───────────────


@pytest.mark.load_sensitive  # Why: asserts a wall-clock <= 1.0s observation bound; CI runs the load_sensitive lane serially.
async def test_sigterm_releases_every_body_kind_and_the_reclaim_resumes(
    module_pg_schema: ModulePgSchema,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    """One running body of every kind is parked when the worker receives the
    real SIGTERM: each observes ``SHUTDOWN`` inside the bound, its claim is
    released to the fleet with the budget intact and no operator verdict, and
    a restarted worker resumes every kind from its durable checkpoint
    (memoised substep, source cursor, loop iteration ledger) and completes the
    run."""
    schema = module_pg_schema.schema_name
    events = tmp_path / "shutdown.jsonl"
    module, actors, names = _write_probe_module(tmp_path)
    app = cast("Any", module).app
    flows = {kind: await _create_run(wf_pool, schema, app.get(names[kind])) for kind in _KINDS}

    async with _worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag="wf-cancel-shutdown",
        actors=actors,
        events=events,
        park=True,
    ) as worker:
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "parked")) == 6,
            description="every body kind is running and parked on its cancel",
            worker=worker,
        )
        requested_at = time.monotonic()
        worker.proc.terminate()
        returncode = await worker.wait()
    _assert_clean_exit(worker, returncode)

    entries = _events(events)
    observed = _of(entries, "observed")
    assert len(observed) == 6, observed
    for entry in observed:
        _assert_shutdown_tuple(entry)
        _assert_within_bound(entry, requested_at, channel="SIGTERM shutdown")

    # Every released claim is back with the fleet: pending, interruption
    # counted, lease cleared, no operator terminal written anywhere.
    for kind, flow_id in flows.items():
        rows = await _flow_rows(wf_conn, schema, flow_id)
        ledger = await _ledger_rows(wf_conn, schema, flow_id)
        if kind == "static_step":
            _assert_released_for_the_fleet(rows, ledger, step_key="solo")
        elif kind == "map_item":
            for index in (0, 1):
                _assert_released_for_the_fleet(rows, ledger, step_key="seeds.item", map_index=index)
        elif kind == "chain_step":
            _assert_released_for_the_fleet(rows, ledger, step_key="leaf")
        elif kind == "chain_source":
            released = _assert_released_for_the_fleet(rows, ledger, step_key="source")
            assert released["metadata"]["emit_cursor"] == {"page": 0}, (
                f"the released source lost its committed cursor: {released['metadata']}"
            )
        else:
            _assert_released_for_the_fleet(rows, ledger, step_key="spin")
        assert await _root_status(wf_conn, schema, flow_id) == "running", (
            f"the shutdown release terminalised run {flow_id}"
        )
        for node in rows:
            assert await _cancelled_events(wf_conn, schema, node["id"]) == 0, (
                f"the shutdown release wrote an operator-cancel terminal on {node['step_key']}"
            )

    # The loop's iteration ledger is the resume checkpoint: iteration 0 is
    # durably succeeded before the park at iteration 1.
    loop_iterations = [
        entry
        for entry in await _ledger_rows(wf_conn, schema, flows["loop_body"])
        if ".iter" in entry["step_key"]
    ]
    assert [
        entry["status"] for entry in loop_iterations if entry["step_key"].endswith(".iter0")
    ] == ["succeeded"], loop_iterations

    # ── the reclaim: a restarted worker resumes each kind and completes ──
    async with _worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag="wf-cancel-resume",
        actors=actors,
        events=events,
        park=False,
        until_idle=True,
    ) as resume_worker:
        for flow_id in flows.values():
            await _wait_for_root(wf_conn, schema, flow_id, "succeeded")
        returncode = await resume_worker.wait()
    _assert_clean_exit(resume_worker, returncode)

    entries = _events(events)
    # The memoised substep ran exactly once per job across both attempts: the
    # resume consumed the step ledger rather than re-running the work.
    assert len(_of(entries, "substep", kind="static_step")) == 1, entries
    assert len(_of(entries, "substep", kind="chain_step")) == 1, entries
    map_substeps = [
        entry for entry in _of(entries, "substep") if str(entry["kind"]).startswith("map_item")
    ]
    assert len(map_substeps) == 2, map_substeps
    # The chain source resumed from its durable cursor: page 1 only, once.
    pages = _of(entries, "page", kind="chain_source")
    assert [entry["page"] for entry in pages] == [0, 1], pages
    # The loop resumed from its iteration ledger: iteration 0 never re-ran,
    # the cancelled iteration re-ran, and the loop closed.
    iterations = [
        (entry["attempt"], entry["carry"]) for entry in _of(entries, "iteration", kind="loop_body")
    ]
    assert iterations == [(1, 0), (1, 1), (2, 1), (2, 2)], iterations

    for kind, flow_id in flows.items():
        rows = await _flow_rows(wf_conn, schema, flow_id)
        live = [row for row in rows if row["status"] not in ("succeeded", "failed", "cancelled")]
        assert live == [], f"{kind} did not finish after the reclaim: {live}"
        ledger = await _ledger_rows(wf_conn, schema, flow_id)
        failed = [row for row in ledger if row["status"] == "failed"]
        assert failed == [], f"{kind} burned retry budget across the resume: {failed}"


# ── scenario 2: operator parity across all five body kinds ───────────────


async def _wait_for_rows_terminal(
    conn: asyncpg.Connection, schema: str, flows: Sequence[JobId], *, budget_s: float = 30.0
) -> None:
    """Wait until every row of the given runs is terminal — the holding
    worker's own gate before the test stops it, so shutdown can never be what
    settles the claims."""
    deadline = time.monotonic() + budget_s
    pending: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        pending = []
        for flow_id in flows:
            rows = await _flow_rows(conn, schema, flow_id)
            pending.extend(
                row for row in rows if row["status"] not in ("succeeded", "failed", "cancelled")
            )
        if not pending:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"rows never became terminal: {pending}")


@pytest.mark.load_sensitive  # Why: asserts a wall-clock <= 1.0s observation bound; CI runs the load_sensitive lane serially.
async def test_operator_cancel_terminalises_every_body_kind(
    module_pg_schema: ModulePgSchema,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    """One running body of every kind is parked when ``cancel_workflow_run``
    commits: the real NOTIFY wake carries the operator's record into each
    running attempt, every body observes ``OPERATOR`` + principal + reason
    inside the bound, and each node and run terminalises ``cancelled`` with
    zero re-pend, zero reservation residue and zero held leases."""
    schema = module_pg_schema.schema_name
    events = tmp_path / "operator.jsonl"
    module, actors, names = _write_probe_module(tmp_path)
    app = cast("Any", module).app
    flows = {kind: await _create_run(wf_pool, schema, app.get(names[kind])) for kind in _KINDS}

    requested: dict[JobId, float] = {}
    async with _worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag="wf-cancel-operator",
        actors=actors,
        events=events,
        park=True,
    ) as worker:
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "parked")) == 6,
            description="every body kind is running and parked on its cancel",
            worker=worker,
        )
        # The operator's own verb, once per run: the run row's cancel columns
        # and the post-commit NOTIFY are the only wake the worker gets (its
        # heartbeat backstop is ten seconds away).
        for flow_id in flows.values():
            requested[flow_id] = time.monotonic()
            await cancel_workflow_run(
                wf_pool,
                schema=schema,
                flow_id=flow_id,
                reason=_CANCEL_REASON,
                principal=_CANCEL_PRINCIPAL,
            )
        entries = await _wait_for_events(
            events,
            lambda seen: len(_of(seen, "observed")) == 6,
            description="every body observed the operator cancel through NOTIFY",
            worker=worker,
            budget_s=20.0,
        )
        await _wait_for_rows_terminal(wf_conn, schema, list(flows.values()))
        returncode = await worker.stop()
    _assert_clean_exit(worker, returncode)

    for kind, flow_id in flows.items():
        watched = _of(entries, "observed", flow=flow_id)
        assert watched, f"the {kind} body never recorded its observation"
        for entry in watched:
            _assert_operator_tuple(entry, reason=_CANCEL_REASON, principal=_CANCEL_PRINCIPAL)
            _assert_within_bound(entry, requested[flow_id], channel="operator cancel")

        rows = await _flow_rows(wf_conn, schema, flow_id)
        if kind == "static_step":
            await _assert_cancelled_node(wf_conn, schema, flow_id, rows, step_key="solo")
        elif kind == "map_item":
            for index in (0, 1):
                await _assert_cancelled_node(
                    wf_conn, schema, flow_id, rows, step_key="seeds.item", map_index=index
                )
        elif kind == "chain_step":
            await _assert_cancelled_node(wf_conn, schema, flow_id, rows, step_key="leaf")
        elif kind == "chain_source":
            await _assert_cancelled_node(wf_conn, schema, flow_id, rows, step_key="source")
        else:
            await _assert_cancelled_node(wf_conn, schema, flow_id, rows, step_key="spin")

        assert await _root_status(wf_conn, schema, flow_id) == "cancelled", (
            f"the run behind the cancelled {kind} node is not terminal"
        )
        ledger = await _ledger_rows(wf_conn, schema, flow_id)
        failed = [row for row in ledger if row["status"] == "failed"]
        assert failed == [], f"the operator cancel burned retry budget: {failed}"
        await _assert_no_live_rows_and_zero_capacity(wf_conn, schema, flow_id)


# ── scenario 3: the two channels are distinguishable on one body ─────────


@pytest.mark.load_sensitive  # Why: asserts a wall-clock <= 1.0s observation bound; CI runs the load_sensitive lane serially.
async def test_a_shared_body_records_distinguishable_origin_tuples(
    module_pg_schema: ModulePgSchema,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    """The SAME static-step body, run once through worker shutdown and once
    through ``cancel_workflow_run``, records observably distinct
    ``(cancellation_requested, cancel_origin, cancel_reason,
    cancel_principal)`` tuples: the origin and the operator's record are the
    discriminator an operator's handler can switch on."""
    schema = module_pg_schema.schema_name
    events = tmp_path / "distinguish.jsonl"
    module, actors, names = _write_probe_module(tmp_path)
    app = cast("Any", module).app
    compiled = app.get(names["static_step"])

    # channel 1: the real SIGTERM shutdown
    shutdown_run = await _create_run(wf_pool, schema, compiled)
    async with _worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag="wf-cancel-distinguish-shutdown",
        actors=actors,
        events=events,
        park=True,
    ) as worker:
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "parked", flow=shutdown_run)) == 1,
            description="the shared body is parked for the shutdown channel",
            worker=worker,
        )
        requested_at = time.monotonic()
        worker.proc.terminate()
        returncode = await worker.wait()
    _assert_clean_exit(worker, returncode)
    shutdown_observed = _of(_events(events), "observed", flow=shutdown_run)
    assert len(shutdown_observed) == 1, shutdown_observed
    _assert_shutdown_tuple(shutdown_observed[0])
    _assert_within_bound(shutdown_observed[0], requested_at, channel="SIGTERM shutdown")

    # Retire the released run so the second worker has only the new run to
    # execute: the comparison is between channel observations, not a resume.
    await cancel_workflow_run(
        wf_pool, schema=schema, flow_id=shutdown_run, reason="retire", principal="test"
    )

    # channel 2: the operator's cancel through the real NOTIFY wake
    operator_run = await _create_run(wf_pool, schema, compiled)
    async with _worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag="wf-cancel-distinguish-operator",
        actors=actors,
        events=events,
        park=True,
    ) as worker:
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "parked", flow=operator_run)) == 1,
            description="the shared body is parked for the operator channel",
            worker=worker,
        )
        requested_at = time.monotonic()
        await cancel_workflow_run(
            wf_pool,
            schema=schema,
            flow_id=operator_run,
            reason=_CANCEL_REASON,
            principal=_CANCEL_PRINCIPAL,
        )
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "observed", flow=operator_run)) == 1,
            description="the shared body observed the operator channel",
            worker=worker,
            budget_s=20.0,
        )
        await _wait_for_rows_terminal(wf_conn, schema, [operator_run])
        returncode = await worker.stop()
    _assert_clean_exit(worker, returncode)
    operator_observed = _of(_events(events), "observed", flow=operator_run)
    assert len(operator_observed) == 1, operator_observed
    _assert_operator_tuple(operator_observed[0], reason=_CANCEL_REASON, principal=_CANCEL_PRINCIPAL)
    _assert_within_bound(operator_observed[0], requested_at, channel="operator cancel")

    def _tuple(entry: dict[str, Any]) -> tuple[object, ...]:
        return (
            entry["cancellation_requested"],
            entry["cancel_origin"],
            entry["cancel_reason"],
            entry["cancel_principal"],
        )

    shutdown_tuple = _tuple(shutdown_observed[0])
    operator_tuple = _tuple(operator_observed[0])
    assert shutdown_tuple == (True, "SHUTDOWN", None, None), shutdown_tuple
    assert operator_tuple == (True, "OPERATOR", _CANCEL_REASON, _CANCEL_PRINCIPAL), operator_tuple
    assert shutdown_tuple != operator_tuple, "the two channels recorded the same tuple"


# ── scenario 5: a body that ignores the flag cannot write past the fence ──


async def test_a_body_ignoring_the_flag_cannot_emit_past_the_cancel_fence(
    module_pg_schema: ModulePgSchema,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    """A ``chain_source`` that never reads ``cancellation_requested`` and
    attempts its next page after the run was cancelled: the fenced emit
    refuses the whole page (no partial children), and the body's clean return
    still records the run's ``cancelled`` verdict instead of ``succeeded``."""
    schema = module_pg_schema.schema_name
    events = tmp_path / "ignoring.jsonl"
    module, actors, names = _write_probe_module(tmp_path)
    app = cast("Any", module).app
    flow_id = await _create_run(wf_pool, schema, app.get(names["ignoring"]))

    async with _worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag="wf-cancel-ignoring",
        actors=actors,
        events=events,
        park=True,
        until_idle=True,
    ) as worker:
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "page_committed", kind="ignoring")) == 1,
            description="the ignoring body is running with its first page committed",
            worker=worker,
        )
        await cancel_workflow_run(
            wf_pool,
            schema=schema,
            flow_id=flow_id,
            reason=_CANCEL_REASON,
            principal=_CANCEL_PRINCIPAL,
        )
        committed_at = time.monotonic()
        await asyncio.to_thread(Path(os.fspath(events) + ".release").touch)
        entries = await _wait_for_events(
            events,
            lambda seen: bool(_of(seen, "fenced") or _of(seen, "emit_committed")),
            description="the ignoring body's second page was admitted or fenced",
            worker=worker,
            budget_s=20.0,
        )
        await _wait_for_rows_terminal(wf_conn, schema, [flow_id])
        returncode = await worker.wait()
    _assert_clean_exit(worker, returncode)

    attempts = _of(entries, "emit_attempt", kind="ignoring")
    fenced = _of(entries, "fenced", kind="ignoring")
    assert len(attempts) == 1, attempts
    assert attempts[0]["attempt_t"] >= committed_at, (
        "the test did not establish the ordering it claims: the emit attempt "
        f"({attempts[0]['attempt_t']}) preceded the committed cancel ({committed_at})"
    )
    assert len(fenced) == 1, f"the fenced emit was not recorded: {entries}"
    # The family's two refusals of a page on a cancelled run: the cancel
    # fence won before the cursor CAS, or this attempt's claim was already
    # gone. Either way the page was refused as a whole, never admitted.
    assert fenced[0]["error_class"] in {"EmitCancelledError", "EmitStaleClaimError"}, fenced[0]
    assert _of(entries, "emit_committed", kind="ignoring") == [], (
        "a body past the cancel fence committed its page"
    )

    rows = await _flow_rows(wf_conn, schema, flow_id)
    children = [row for row in rows if row["step_key"] == "screen"]
    assert [row["map_index"] for row in children] == [0], (
        f"the cancelled run must hold only its pre-cancel page: {children}"
    )
    await _assert_cancelled_node(wf_conn, schema, flow_id, rows, step_key="source")
    assert await _root_status(wf_conn, schema, flow_id) == "cancelled", (
        "the ignoring body's clean return landed a non-cancelled verdict on the run"
    )
    await _assert_no_live_rows_and_zero_capacity(wf_conn, schema, flow_id)


# ── scenario 6: #718 backpressure interaction ───────────────────────────


async def _wait_for_parked_row(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, *, budget_s: float = 30.0
) -> dict[str, Any]:
    """Wait for the runner's own durable park representation: the source row
    released, rescheduled and stamped with its ``EmitBackpressure`` deferral."""
    deadline = time.monotonic() + budget_s
    rows: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        rows = await _flow_rows(conn, schema, flow_id)
        [source] = [row for row in rows if row["step_key"] == "source"]
        deferral = source["metadata"].get("wf_deferral")
        if (
            source["status"] in ("scheduled", "pending", "awaited")
            and isinstance(deferral, dict)
            and deferral.get("signal") == "EmitBackpressure"
            and source["locked_by_worker"] is None
        ):
            return source
        await asyncio.sleep(0.02)
    raise AssertionError(f"the source never took the EmitBackpressure park: {rows}")


@pytest.mark.load_sensitive  # Why: asserts a wall-clock <= 1.0s observation bound; CI runs the load_sensitive lane serially.
async def test_a_parked_or_running_backpressured_chain_source_is_cancelled(
    module_pg_schema: ModulePgSchema,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    """#718's cancellation interaction, on the assembled worker: a
    ``chain_source`` parked on ``EmitBackpressure`` is terminalised by
    ``cancel_workflow_run``, while one retrying a backpressured page mid-body
    observes ``OPERATOR`` through the real NOTIFY wake inside the bound —
    leaving zero stale rows, reservations or leases on either run."""
    schema = module_pg_schema.schema_name
    events = tmp_path / "backpressure.jsonl"
    module, actors, names = _write_probe_module(tmp_path)
    app = cast("Any", module).app
    parked_run = await _create_run(wf_pool, schema, app.get(names["bp_park"]))
    running_run = await _create_run(wf_pool, schema, app.get(names["bp_running"]))

    async with _worker(
        module_pg_schema=module_pg_schema,
        tmp_path=tmp_path,
        tag="wf-cancel-backpressure",
        actors=actors,
        events=events,
        park=True,
    ) as worker:
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "parked_by_capacity", flow=parked_run)) == 1,
            description="the wide page raised EmitBackpressure before any write",
            worker=worker,
        )
        await _wait_for_parked_row(wf_conn, schema, parked_run)
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "parked", kind="bp_running", flow=running_run)) == 1,
            description="the running source filled its bound and is retrying page 1",
            worker=worker,
        )

        requested_at = time.monotonic()
        await cancel_workflow_run(
            wf_pool,
            schema=schema,
            flow_id=running_run,
            reason=_CANCEL_REASON,
            principal=_CANCEL_PRINCIPAL,
        )
        await _wait_for_events(
            events,
            lambda entries: len(_of(entries, "observed", kind="bp_running", flow=running_run)) == 1,
            description="the mid-body source observed the operator cancel",
            worker=worker,
            budget_s=20.0,
        )
        await cancel_workflow_run(
            wf_pool,
            schema=schema,
            flow_id=parked_run,
            reason=_CANCEL_REASON,
            principal=_CANCEL_PRINCIPAL,
        )
        # The parked row was terminalised inside the cancel's own transaction:
        # no body had to wake for it, so it is cancelled the moment the verb
        # returned.
        parked_rows_now = await _flow_rows(wf_conn, schema, parked_run)
        parked_source_now = _node(parked_rows_now, "source")
        assert parked_source_now["status"] == "cancelled", parked_source_now
        await _wait_for_rows_terminal(wf_conn, schema, [parked_run, running_run])
        returncode = await worker.stop()
    _assert_clean_exit(worker, returncode)

    entries = _events(events)
    observed = _of(entries, "observed", kind="bp_running", flow=running_run)
    assert len(observed) == 1, observed
    _assert_operator_tuple(observed[0], reason=_CANCEL_REASON, principal=_CANCEL_PRINCIPAL)
    _assert_within_bound(observed[0], requested_at, channel="operator cancel")

    for flow_id in (parked_run, running_run):
        rows = await _flow_rows(wf_conn, schema, flow_id)
        await _assert_cancelled_node(
            wf_conn,
            schema,
            flow_id,
            rows,
            step_key="source",
            claimed=flow_id == running_run,
        )
        assert await _root_status(wf_conn, schema, flow_id) == "cancelled", (
            f"the cancelled chain_source left run {flow_id} live"
        )
        await _assert_no_live_rows_and_zero_capacity(wf_conn, schema, flow_id)

    # Page 0 is each run's only committed page: the backpressured page 1
    # left no child row behind on either run.
    for flow_id in (parked_run, running_run):
        rows = await _flow_rows(wf_conn, schema, flow_id)
        children = [row for row in rows if row["step_key"] == "screen"]
        assert [row["map_index"] for row in children] == [0, 1], children
