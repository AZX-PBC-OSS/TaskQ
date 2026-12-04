# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the fixture-validated schema identifier; every caller-controlled value is $-bound.
"""The producer edges' acceptance suite: real workers, real leaders, real rows.

The slice pins live where their feature lives (``test_wf_max_active_runs``,
``test_wf_unique_for``, ``test_wf_on_terminal_hook``). This module assembles the
system an operator actually runs and proves the three producer edges where they
can only hold as a whole:

* real worker processes started from the production ``taskq worker`` entry point
  on a real migrated PostgreSQL schema — the real dispatch claim, the real
  queue-is-the-runtime execution door, the real heartbeats, the real ``SIGKILL``;
* the real elected leader's sweep ticks (the isolated terminal-hook backstop, the
  outbox drain, the nodeless-root reap, the retention prune);
* real application bodies and a real ``on_terminal`` hook, which records the
  validated :class:`RunTerminalEvent` it received and settles the run's
  same-database domain state exactly once per incarnation.

What each scenario proves:

* every terminal outcome of a run — success, a typed ``Exit``, node retry
  exhaustion, loop exhaustion, worker crash-reclaim exhaustion, an operator
  cancel and the nodeless-root reap — leaves exactly one ``wf_outbox`` intent and
  one hook job per ``(flow_id, run_epoch)``, delivered once to a real worker
  carrying the run's exact terminal facts;
* a paused real peer body withholds settlement entirely: a fail-closed node
  exhaustion and a loop exhaustion produce no intent while the peer is mid-body,
  and exactly one once it unwinds and commits;
* a manual reopen settles the epoch it leaves, re-arms the next one, and settles
  it while the prior epoch's post-terminal obligations (a terminal effect leaf and
  a loop escalation row) are still live — no poisoning across incarnations;
  retrying an obligation-only row never reopens the run;
* a failure injected inside the settlement write rolls the whole terminalizing
  transaction back (no root verdict, no intent — never a half-settled commit),
  the isolated backstop recovers a multi-batch backlog of fault-injected
  unsettled roots and the real workers execute their hooks, and retention holds
  every unsettled root back until it is settled, then releases it;
* the combined producer-edge burst on one workflow — ``max_active_runs``,
  ``unique_for`` + ``identity_key``, ``on_terminal`` and a completed-once
  same-database domain settlement — bounds admission, deduplicates repeats, and
  settles each incarnation's domain state exactly once even when the hook body
  crashes after its own transaction commits.

Recovery-only debris — a nodeless root, a terminal root whose eager settlement
was missed, the injected settlement fault — is created explicitly and named as
fault-injected state at its site; every worker, leader sweep, prune and hook body
under test is the real production one.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import os
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, cast

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import WF_LOOP_ESCALATION_STEP_KEY, WF_ON_TERMINAL_PENDING_KEY
from taskq.exceptions import MaxActiveRunsExceededError
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker._leader_shared import PruneResult, prune_terminal_jobs
from taskq.workflows import FlowRunner, RunClaim, cancel_workflow_run, retry_workflow_node
from taskq.workflows._effects import (
    RUN_TERMINAL_EFFECT_STEP_KEY,
    TERMINAL_EFFECT_SUFFIX,
    run_terminal_effect_key,
    settle_terminal_hooks,
)
from taskq.workflows.engine import render_workflow_sql
from tests import _wf_terminal_acceptance_probe as probe_module
from tests._fleet_subprocess import (
    FAST_FLEET_ENV,
    WAIT_BUDGET_S,
    Fleet,
    open_fleet,
    read_ledger,
    wait_for,
    wait_for_ledger,
)
from tests._fleet_subprocess import entries_matching as _of

pytestmark = pytest.mark.integration

# ── the waits ────────────────────────────────────────────────────────────
#
# Every wait in this file is a bounded poll of a durable observable or of the
# bodies' own ledger. None is a sleep: ``WAIT_BUDGET_S`` is the fleet's default
# bound and ``FAST_FLEET_ENV`` the worker timings those waits outlive.


#: The domain tables the probe's hook settles into, created per test so a
#: redelivered hook's marker is the only thing that can suppress a second write.
_DOMAIN_DDL = (
    'CREATE TABLE IF NOT EXISTS "{schema}".wf_acceptance_domain ('
    "    flow_id uuid NOT NULL,"
    "    run_epoch int NOT NULL,"
    "    flow_name text NOT NULL,"
    "    outcome text NOT NULL,"
    "    settled_at timestamptz NOT NULL DEFAULT clock_timestamp(),"
    "    PRIMARY KEY (flow_id, run_epoch)"
    ")",
    'CREATE TABLE IF NOT EXISTS "{schema}".wf_acceptance_domain_state ('
    "    name text PRIMARY KEY,"
    "    settled int NOT NULL DEFAULT 0"
    ")",
)


# ── the probe app ────────────────────────────────────────────────────────
#
# One checked-in probe module, reloaded per test under a fresh tag: the workflow
# registry is process-global and refuses a second registration of one name, so
# every test's module carries its own names. The bodies ARE the real bodies the
# fleet executes — the tag is naming, never a double.


class Probe:
    """One scenario's view of the probe app: its module, names, ledger, gates."""

    def __init__(self, module: Any, schema: str, tmp_path: Path) -> None:
        self.actors = f"{module.__name__}:ACTORS"
        self.names: dict[str, str] = module.NAMES
        self.hook_actor: str = module.HOOK_ACTOR
        self.schema = schema
        self._app = module.app
        self._compiled: dict[str, Any] = {}
        self.events = tmp_path / "events.jsonl"
        self.gates = tmp_path / "gates"
        self.gates.mkdir(exist_ok=True)

    def compiled(self, name_key: str) -> Any:
        """The compiled workflow for one probe shape, compiled once per scenario.

        ``WorkflowApp.get`` re-registers the definition's bodies on every call, so
        a scenario that creates several runs of one shape resolves it once.
        """
        name = self.names[name_key]
        cached = self._compiled.get(name)
        if cached is None:
            cached = self._app.get(name)
            self._compiled[name] = cached
        return cached

    def release(self, flow: JobId | str, key: str) -> None:
        """Release a gated body: the file its own wait polls for."""
        (self.gates / f"{key.replace(':', '_')}-{flow}.release").touch()


@pytest.fixture
async def probe(
    module_pg_schema: ModulePgSchema,
    wf_conn: asyncpg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Probe:
    """This test's probe app, its domain tables, and its ledger/gate homes.

    The definitions registry is process-global, so the tag is what makes two
    scenarios' names distinct; every worker process imports the same checked-in
    module under the same tag.
    """
    monkeypatch.setenv("TASKQ_PROBE_TAG", new_uuid().hex[-10:])
    module = importlib.reload(probe_module)
    for statement in _DOMAIN_DDL:
        await wf_conn.execute(statement.format(schema=module_pg_schema.schema_name))
    return Probe(module, module_pg_schema.schema_name, tmp_path)


# ── the fleet, the bodies' ledger and the schema ─────────────────────────


@asynccontextmanager
async def fleet(probe: Probe, dsn: str, **overrides: str) -> AsyncGenerator[Fleet]:
    """This scenario's real workers against the probe app, all gone when it ends."""
    probe_env = {
        "TASKQ_PROBE_EVENTS": str(probe.events),
        "TASKQ_PROBE_GATES": str(probe.gates),
        "TASKQ_PROBE_TAG": os.environ["TASKQ_PROBE_TAG"],
    }
    async with open_fleet(
        dsn=dsn,
        schema=probe.schema,
        actors=probe.actors,
        queues=probe_module.QUEUE,
        output_dir=probe.gates.parent,
        **{**FAST_FLEET_ENV, **probe_env, **overrides},
    ) as running:
        yield running


def _events(probe: Probe) -> list[dict[str, Any]]:
    return read_ledger(probe.events)


async def _wait(
    condition: Callable[[], Any],
    *,
    description: str,
    fleet_: Fleet | None = None,
    budget_s: float = WAIT_BUDGET_S,
) -> None:
    """Bounded poll of a durable observable, failing on a dead worker first."""
    await wait_for(
        condition,
        description=description,
        workers=fleet_.workers if fleet_ is not None else (),
        budget_s=budget_s,
    )


async def _wait_ledger(
    probe: Probe,
    predicate: Callable[[list[dict[str, Any]]], bool],
    *,
    description: str,
    fleet_: Fleet | None = None,
    budget_s: float = WAIT_BUDGET_S,
) -> list[dict[str, Any]]:
    """Wait for the bodies' ledger to satisfy *predicate*."""
    return await wait_for_ledger(
        probe.events,
        predicate,
        description=description,
        workers=fleet_.workers if fleet_ is not None else (),
        budget_s=budget_s,
    )


async def _create_run(
    pool: asyncpg.Pool,
    schema: str,
    compiled: Any,
    *,
    run_key: str | None = None,
    identity_key: str | None = None,
) -> RunClaim:
    """The run's rows through the runner's own ``create_flow`` — the production
    producer the fleet's dispatch claims."""
    async with FlowRunner(compiled, pool, schema) as runner:
        return await runner.create_flow(run_key=run_key, identity_key=identity_key)


async def _root(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> asyncpg.Record:
    row = await pool.fetchrow(f'SELECT * FROM "{schema}".jobs WHERE id = $1', flow_id)
    assert row is not None, f"run {flow_id} has no root row"
    return row


async def _root_status(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> str:
    return str(await pool.fetchval(f'SELECT status FROM "{schema}".jobs WHERE id = $1', flow_id))


async def _wait_root(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: JobId,
    status: str,
    *,
    fleet_: Fleet | None = None,
) -> asyncpg.Record:
    async def _reached() -> bool:
        return await _root_status(pool, schema, flow_id) == status

    try:
        await _wait(_reached, description=f"run {flow_id} reached {status!r}", fleet_=fleet_)
    except AssertionError as exc:
        raise AssertionError(
            f"{exc}\nroot={await _root_status(pool, schema, flow_id)!r} "
            f"nodes={[dict(row) for row in await _nodes(pool, schema, flow_id)]}"
        ) from None
    return await _root(pool, schema, flow_id)


async def _nodes(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> list[asyncpg.Record]:
    return await pool.fetch(
        f'SELECT step_key, status::text AS status, attempt, error_class FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' "
        "ORDER BY step_key",
        flow_id,
    )


async def _node(pool: asyncpg.Pool, schema: str, flow_id: JobId, key: str) -> asyncpg.Record | None:
    return await pool.fetchrow(
        f"SELECT id, status::text AS status, attempt, error_class, metadata, finished_at "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
        flow_id,
        key,
    )


async def _intents(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> list[asyncpg.Record]:
    return await pool.fetch(
        f"SELECT id, join_job_id, consumer_step_key, bindings, delivered "
        f'FROM "{schema}".wf_outbox WHERE flow_id = $1 ORDER BY created_at',
        flow_id,
    )


async def _run_level_intents(
    pool: asyncpg.Pool, schema: str, flow_id: JobId
) -> list[asyncpg.Record]:
    """The run's own incarnation intents, apart from any node-level effect."""
    return [
        intent
        for intent in await _intents(pool, schema, flow_id)
        if intent["consumer_step_key"] == RUN_TERMINAL_EFFECT_STEP_KEY
    ]


async def _hook_pending(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> bool:
    return bool(
        await pool.fetchval(
            f'SELECT metadata ? $2 FROM "{schema}".jobs WHERE id = $1',
            flow_id,
            WF_ON_TERMINAL_PENDING_KEY,
        )
    )


async def _hook_jobs(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> list[asyncpg.Record]:
    """The run's materialized run-level hook consumer rows."""
    return await pool.fetch(
        f"SELECT id, status::text AS status, attempt, queue, actor, metadata "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
        flow_id,
        RUN_TERMINAL_EFFECT_STEP_KEY,
    )


def _doc(raw: object) -> dict[str, Any]:
    """One JSONB column or value, decoded for a connection with no JSONB codec."""
    if isinstance(raw, asyncpg.Record | dict):
        decoded = dict(raw)
    elif isinstance(raw, str):
        decoded = json.loads(raw)
    else:
        decoded = raw
    assert isinstance(decoded, dict), decoded
    return cast("dict[str, Any]", decoded)


async def _delivered_event(
    probe: Probe, fleet_: Fleet, flow_id: JobId, *, epoch: int | None = None
) -> dict[str, Any]:
    """Wait for the run's hook to be executed by a fleet worker; return its event.

    The ledger line's own ``pid`` is asserted to belong to a worker process, so
    "the fleet executed it" is evidence rather than an assumption about which
    process ran the body.
    """

    def _ready(entries: list[dict[str, Any]]) -> bool:
        return (
            len(
                [
                    entry
                    for entry in _of(entries, "hook_delivered", flow=flow_id)
                    if epoch is None or entry.get("epoch") == epoch
                ]
            )
            >= 1
        )

    description = f"the run-level hook of {flow_id} epoch {epoch} was executed"
    entries = await _wait_ledger(probe, _ready, description=description, fleet_=fleet_)
    deliveries = [
        entry
        for entry in _of(entries, "hook_delivered", flow=flow_id)
        if epoch is None or entry.get("epoch") == epoch
    ]
    assert len(deliveries) == 1, f"the hook was delivered {len(deliveries)} times: {deliveries}"
    delivery = deliveries[0]
    assert delivery["pid"] in fleet_.pids, (
        f"the hook body ran outside the fleet (pid {delivery['pid']}, workers {fleet_.pids})"
    )
    return cast("dict[str, Any]", delivery["terminal_event"])


async def _assert_single_hook_settlement(
    probe: Probe,
    pool: asyncpg.Pool,
    schema: str,
    flow_id: JobId,
    *,
    fleet_: Fleet,
) -> dict[str, Any]:
    """The intent/job/delivery triple an epoch-1 terminal outcome owns, once."""
    event = await _delivered_event(probe, fleet_, flow_id)
    intents = await _run_level_intents(pool, schema, flow_id)
    assert len(intents) == 1, f"exactly one intent per (flow_id, run_epoch): {intents}"
    intent = intents[0]
    assert intent["delivered"] is True, "the intent materialized a job, so it was delivered"
    bindings = _doc(intent["bindings"])
    assert bindings["wf_effect_key"] == run_terminal_effect_key(flow_id=flow_id, run_epoch=1)
    assert bindings["actor"] == probe.hook_actor

    jobs = await _hook_jobs(pool, schema, flow_id)
    assert len(jobs) == 1, f"exactly one hook job per (flow_id, run_epoch): {jobs}"
    jobs = await _wait_hook_job_done(pool, schema, flow_id, fleet_=fleet_)
    assert jobs[0]["status"] == "succeeded", f"the hook job did not finish cleanly: {dict(jobs[0])}"
    assert jobs[0]["queue"] == probe_module.QUEUE
    assert _doc(jobs[0]["metadata"])["wf_after_terminal_effect"] is True
    assert not await _hook_pending(pool, schema, flow_id), (
        "settlement strips the pending marker in the same statement as the intent"
    )
    return event


async def _wait_hook_job_done(
    pool: asyncpg.Pool, schema: str, flow_id: JobId, *, fleet_: Fleet
) -> list[asyncpg.Record]:
    """Wait for the run's single hook job to reach its clean terminal state."""

    async def _hook_finished() -> bool:
        current = await _hook_jobs(pool, schema, flow_id)
        return len(current) == 1 and current[0]["status"] == "succeeded"

    await _wait(
        _hook_finished,
        description=f"run {flow_id}'s hook job finished cleanly",
        fleet_=fleet_,
    )
    return await _hook_jobs(pool, schema, flow_id)


def _instant(value: object) -> datetime:
    """One event timestamp (the model's JSON dump) as an aware instant."""
    assert isinstance(value, str), value
    return datetime.fromisoformat(value)


def _assert_event_identity(
    event: dict[str, Any],
    *,
    root: asyncpg.Record,
    flow_name: str,
    outcome: str,
    terminal_node_key: str | None,
    failed_node_key: str | None,
    run_epoch: int = 1,
) -> None:
    """The event's exact terminal facts, read against the run's own root row."""
    assert event["flow_id"] == str(root["id"])
    assert event["flow_name"] == flow_name
    assert event["run_key"] == root["idempotency_key"]
    assert event["identity_key"] == root["identity_key"]
    assert event["outcome"] == outcome
    assert event["run_epoch"] == run_epoch
    assert event["trace_id"] == root["trace_id"]
    assert event["terminal_node_key"] == terminal_node_key
    assert event["failed_node_key"] == failed_node_key
    assert _instant(event["started_at"]).timestamp() == root["created_at"].timestamp()
    assert _instant(event["finished_at"]).timestamp() == root["finished_at"].timestamp()
    error = event["error"]
    if root["error_class"] is None:
        assert error is None, f"a clean run's event carries no error: {error}"
    else:
        assert isinstance(error, dict) and error["error_class"] == root["error_class"], (
            f"the event's error does not carry the root's terminal cause: {error} / {dict(root)}"
        )
        assert error["error_message"] == (root["error_message"] or ""), (
            f"the event's error message does not carry the root's terminal cause: "
            f"{error} / {dict(root)}"
        )


async def _wait_body(probe: Probe, flow_id: JobId, key: str, *, fleet_: Fleet) -> None:
    await _wait_ledger(
        probe,
        lambda entries: bool(_of(entries, "gated", flow=flow_id, key=key)),
        description=f"run {flow_id}'s body {key!r} is mid-execution",
        fleet_=fleet_,
    )


# ── every terminal outcome settles exactly one hook ─────────────────────
#
# One test per outcome the engine can reach, each on a real fleet: the run's
# own door produces the verdict, the leader's backstop or the door's own eager
# seat settles it, a real worker executes the hook, and the event the body
# received is compared field by field against the run's terminal row.


async def test_a_clean_run_settles_its_hook_once_with_the_runs_own_identity(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The happy path: one intent, one hook job, one delivery, exact identity.

    The run carries an explicit ``run_key`` and an ``identity_key`` so the
    event's identity fields are asserted against values the producer chose, not
    against whatever the row happened to hold.
    """
    run_key = f"acceptance-{new_uuid().hex[:12]}"
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("clean")
        claim = await _create_run(
            wf_pool,
            wf_schema,
            probe.compiled("succeed"),
            run_key=run_key,
            identity_key="acct-7",
        )
        # The trace a traced producer's create would have stamped: the harness
        # has no OTel context of its own, so the column is set while the run is
        # still live and the event's copy of it is what gets asserted.
        await wf_pool.execute(
            f'UPDATE "{wf_schema}".jobs SET trace_id = $2 WHERE id = $1',
            claim.flow_id,
            "acceptance-trace",
        )
        await _wait_body(probe, claim.flow_id, "leaf", fleet_=running)
        assert await _intents(wf_pool, wf_schema, claim.flow_id) == [], (
            "a live body is ordinary work: the hook must not settle yet"
        )
        probe.release(claim.flow_id, "leaf")
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "succeeded", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    assert event["run_key"] == run_key
    assert event["identity_key"] == "acct-7"
    assert event["trace_id"] == "acceptance-trace"
    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["succeed"],
        outcome="succeeded",
        terminal_node_key="leaf",
        failed_node_key=None,
    )


async def test_a_typed_exit_settles_the_run_it_short_circuited(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``Exit`` completes the run early; the event names the exit node, and the
    skipped downstream node never ran."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("exit")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("exit_early"))
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "succeeded", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    assert not _of(_events(probe), "body_ran", flow=claim.flow_id, key="after"), (
        "the exited run's downstream node ran: the Exit did not short-circuit it"
    )
    # The skip is a terminal SUCCEEDED record (the engine never lies about the
    # nodes that did not get to run), so the newest terminal member is the
    # skipped downstream node while the exit node itself is named by the run's
    # result. The failed-node field stays empty.
    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["exit_early"],
        outcome="succeeded",
        terminal_node_key="after",
        failed_node_key=None,
    )


async def test_a_node_retry_exhaustion_settles_a_failed_run_event(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("node-exhaustion")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("node_exhaustion"))
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "failed", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    assert root["error_class"] == "UnabsorbedNodeFailure"
    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["node_exhaustion"],
        outcome="failed",
        terminal_node_key="boom",
        failed_node_key="boom",
    )


async def test_a_loop_exhaustion_settles_a_failed_run_event(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("loop-exhaustion")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("loop_exhaustion"))
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "failed", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["loop_exhaustion"],
        outcome="failed",
        terminal_node_key="spin",
        failed_node_key="spin",
    )


async def test_a_worker_crash_reclaim_exhaustion_settles_a_failed_run_event(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A killed worker's body is reclaimed and, with its budget spent, crashes
    the node — and that crash terminal is what the run settles on."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        victim = running.start("crash-victim")
        survivor = running.start("crash-survivor")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("crash_reclaim"))
        entries = await _wait_ledger(
            probe,
            lambda entries: bool(_of(entries, "gated", flow=claim.flow_id, key="stuck")),
            description="the run's body is mid-execution under a live lease",
            fleet_=running,
        )
        holder_pid = _of(entries, "gated", flow=claim.flow_id, key="stuck")[0]["pid"]
        killed = victim if holder_pid == victim.proc.pid else survivor
        assert holder_pid in {victim.proc.pid, survivor.proc.pid}
        assert await killed.kill() != 0  # SIGKILL: no hand-back, no clean exit

        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "failed", fleet_=running)
        node = await _node(wf_pool, wf_schema, claim.flow_id, "stuck")
        assert node is not None
        assert node["status"] == "crashed", (
            f"the interrupted body's row did not take the reclaim's crash terminal: {dict(node)}"
        )
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["crash_reclaim"],
        outcome="failed",
        terminal_node_key="stuck",
        failed_node_key="stuck",
    )


async def test_an_operator_cancel_settles_a_cancelled_run_event(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("cancel")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("operator_cancel"))
        await _wait_ledger(
            probe,
            lambda entries: bool(_of(entries, "parked", flow=claim.flow_id, key="park")),
            description="the run's body is running and waiting for the cancel",
            fleet_=running,
        )
        assert (
            await cancel_workflow_run(
                wf_pool,
                schema=wf_schema,
                flow_id=claim.flow_id,
                reason="acceptance: operator cancel",
                principal="pytest",
            )
            >= 1
        )
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "cancelled", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["operator_cancel"],
        outcome="cancelled",
        terminal_node_key="park",
        failed_node_key=None,
    )


async def test_a_nodeless_root_reap_settles_a_failed_run_event(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Fault-injected debris: the create's own root with its node rows removed.

    That is the orphan shape a statement-order regression would commit, and the
    leader's reap arm is its only owner. The run is created before any worker
    starts, so nothing can claim the nodes the test is about to remove.
    """
    claim = await _create_run(wf_pool, wf_schema, probe.compiled("succeed"))
    await wf_pool.execute(
        f'DELETE FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
        claim.flow_id,
    )
    await wf_pool.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET created_at = clock_timestamp() - interval '1 hour' WHERE id = $1",
        claim.flow_id,
    )

    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("reap")
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "failed", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    assert root["error_class"] == "NodelessRunReaped"
    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["succeed"],
        outcome="failed",
        terminal_node_key=None,
        failed_node_key=None,
    )


# ── quiescence: a paused peer body withholds settlement ─────────────────


async def _wait_node_terminal(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: JobId,
    key: str,
    status: str,
    *,
    fleet_: Fleet,
) -> asyncpg.Record:
    async def _reached() -> bool:
        row = await _node(pool, schema, flow_id, key)
        return row is not None and row["status"] == status

    await _wait(
        _reached,
        description=f"run {flow_id}'s node {key!r} reached {status!r}",
        fleet_=fleet_,
    )
    row = await _node(pool, schema, flow_id, key)
    assert row is not None
    return row


async def _assert_withheld_while_peer_runs(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> None:
    """No settlement while a real peer body is still mid-execution."""
    assert await _hook_pending(pool, schema, flow_id), (
        "the settlement marker is still set: the hook has not settled"
    )
    assert await _intents(pool, schema, flow_id) == []
    # The leader's backstop is the door that COULD have settled a run its own
    # door missed. Driving it here proves the withholding is the settlement
    # gate's, not an artefact of no sweep having run.
    assert await settle_terminal_hooks(pool, render_workflow_sql(schema)) == 0, (
        "the backstop settled a run whose peer body is still running"
    )
    assert await _intents(pool, schema, flow_id) == []
    peer = await _node(pool, schema, flow_id, "peer")
    assert peer is not None and peer["status"] == "running", (
        f"the paused peer is not the live work withholding settlement: {peer and dict(peer)}"
    )


async def test_a_fail_closed_exhaustion_waits_for_the_paused_peer_body(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """One node exhausts, its peer is mid-body: nothing settles until the peer
    unwinds and commits, then exactly one settlement."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("quiesce-exhaustion")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("gated_peer_exhaustion"))
        await _wait_body(probe, claim.flow_id, "peer", fleet_=running)
        await _wait_node_terminal(
            wf_pool, wf_schema, claim.flow_id, "boom", "failed", fleet_=running
        )

        await _assert_withheld_while_peer_runs(wf_pool, wf_schema, claim.flow_id)

        probe.release(claim.flow_id, "peer")
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "failed", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    entries = _events(probe)
    peer_end = _of(entries, "body_ended", flow=claim.flow_id, key="peer")
    assert peer_end, "the released peer body never finished"
    assert _of(entries, "hook_delivered", flow=claim.flow_id)[0]["t"] >= peer_end[0]["t"], (
        "the run settled before its peer body committed"
    )
    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["gated_peer_exhaustion"],
        outcome="failed",
        # The exhausted node is the failure the run reports; the peer that
        # unwound afterwards is the newest terminal member.
        terminal_node_key="peer",
        failed_node_key="boom",
    )


async def test_a_loop_exhaustion_waits_for_the_paused_peer_body(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The loop-exhaustion door withholds the same way: the run's verdict is
    withheld while any ordinary peer can still work."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("quiesce-loop")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("gated_peer_loop"))
        await _wait_body(probe, claim.flow_id, "peer", fleet_=running)
        await _wait_node_terminal(
            wf_pool, wf_schema, claim.flow_id, "spin", "failed", fleet_=running
        )

        await _assert_withheld_while_peer_runs(wf_pool, wf_schema, claim.flow_id)

        probe.release(claim.flow_id, "peer")
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "failed", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["gated_peer_loop"],
        outcome="failed",
        terminal_node_key="peer",
        failed_node_key="spin",
    )


# ── run incarnations: a reopen settles the epoch it leaves ───────────────


async def _wait_root_epoch(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: JobId,
    *,
    status: str,
    epoch: int,
    fleet_: Fleet,
) -> asyncpg.Record:
    async def _reached() -> bool:
        row = await _root(pool, schema, flow_id)
        return str(row["status"]) == status and int(row["run_epoch"]) == epoch

    await _wait(
        _reached,
        description=f"run {flow_id} is {status!r} in epoch {epoch}",
        fleet_=fleet_,
    )
    return await _root(pool, schema, flow_id)


async def _obligation_rows(pool: asyncpg.Pool, schema: str, flow_id: JobId) -> list[asyncpg.Record]:
    """The run's post-terminal obligation rows (terminal effects, escalations)."""
    return await pool.fetch(
        f'SELECT id, step_key, status::text AS status, attempt, metadata FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 "
        "  AND (metadata ? 'wf_after_terminal_effect' OR step_key = $2) "
        "ORDER BY id",
        flow_id,
        WF_LOOP_ESCALATION_STEP_KEY,
    )


def _effect_epoch(row: asyncpg.Record) -> int | None:
    key = _doc(row["metadata"]).get("wf_effect_key")
    if not isinstance(key, str):
        return None
    return int(key.split(":")[1])


async def _obligation_failed(pool: asyncpg.Pool, schema: str, flow_id: JobId, key: str) -> bool:
    rows = [row for row in await _obligation_rows(pool, schema, flow_id) if row["step_key"] == key]
    return bool(rows) and all(row["status"] == "failed" for row in rows)


async def _wait_obligation_live(
    probe: Probe, pool: asyncpg.Pool, schema: str, flow_id: JobId, *, key: str, fleet_: Fleet
) -> asyncpg.Record:
    """Wait for a post-terminal obligation row of *key* to be mid-execution."""
    await _wait_ledger(
        probe,
        lambda entries: bool(_of(entries, "obligation_parked", flow=flow_id, key=key)),
        description=f"run {flow_id}'s obligation {key!r} is mid-execution",
        fleet_=fleet_,
    )

    async def _live() -> bool:
        rows = [
            row for row in await _obligation_rows(pool, schema, flow_id) if row["step_key"] == key
        ]
        return bool(rows) and rows[0]["status"] == "running"

    await _wait(_live, description=f"obligation {key!r} holds a live claim", fleet_=fleet_)
    rows = [row for row in await _obligation_rows(pool, schema, flow_id) if row["step_key"] == key]
    assert rows
    return rows[0]


async def test_a_reopen_settles_the_unsettled_epoch_before_advancing_it(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A terminal root whose hook never settled earns its intent in the reopen's
    own transaction, before ``run_epoch`` advances — and each incarnation then
    owns a distinct intent, job and delivery."""
    # Fault-injected state: a terminal epoch whose hook the eager seat never
    # settled — the marker set on a terminal root with no intent — so the reopen
    # is the only door that can settle epoch 1. The run is created (and
    # terminalised) before any worker exists, so nothing claims its graph.
    claim = await _create_run(wf_pool, wf_schema, probe.compiled("reopen_hold"))
    await _seed_terminal_unsettled(
        wf_pool, wf_schema, claim.flow_id, status="failed", node_status="failed"
    )
    assert await _hook_pending(wf_pool, wf_schema, claim.flow_id)
    assert await _intents(wf_pool, wf_schema, claim.flow_id) == []

    # No fleet is running yet: the leader's backstop cannot settle epoch 1 on
    # the reopen's behalf. The committed epoch-2 root and durable epoch-1 intent
    # are therefore both the retry transaction's own observable result.
    assert (
        await retry_workflow_node(
            wf_pool,
            schema=wf_schema,
            flow_id=claim.flow_id,
            node_key="boom",
            reason="acceptance: reopen after a settlement miss",
            principal="pytest",
        )
        == 1
    )
    root = await _root(wf_pool, wf_schema, claim.flow_id)
    assert (str(root["status"]), int(root["run_epoch"])) == ("running", 2)
    epoch_one = [
        intent
        for intent in await _run_level_intents(wf_pool, wf_schema, claim.flow_id)
        if _doc(intent["bindings"])["wf_effect_key"]
        == run_terminal_effect_key(flow_id=claim.flow_id, run_epoch=1)
    ]
    assert len(epoch_one) == 1, (
        "the reopen advanced run_epoch without settling the epoch it left: "
        f"intents {await _run_level_intents(wf_pool, wf_schema, claim.flow_id)}"
    )
    assert epoch_one[0]["delivered"] is True

    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("reopen-order")
        await _wait_hook_materialized(wf_pool, wf_schema, claim.flow_id, fleet_=running)
        probe.release(claim.flow_id, "boom")
        root = await _wait_root_epoch(
            wf_pool, wf_schema, claim.flow_id, status="succeeded", epoch=2, fleet_=running
        )
        epoch_two_event = await _delivered_event(probe, running, claim.flow_id, epoch=2)
        intents = await _run_level_intents(wf_pool, wf_schema, claim.flow_id)
        assert [_doc(intent["bindings"])["wf_effect_key"] for intent in intents] == [
            run_terminal_effect_key(flow_id=claim.flow_id, run_epoch=1),
            run_terminal_effect_key(flow_id=claim.flow_id, run_epoch=2),
        ], "the incarnations do not own distinct intents"
        assert len(await _hook_jobs(wf_pool, wf_schema, claim.flow_id)) == 2

    assert epoch_two_event["run_epoch"] == 2
    assert epoch_two_event["outcome"] == "succeeded"
    assert epoch_two_event["terminal_node_key"] == "boom"
    assert epoch_two_event["failed_node_key"] is None
    assert _instant(epoch_two_event["finished_at"]).timestamp() == root["finished_at"].timestamp()


async def _seed_terminal_unsettled(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: JobId,
    *,
    status: str,
    node_status: str | None = None,
) -> None:
    """Fault injection: a terminal root whose hook was never settled.

    The create stamped the settlement marker; the rows are terminalised here
    with no intent written, so the run is exactly the shape a settlement that
    never ran leaves behind (and the shape the backstop exists to recover). No
    production door leaves a run here — settlement commits with the terminal
    write — which is why it is injected rather than produced.
    """
    await pool.execute(
        f'UPDATE "{schema}".jobs SET status = $2::"{schema}".job_status, '
        "error_class = CASE WHEN $2 = 'failed' THEN 'UnabsorbedNodeFailure' END, "
        "error_message = CASE WHEN $2 = 'failed' THEN '' END, "
        "finished_at = clock_timestamp() WHERE id = $1",
        flow_id,
        status,
    )
    await pool.execute(
        f'UPDATE "{schema}".jobs SET status = $2::"{schema}".job_status, '
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__'",
        flow_id,
        node_status or status,
    )


async def test_reopening_ignores_a_live_prior_epoch_terminal_effect(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Epoch 1's terminal-effect leaf is still mid-body when epoch 2 settles: a
    post-terminal obligation belongs to the run that ended and can never poison
    the next incarnation."""
    obligation_key = f"work{TERMINAL_EFFECT_SUFFIX}"
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("reopen-effect")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("effect_obligation"))
        await _wait_root_epoch(
            wf_pool, wf_schema, claim.flow_id, status="failed", epoch=1, fleet_=running
        )
        await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )
        epoch_one_obligation = await _wait_obligation_live(
            probe, wf_pool, wf_schema, claim.flow_id, key=obligation_key, fleet_=running
        )
        assert _effect_epoch(epoch_one_obligation) == 1

        assert (
            await retry_workflow_node(
                wf_pool,
                schema=wf_schema,
                flow_id=claim.flow_id,
                node_key="work",
                reason="acceptance: reopen past a live obligation",
                principal="pytest",
            )
            == 1
        )
        root = await _wait_root_epoch(
            wf_pool, wf_schema, claim.flow_id, status="failed", epoch=2, fleet_=running
        )
        epoch_two_event = await _delivered_event(probe, running, claim.flow_id, epoch=2)

        obligations = await _obligation_rows(wf_pool, wf_schema, claim.flow_id)
        still_live = [
            row
            for row in obligations
            if row["step_key"] == obligation_key and _effect_epoch(row) == 1
        ]
        assert still_live and still_live[0]["status"] == "running", (
            "epoch 1's effect leaf was not live when epoch 2 settled: "
            f"{[dict(row) for row in obligations]}"
        )
        assert await _hook_pending(wf_pool, wf_schema, claim.flow_id) is False, (
            "epoch 2's hook was withheld"
        )
        assert len(await _run_level_intents(wf_pool, wf_schema, claim.flow_id)) == 2

    assert epoch_two_event["run_epoch"] == 2
    assert epoch_two_event["outcome"] == "failed"
    assert _instant(epoch_two_event["finished_at"]).timestamp() == root["finished_at"].timestamp()


async def test_reopening_ignores_a_live_prior_epoch_loop_escalation(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Same claim for the loop's escalation row: it is the ended run's own
    obligation, so the next incarnation settles past it."""
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("reopen-escalation")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("loop_escalation"))
        await _wait_root_epoch(
            wf_pool, wf_schema, claim.flow_id, status="failed", epoch=1, fleet_=running
        )
        await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )
        await _wait_obligation_live(
            probe,
            wf_pool,
            wf_schema,
            claim.flow_id,
            key=WF_LOOP_ESCALATION_STEP_KEY,
            fleet_=running,
        )

        assert (
            await retry_workflow_node(
                wf_pool,
                schema=wf_schema,
                flow_id=claim.flow_id,
                node_key="spin",
                reason="acceptance: reopen past a live escalation row",
                principal="pytest",
            )
            == 1
        )
        await _wait_root_epoch(
            wf_pool, wf_schema, claim.flow_id, status="failed", epoch=2, fleet_=running
        )
        epoch_two_event = await _delivered_event(probe, running, claim.flow_id, epoch=2)

        escalations = [
            row
            for row in await _obligation_rows(wf_pool, wf_schema, claim.flow_id)
            if row["step_key"] == WF_LOOP_ESCALATION_STEP_KEY
        ]
        assert escalations, "the run enqueued no escalation at all"
        assert escalations[0]["status"] == "running", (
            "the escalation row was not live when epoch 2 settled: "
            f"{[dict(row) for row in escalations]}"
        )
        assert await _hook_pending(wf_pool, wf_schema, claim.flow_id) is False

    assert epoch_two_event["run_epoch"] == 2
    assert epoch_two_event["outcome"] == "failed"


async def test_retrying_an_obligation_leaf_never_reopens_the_run(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A post-terminal obligation's own retry belongs to the ended run: it
    re-arms alone, leaving the root and its epoch exactly as they were."""
    obligation_key = f"work{TERMINAL_EFFECT_SUFFIX}"
    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("obligation-retry")
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("effect_obligation"))
        await _wait_root_epoch(
            wf_pool, wf_schema, claim.flow_id, status="failed", epoch=1, fleet_=running
        )
        await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )
        obligation = await _wait_obligation_live(
            probe, wf_pool, wf_schema, claim.flow_id, key=obligation_key, fleet_=running
        )
        # Release the obligation: its own bounded attempt fails, so the leaf is
        # a failed post-terminal obligation and nothing else moves.
        probe.release(claim.flow_id, obligation_key)
        await _wait(
            lambda: _obligation_failed(wf_pool, wf_schema, claim.flow_id, obligation_key),
            description="the run's obligation leaf burned its own attempt",
            fleet_=running,
        )
        before = await _root(wf_pool, wf_schema, claim.flow_id)
        intents_before = len(await _intents(wf_pool, wf_schema, claim.flow_id))

        assert (
            await retry_workflow_node(
                wf_pool,
                schema=wf_schema,
                flow_id=claim.flow_id,
                node_key=obligation_key,
                reason="acceptance: retry one obligation leaf",
                principal="pytest",
            )
            == 1
        )
        after = await _root(wf_pool, wf_schema, claim.flow_id)

        # The re-armed leaf runs again under a fresh attempt.
        async def _rearmed_runs() -> bool:
            row = [
                r
                for r in await _obligation_rows(wf_pool, wf_schema, claim.flow_id)
                if str(r["id"]) == str(obligation["id"])
            ]
            return bool(row) and int(row[0]["attempt"]) >= 2

        await _wait(
            _rearmed_runs,
            description="the re-armed obligation leaf ran again",
            fleet_=running,
        )

    assert str(after["status"]) == "failed"
    assert int(after["run_epoch"]) == int(before["run_epoch"]) == 1
    assert after["finished_at"] == before["finished_at"], (
        "retrying an obligation leaf rewrote the ended run's terminal stamp"
    )
    assert len(await _intents(wf_pool, wf_schema, claim.flow_id)) == intents_before


# ── atomicity, backstop recovery, retention hold-back ───────────────────


async def _install_outbox_fault(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> None:
    """Fault injection: refuse ONE run's settlement write at the database.

    A trigger on ``wf_outbox`` that raises for this run's intent is the
    settlement statement's own write failing — the state a crash inside the
    terminalizing transaction leaves. The SQLSTATE is a serialization failure
    so the injection models the fault as the transient conflict it must be: the
    transaction rolls back and is retried, never crashing the process that
    retries it. It is installed on the test's schema only and drops away with it.
    """
    await conn.execute(
        f'CREATE OR REPLACE FUNCTION "{schema}".wf_acceptance_outbox_fault() '
        "RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        f"IF NEW.flow_id = '{flow_id}'::uuid THEN "
        "RAISE EXCEPTION 'injected settlement failure for run %', NEW.flow_id "
        "USING ERRCODE = '40001'; "
        "END IF; RETURN NEW; END $$"
    )
    await conn.execute(
        f'CREATE TRIGGER wf_acceptance_outbox_fault BEFORE INSERT ON "{schema}".wf_outbox '
        f'FOR EACH ROW EXECUTE FUNCTION "{schema}".wf_acceptance_outbox_fault()'
    )


async def _remove_outbox_fault(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP TRIGGER IF EXISTS wf_acceptance_outbox_fault ON "{schema}".wf_outbox')
    await conn.execute(f'DROP FUNCTION IF EXISTS "{schema}".wf_acceptance_outbox_fault()')


async def test_a_failure_inside_the_settlement_rolls_the_terminal_transaction_back(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The run's verdict and the intent are one transaction.

    The cancel of a resting run terminalises the root and settles its hook in
    one transaction. When the intent's write fails there, neither commits — no
    root verdict, no node verdict, no intent — and the retried cancel settles
    exactly once.
    """
    # The run is created before any worker exists, so it is resting: the cancel
    # has no live body to wait for and therefore settles eagerly.
    claim = await _create_run(wf_pool, wf_schema, probe.compiled("operator_cancel"))
    await _install_outbox_fault(wf_pool, wf_schema, claim.flow_id)
    with pytest.raises(asyncpg.PostgresError, match="injected settlement failure"):
        await cancel_workflow_run(
            wf_pool,
            schema=wf_schema,
            flow_id=claim.flow_id,
            reason="acceptance: cancel over a failing settlement",
            principal="pytest",
        )

    root = await _root(wf_pool, wf_schema, claim.flow_id)
    assert str(root["status"]) == "running", (
        f"the root's cancel verdict committed while its settlement write failed: {dict(root)}"
    )
    node = await _node(wf_pool, wf_schema, claim.flow_id, "park")
    assert node is not None
    assert node["status"] == "pending", (
        f"the cancel's node verdict committed although its transaction rolled back: {dict(node)}"
    )
    assert await _hook_pending(wf_pool, wf_schema, claim.flow_id), (
        "the settlement marker was stripped without an intent"
    )
    assert await _intents(wf_pool, wf_schema, claim.flow_id) == []
    assert await _hook_jobs(wf_pool, wf_schema, claim.flow_id) == []

    async with fleet(probe, module_pg_schema.pg_dsn) as running:
        running.start("settlement-fault")
        await _remove_outbox_fault(wf_pool, wf_schema)
        assert (
            await cancel_workflow_run(
                wf_pool,
                schema=wf_schema,
                flow_id=claim.flow_id,
                reason="acceptance: cancel once the settlement can commit",
                principal="pytest",
            )
            >= 1
        )
        root = await _wait_root(wf_pool, wf_schema, claim.flow_id, "cancelled", fleet_=running)
        event = await _assert_single_hook_settlement(
            probe, wf_pool, wf_schema, claim.flow_id, fleet_=running
        )

    _assert_event_identity(
        event,
        root=root,
        flow_name=probe.names["operator_cancel"],
        outcome="cancelled",
        terminal_node_key="park",
        failed_node_key=None,
    )


async def test_the_backstop_recovers_a_multi_batch_backlog_and_retention_holds_it(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A backlog of fault-injected unsettled terminal roots deeper than one
    backstop batch is settled by the leader's isolated drain, delivered by real
    workers, and held back from retention until then."""
    settlement_batch = 2
    runs = 5
    # Fault-injected state: five terminal roots whose hooks were never settled,
    # created and terminalised before any worker exists so nothing claims their
    # graphs. The backlog is deeper than one backstop batch, so the isolated
    # drain arm has to keep pulling.
    flows: list[JobId] = []
    for _ in range(runs):
        claim = await _create_run(wf_pool, wf_schema, probe.compiled("succeed"))
        flows.append(claim.flow_id)
        await _seed_terminal_unsettled(wf_pool, wf_schema, claim.flow_id, status="succeeded")
        assert await _hook_pending(wf_pool, wf_schema, claim.flow_id)
        assert await _intents(wf_pool, wf_schema, claim.flow_id) == []

    pruned = await _prune_all_terminal(wf_pool, wf_schema)
    assert pruned.archived >= runs, (
        "the prune did not reach the terminal rows at all, so its hold-back proves nothing"
    )
    survivors = await _roots_present(wf_pool, wf_schema, flows)
    assert set(survivors) == set(flows), (
        f"retention archived an unsettled run's evidence: survived {len(survivors)} of {len(flows)}"
    )

    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_EVENT_WRITER_BATCH_SIZE=str(settlement_batch),
    ) as running:
        running.start("backlog")
        # The real leader's `wf_terminal_hook_settle` arm drains the backlog one
        # bounded batch per pass, then the drain arm materializes the hook jobs.
        await _wait(
            lambda: _all_settled(wf_pool, wf_schema, flows),
            description="the leader's isolated backstop settled the whole backlog",
            fleet_=running,
        )
        for flow_id in flows:
            await _wait_hook_materialized(wf_pool, wf_schema, flow_id, fleet_=running)
            intents = await _run_level_intents(wf_pool, wf_schema, flow_id)
            assert len(intents) == 1

        # The real workers execute each recovered hook exactly once. The
        # event's node keys are read from the run's other rows, which the same
        # prune already archived (the hold-back owns the ROOT, not its history),
        # so this scenario asserts the run-level facts the hold-back preserves.
        for flow_id in flows:
            event = await _delivered_event(probe, running, flow_id, epoch=1)
            assert event["outcome"] == "succeeded"
            assert event["flow_id"] == str(flow_id)
            await _wait_hook_job_done(wf_pool, wf_schema, flow_id, fleet_=running)

        # Settlement releases the hold: the same prune now takes the roots.
        released = await _prune_all_terminal(wf_pool, wf_schema)
        assert released.archived >= runs
        assert await _roots_present(wf_pool, wf_schema, flows) == [], (
            "retention kept an already-settled run's root"
        )


async def _wait_hook_materialized(
    pool: asyncpg.Pool, schema: str, flow_id: JobId, *, fleet_: Fleet
) -> None:
    """Wait for the run's intent to materialize exactly one hook job."""

    async def _materialized() -> bool:
        intents = await _run_level_intents(pool, schema, flow_id)
        return (
            len(intents) == 1
            and intents[0]["delivered"] is True
            and len(await _hook_jobs(pool, schema, flow_id)) == 1
        )

    await _wait(
        _materialized,
        description=f"run {flow_id}'s hook job materialized from its intent",
        fleet_=fleet_,
    )


async def _prune_all_terminal(pool: asyncpg.Pool, schema: str) -> PruneResult:
    """The leader's own prune, run to completion with zero retention."""
    async with pool.acquire() as conn:
        return await prune_terminal_jobs(
            conn,
            retention_per_status={str(status): timedelta(0) for status in TERMINAL_STATUSES},
            archive_retention=timedelta(days=365),
            schema=schema,
        )


async def _roots_present(pool: asyncpg.Pool, schema: str, flows: Sequence[JobId]) -> list[JobId]:
    rows = await pool.fetch(
        f'SELECT id FROM "{schema}".jobs WHERE id = ANY($1::uuid[])', list(flows)
    )
    return [JobId(row["id"]) for row in rows]


async def _all_settled(pool: asyncpg.Pool, schema: str, flows: Sequence[JobId]) -> bool:
    for flow_id in flows:
        if await _hook_pending(pool, schema, flow_id):
            return False
    return True


# ── the combined producer-edge burst ────────────────────────────────────


async def test_the_combined_producer_edge_burst_admits_dedupes_and_settles_domain_once(
    probe: Probe,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """One workflow declaring all three producer edges, driven by concurrent
    real producers: the window dedupes, the cap bounds, and the hook's domain
    settlement completes once per incarnation under at-least-once delivery."""
    cap = probe_module.PRODUCER_MAX_ACTIVE_RUNS
    compiled = probe.compiled("producer_edges")
    async with fleet(
        probe,
        module_pg_schema.pg_dsn,
        TASKQ_PROBE_DOMAIN="1",
        TASKQ_PROBE_HOOK_CRASH="after_commit",
    ) as running:
        running.start("producer-edges")

        # Six producers of ONE entity inside the declared window: one run, five
        # deduped replays — all of them the same run.
        window_burst = await asyncio.gather(
            *(_create_run(wf_pool, wf_schema, compiled, identity_key="acct-1") for _ in range(6))
        )
        created = [claim for claim in window_burst if claim.created]
        assert len(created) == 1, f"the window created {len(created)} runs"
        assert len({claim.flow_id for claim in window_burst}) == 1, (
            "a deduped replay returned a different run"
        )
        assert {claim.dedup_reason for claim in window_burst if not claim.created} == {"unique_for"}
        first = created[0].flow_id
        await _wait_body(probe, first, "hold", fleet_=running)

        # The cap has one free seat. Six fresh entities contend for it at once:
        # exactly one is admitted, the rest are refused as backpressure.
        cap_burst = await asyncio.gather(
            *(
                _create_run(wf_pool, wf_schema, compiled, identity_key=f"acct-{index}")
                for index in range(2, 8)
            ),
            return_exceptions=True,
        )
        admitted = [result for result in cap_burst if isinstance(result, RunClaim)]
        refused = [result for result in cap_burst if isinstance(result, MaxActiveRunsExceededError)]
        other = [
            result
            for result in cap_burst
            if not isinstance(result, RunClaim | MaxActiveRunsExceededError)
        ]
        assert not other, f"the cap refusal surfaced as something else: {other}"
        assert len(admitted) == 1 and len(refused) == 5, (
            f"admission let {len(admitted)} fresh runs in and refused {len(refused)}"
        )
        assert {result.max_active_runs for result in refused} == {cap}
        assert {result.active_runs for result in refused} == {cap}
        second = admitted[0].flow_id
        await _wait_body(probe, second, "hold", fleet_=running)

        active_roots = await wf_pool.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "
            "AND status IN ('pending', 'scheduled', 'running')"
        )
        assert active_roots == cap, (
            f"the workflow holds {active_roots} active runs against a cap of {cap}"
        )

        # Release both admitted runs. Every hook body crashes AFTER its own
        # domain transaction commits, so each incarnation is delivered twice and
        # must still settle its domain state exactly once.
        probe.release(first, "hold")
        probe.release(second, "hold")
        for flow_id in (first, second):
            root = await _wait_root(wf_pool, wf_schema, flow_id, "succeeded", fleet_=running)
            await _wait_hook_job_done(wf_pool, wf_schema, flow_id, fleet_=running)
            intents = await _run_level_intents(wf_pool, wf_schema, flow_id)
            assert len(intents) == 1
            assert intents[0]["delivered"] is True
            assert str(root["status"]) == "succeeded"

        # A third, fresh run is admitted only after a seat frees: the cap is a
        # bound on concurrent runs, not a lifetime quota.
        third = await _create_run(wf_pool, wf_schema, compiled, identity_key="acct-late")
        assert third.created, "a freed seat did not admit the next run"
        probe.release(third.flow_id, "hold")
        await _wait_root(wf_pool, wf_schema, third.flow_id, "succeeded", fleet_=running)
        await _wait_hook_job_done(wf_pool, wf_schema, third.flow_id, fleet_=running)

    # The domain settlement: one row per run incarnation, one increment per row,
    # whatever the at-least-once delivery did.
    domain_rows = await wf_pool.fetch(
        f'SELECT flow_id, run_epoch, outcome FROM "{wf_schema}".wf_acceptance_domain '
        "ORDER BY flow_id, run_epoch"
    )
    assert sorted(
        (str(row["flow_id"]), row["run_epoch"], row["outcome"]) for row in domain_rows
    ) == sorted((str(flow_id), 1, "succeeded") for flow_id in (first, second, third.flow_id)), (
        f"the domain settlement did not land exactly once per incarnation: {domain_rows}"
    )
    settled = await wf_pool.fetchval(
        f'SELECT settled FROM "{wf_schema}".wf_acceptance_domain_state WHERE name = $1',
        probe.names["producer_edges"],
    )
    assert settled == 3, f"the domain effect ran {settled} times for three incarnations"

    entries = _events(probe)
    for flow_id in (first, second, third.flow_id):
        deliveries = [
            entry
            for entry in _of(entries, "hook_delivered", flow=flow_id)
            if entry.get("epoch") == 1
        ]
        verdicts = [entry["verdict"] for entry in _of(entries, "hook_domain", flow=flow_id)]
        assert len(deliveries) == 2, (
            f"run {flow_id}'s hook was delivered {len(deliveries)} times, not the "
            "two the injected post-commit crash forces"
        )
        assert verdicts == ["settled", "duplicate"], (
            f"run {flow_id}'s redelivery re-settled its domain state: {verdicts}"
        )
