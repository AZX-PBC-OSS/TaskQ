"""The non-workflow cohort across the modules both cohorts run through.

The change edits four modules *both* cohorts run through, and the workflow
tests all take the new branch, so the vanilla side has to be pinned from its
own end. Two properties, one from each side of the same predicate:

1. The operator cancel RECORD the widened poll now projects never reaches a
   vanilla attempt's live context — not even when the vanilla row's free-form
   metadata carries the very same key. ``workflow_claim`` routes the terminal,
   while ``operator_record_claim`` is the narrower metadata gate opened only
   after the execution door proves a real node (``backend/_sql.py``'s comment
   claims vanilla "reason and principal stay NULL by contract"). Both are
   pinned at their consumers, including the dispatch's pre-classification
   window. The workflow end is asserted in the same pair so the gate cannot
   pass by never firing at all.

2. ``WORKFLOW_NODE_ROW_SQL`` keeps every vanilla row inside the generic
   recovery owners. A vanilla ``running`` row carrying a user ``flow_id`` in
   metadata — the shape the predicate's own comment admits ("Vanilla jobs may
   carry a user ``flow_id``/fairness cohort with NULL step_key") — is still
   admitted by the isolate selection and still terminalised ``cancelled`` by
   Sweep 1, while a cancel-marked workflow NODE is declined by both. A
   predicate that over-matched would silently strip vanilla rows of immediate
   isolate recovery (the arm that exists because "this worker is going away
   now and there is no lock-holder left"), and no workflow test would notice.

3. The same two statements still run against the third supported schema state:
   the mid-round window the migration split creates (workflow COLUMNS applied,
   workflow TABLES pending — ``tests/test_wf_pre_workflow_tolerance_pins.py``).
   The new predicate is the first reference to a workflow-round column in
   either statement, so this probe executes both of them there.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

# ruff: noqa: S608  # Why: the only interpolation is the module fixture's schema identifier (validated upstream); every caller-controlled value is $N-bound.
import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import JobRow
from taskq.backend._sweeps import _SWEEP_1_SQL
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.constants import (
    DEFAULT_CLAIM_LEASE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_MAX_RETRY_BACKOFF,
)
from taskq.context import CancelOrigin, JobContext
from taskq.migrate import apply_pending
from taskq.obs import bind_job_context
from taskq.settings import WorkerSettings
from taskq.testing.actor import FakeBackend
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker import run as worker_run
from taskq.worker.cancel import make_cancel_controller
from taskq.worker.deps import WorkerDeps
from taskq.worker.heartbeat import (
    _SELECT_RUNNING_JOBS_SQL_TEMPLATE,  # pyright: ignore[reportPrivateUsage]  # Why: the probe executes the rendered isolate selection to prove the vanilla cohort is still admitted by it.
)
from taskq.workflows import _worker_execution as seam
from tests._cancel_ctx import PollRow
from tests.conftest import _FakePool

_FAKE_DSN = "postgresql://fake:fake@fake:5432/fake"


# ── The record gate: which cohort consumes the polled operator record ──


class _StubPayload(BaseModel):
    pass


#: The poll projection's row (shared with the other cancel-watch suites).
_PollRow = PollRow


class _Recorder:
    def __init__(self) -> None:
        self.rows: list[_PollRow] = []
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []

    async def fetch(self, sql: str, *args: object) -> list[_PollRow]:
        return list(self.rows)

    async def execute(self, sql: str, *args: object) -> str:
        self.execute_calls.append((sql, args))
        return "UPDATE 0"


def _make_ctx() -> JobContext[BaseModel]:
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    return JobContext(
        job_id=new_uuid(),
        actor="test",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=new_uuid(),
        payload=_StubPayload(),
        jobs=SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=None,
            backend=backend,
        ),
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=new_uuid(),
            actor="test",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )


async def _drain_one_poll(*, workflow_claim: bool) -> tuple[JobContext[BaseModel], object]:
    """Drive one phase-1 tick over a row carrying an operator record."""
    job_id = new_job_id()
    worker_id = new_uuid()
    ws = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": _FAKE_DSN,
            "TASKQ_CANCELLATION_GRACE_PERIOD": "30",
            "TASKQ_CLEANUP_GRACE_PERIOD": "10",
        }
    )
    ctx = _make_ctx()
    task = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    deps = WorkerDeps(  # type: ignore[call-arg]
        settings=ws,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )
    await deps.active_jobs.register(job_id, task, ctx, workflow_claim=workflow_claim)

    recorder = _Recorder()
    recorder.rows = [
        _PollRow(
            id=job_id,
            cancel_phase=1,
            cancel_reason="operator said so",
            cancel_principal="actor:alice",
        )
    ]
    controller = make_cancel_controller(deps, worker_id, FakeBackend())  # type: ignore[arg-type]
    try:
        await controller.run_in_tx(recorder)  # type: ignore[arg-type]
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    active = deps.active_jobs.get(job_id)
    assert active is not None
    return ctx, active


@pytest.mark.asyncio
async def test_a_vanilla_attempt_never_consumes_the_operator_record() -> None:
    """A vanilla entry's context stays reason/principal-free whatever its row's
    free-form metadata carries — the documented vanilla contract."""
    ctx, active = await _drain_one_poll(workflow_claim=False)

    assert active.workflow_claim is False  # type: ignore[attr-defined]
    assert ctx.cancel_event.is_set(), "the vanilla ladder arm must still fire"
    assert active.cancel_origin is CancelOrigin.OPERATOR  # type: ignore[attr-defined]
    assert ctx.cancel_reason is None, (
        "a vanilla attempt read the workflow cancel record off its row: the "
        "workflow_claim gate no longer holds, so caller-supplied metadata text "
        "reaches a vanilla live context"
    )
    assert ctx.cancel_principal is None


@pytest.mark.asyncio
async def test_a_workflow_claim_does_consume_the_operator_record() -> None:
    """The twin: the gate's open side. Without this the pin above would pass
    against a stamp that never runs for anyone."""
    ctx, active = await _drain_one_poll(workflow_claim=True)

    assert active.workflow_claim is True  # type: ignore[attr-defined]
    assert ctx.cancel_reason == "operator said so"
    assert ctx.cancel_principal == "actor:alice"


@pytest.mark.asyncio
async def test_a_vanilla_flow_id_does_not_consume_the_record_before_classification() -> None:
    """The dispatch candidate is not proof of a workflow node.

    A vanilla row may carry both a user ``flow_id`` and a same-named
    ``wf_cancel`` document. The dispatch registers before the execution door
    classifies the row, so the record gate must stay closed until that read
    proves a real node; otherwise caller metadata reaches a vanilla body.
    """
    job_id = new_job_id()
    worker_id = new_uuid()
    flow_id = str(new_uuid())
    ws = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": _FAKE_DSN,
            "TASKQ_CANCELLATION_GRACE_PERIOD": "30",
            "TASKQ_CLEANUP_GRACE_PERIOD": "10",
        }
    )
    deps = WorkerDeps(  # type: ignore[call-arg]
        settings=ws,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )
    job = JobRow(
        id=job_id,
        actor="vanilla",
        queue="default",
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime.now(tz=UTC),
        scheduled_at=datetime.now(tz=UTC),
        metadata={
            "flow_id": flow_id,
            "wf_cancel": {"reason": "caller-controlled", "principal": "not-ops"},
        },
    )
    started = asyncio.Event()
    classify_release = asyncio.Event()
    release = asyncio.Event()

    async def _door(**kwargs: object) -> object:
        started.set()
        await classify_release.wait()
        classify = kwargs.get("on_node_classification")
        if classify is not None:
            classify(False)  # type: ignore[operator]
        await release.wait()
        raise seam.WorkflowBodyUnresolvableError("carries no step_key")

    attempt = asyncio.create_task(
        worker_run._dispatch_flow_job(  # pyright: ignore[reportPrivateUsage]  # Why: drive the real dispatch registration before the execution door's classification.
            deps=deps,  # type: ignore[arg-type]
            backend=SimpleNamespace(),  # type: ignore[arg-type]
            job=job,
            worker_id=worker_id,
            enqueuer=SimpleNamespace(),  # type: ignore[arg-type]
            flow_seam=SimpleNamespace(execute_flow_job=_door),  # type: ignore[arg-type]
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
        recorder = _Recorder()
        recorder.rows = [
            _PollRow(
                id=job_id,
                cancel_phase=1,
                cancel_reason="caller-controlled",
                cancel_principal="not-ops",
            )
        ]
        controller = make_cancel_controller(deps, worker_id, FakeBackend())  # type: ignore[arg-type]
        await controller.run_in_tx(recorder)  # type: ignore[arg-type]

        entry = deps.active_jobs.get(job_id)
        assert entry is not None
        assert entry.ctx.cancel_reason is None, (
            "the dispatch's unclassified flow_id candidate consumed a caller's "
            "wf_cancel document as though it were a workflow node"
        )
        assert entry.ctx.cancel_principal is None
    finally:
        classify_release.set()
        release.set()
        with pytest.raises(seam.WorkflowBodyUnresolvableError):
            await attempt


@pytest.mark.asyncio
async def test_a_workflow_node_flushes_pre_classification_operator_record_on_classification() -> (
    None
):
    """A genuine node that is polled before classification finishes must flush
    its buffered operator record as soon as classification proves it is a node."""
    job_id = new_job_id()
    worker_id = new_uuid()
    flow_id = str(new_uuid())
    ws = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": _FAKE_DSN,
            "TASKQ_CANCELLATION_GRACE_PERIOD": "30",
            "TASKQ_CLEANUP_GRACE_PERIOD": "10",
        }
    )
    deps = WorkerDeps(  # type: ignore[call-arg]
        settings=ws,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )
    job = JobRow(
        id=job_id,
        actor="wf-step",
        queue="default",
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime.now(tz=UTC),
        scheduled_at=datetime.now(tz=UTC),
        metadata={"flow_id": flow_id},
    )
    started = asyncio.Event()
    classify_release = asyncio.Event()
    classified = asyncio.Event()
    release = asyncio.Event()
    observed_in_body: dict[str, object] = {}

    async def _door(**kwargs: object) -> object:
        started.set()
        await classify_release.wait()
        classify = kwargs.get("on_node_classification")
        if classify is not None:
            classify(True)  # type: ignore[operator]
        ctx = kwargs["cancel_state"]
        observed_in_body["origin"] = ctx.cancel_origin  # type: ignore[attr-defined]
        observed_in_body["reason"] = ctx.cancel_reason  # type: ignore[attr-defined]
        observed_in_body["principal"] = ctx.cancel_principal  # type: ignore[attr-defined]
        classified.set()
        await release.wait()
        return SimpleNamespace(
            outcome="cancelled",
            step_key="s1",
            workflow_name="wf",
            flow_id=flow_id,
        )

    attempt = asyncio.create_task(
        worker_run._dispatch_flow_job(  # pyright: ignore[reportPrivateUsage]  # Why: drive the real dispatch pre-classification poll window.
            deps=deps,  # type: ignore[arg-type]
            backend=SimpleNamespace(),  # type: ignore[arg-type]
            job=job,
            worker_id=worker_id,
            enqueuer=SimpleNamespace(),  # type: ignore[arg-type]
            flow_seam=SimpleNamespace(execute_flow_job=_door),  # type: ignore[arg-type]
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
        recorder = _Recorder()
        recorder.rows = [
            _PollRow(
                id=job_id,
                cancel_phase=1,
                cancel_reason="ops-cancel",
                cancel_principal="actor:ops",
            )
        ]
        controller = make_cancel_controller(deps, worker_id, FakeBackend())  # type: ignore[arg-type]
        await controller.run_in_tx(recorder)  # type: ignore[arg-type]

        entry = deps.active_jobs.get(job_id)
        assert entry is not None
        assert entry.ctx.cancel_reason is None
        classify_release.set()
        await asyncio.wait_for(classified.wait(), timeout=5.0)
        assert observed_in_body == {
            "origin": CancelOrigin.OPERATOR,
            "reason": "ops-cancel",
            "principal": "actor:ops",
        }
    finally:
        classify_release.set()
        release.set()
        await attempt


@pytest.mark.asyncio
async def test_pre_registration_node_classification_opens_operator_record_claim() -> None:
    """When ``on_node_classification(True)`` fires before ``active_jobs.register``
    returns, the dispatch must still open ``operator_record_claim`` on the entry."""
    job_id = new_job_id()
    worker_id = new_uuid()
    ws = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": _FAKE_DSN,
            "TASKQ_CANCELLATION_GRACE_PERIOD": "30",
            "TASKQ_CLEANUP_GRACE_PERIOD": "10",
        }
    )
    deps = WorkerDeps(  # type: ignore[call-arg]
        settings=ws,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )
    job = JobRow(
        id=job_id,
        actor="wf-step",
        queue="default",
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime.now(tz=UTC),
        scheduled_at=datetime.now(tz=UTC),
        metadata={"flow_id": str(new_uuid())},
    )
    classified_early = asyncio.Event()
    registered = asyncio.Event()
    release_body = asyncio.Event()

    orig_register = deps.active_jobs.register

    async def _gated_register(*args: object, **kwargs: object) -> object:
        await asyncio.wait_for(classified_early.wait(), timeout=5.0)
        entry = await orig_register(*args, **kwargs)  # type: ignore[arg-type]
        registered.set()
        return entry

    deps.active_jobs.register = _gated_register  # type: ignore[method-assign]

    async def _door(**kwargs: object) -> object:
        classify = kwargs.get("on_node_classification")
        if classify is not None:
            classify(True)  # type: ignore[operator]
        classified_early.set()
        await release_body.wait()
        return SimpleNamespace(
            outcome="succeeded",
            step_key="s1",
            workflow_name="wf",
            flow_id=job.metadata["flow_id"],
        )

    attempt = asyncio.create_task(
        worker_run._dispatch_flow_job(  # pyright: ignore[reportPrivateUsage]  # Why: exercise the pre-registration classification callback arm.
            deps=deps,  # type: ignore[arg-type]
            backend=SimpleNamespace(),  # type: ignore[arg-type]
            job=job,
            worker_id=worker_id,
            enqueuer=SimpleNamespace(),  # type: ignore[arg-type]
            flow_seam=SimpleNamespace(execute_flow_job=_door),  # type: ignore[arg-type]
        )
    )
    try:
        await asyncio.wait_for(registered.wait(), timeout=5.0)
        entry = deps.active_jobs.get(job_id)
        assert entry is not None
        assert entry.operator_record_claim is True
    finally:
        classified_early.set()
        release_body.set()
        await attempt


# ── The generic recovery owners' selectivity, on the real engine ───────


async def _insert_running(
    conn: asyncpg.Connection,
    schema: str,
    job_id: object,
    *,
    worker_id: object,
    step_key: str | None,
    metadata: dict[str, object],
    cancel_phase: int,
) -> None:
    # `jobs_wf_fairness_cohort_check` (migration 01.00.37) demands a linked
    # row's fairness_key be its flow link, so every seeded row here carries the
    # stamp the schema requires of it.
    fairness_key = metadata.get("flow_id")
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "scheduled_at, started_at, locked_by_worker, lock_expires_at, "
        "cancel_phase, cancel_requested_at, step_key, metadata, fairness_key"
        ") VALUES ("
        "$1, 'probe', 'default', '{}'::jsonb, 'running', 0, 3, 'transient', "
        "now(), now(), $2, now() - interval '1 hour', "
        "$3::smallint, CASE WHEN $3::smallint = 0 THEN NULL ELSE now() END, $4, "
        "$5::jsonb, $6::text)",
        job_id,
        worker_id,
        cancel_phase,
        step_key,
        json.dumps(metadata),
        fairness_key,
    )


@pytest.mark.integration
async def test_vanilla_rows_keep_generic_recovery_ownership(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The differential: the two generic recovery statements still own every
    vanilla row, including one whose free-form metadata names a flow, and no
    longer own a cancel-marked workflow node."""
    worker_id = new_uuid()
    root = new_uuid()
    vanilla_flowlike = new_uuid()
    vanilla_plain = new_uuid()
    node_cancelled = new_uuid()
    node_clean = new_uuid()

    # The vanilla shape the predicate's own comment admits: a user flow_id (a
    # fairness/routing cohort) plus a coincidental metadata cancel_phase, with
    # NULL step_key — a vanilla job, not a workflow node.
    await _insert_running(
        wf_conn,
        wf_schema,
        vanilla_flowlike,
        worker_id=worker_id,
        step_key=None,
        metadata={"flow_id": str(root), "cancel_phase": "cooperative"},
        cancel_phase=1,
    )
    await _insert_running(
        wf_conn,
        wf_schema,
        vanilla_plain,
        worker_id=worker_id,
        step_key=None,
        metadata={},
        cancel_phase=1,
    )
    # A cancel-marked workflow node: the workflow estate's cancelled-claim arm
    # owns it, never the generic writers.
    await _insert_running(
        wf_conn,
        wf_schema,
        node_cancelled,
        worker_id=worker_id,
        step_key="n1",
        metadata={"flow_id": str(root), "cancel_phase": "cooperative"},
        cancel_phase=1,
    )
    # A cancel-FREE workflow node keeps the crash/retry arms.
    await _insert_running(
        wf_conn,
        wf_schema,
        node_clean,
        worker_id=worker_id,
        step_key="n2",
        metadata={"flow_id": str(root)},
        cancel_phase=0,
    )

    # 1. The isolate selection: immediate recovery for every vanilla row.
    selected = await wf_conn.fetch(
        _SELECT_RUNNING_JOBS_SQL_TEMPLATE.format(schema=wf_schema),
        worker_id,
        [],
        [],
    )
    assert {r["id"] for r in selected} == {
        vanilla_flowlike,
        vanilla_plain,
        node_clean,
    }, (
        "the isolate selection no longer partitions as documented: a vanilla row "
        "with a free-form flow_id must keep immediate isolate recovery, and a "
        "cancel-marked workflow node must be left to the workflow arm"
    )

    # 2. Sweep 1: the cancel leg still terminalises vanilla rows, untouched on
    #    the workflow node.
    await wf_conn.execute(
        _SWEEP_1_SQL.format(schema=wf_schema),
        timedelta(seconds=5),
        timedelta(seconds=5),
        DEFAULT_EVENT_WRITER_BATCH_SIZE,
        DEFAULT_MAX_RETRY_BACKOFF.total_seconds(),
        DEFAULT_CLAIM_LEASE.total_seconds(),
    )
    statuses = {
        r["id"]: r["status"]
        for r in await wf_conn.fetch(f'SELECT id, status::text AS status FROM "{wf_schema}".jobs')
    }
    assert statuses[vanilla_flowlike] == "cancelled"
    assert statuses[vanilla_plain] == "cancelled"
    assert statuses[node_cancelled] == "running", (
        "Sweep 1 wrote a generic verdict around a cancel-marked workflow node, "
        "which the workflow estate's engine finalize owns"
    )
    assert statuses[node_clean] in ("pending", "crashed")


# ── The mid-round schema state (workflow columns applied, tables pending) ──

#: The crash window the workflow round's file split creates: the COLUMN file
#: applied (so `step_key` exists), the TABLE file pending. This is the state
#: `tests/test_wf_pre_workflow_tolerance_pins.py` pins the retention arms on.
PRE_WORKFLOW_TARGET = "01.00.24_01"


@pytest.mark.integration
async def test_the_generic_recovery_statements_still_run_on_the_mid_round_schema(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """Both generic recovery statements run on the schema state the migration
    split can leave behind — and still terminalise a vanilla cancel there.

    The change introduces the first reference to a workflow-round column
    (``step_key``) into ``_SWEEP_1_SQL`` and the isolate selection; a
    cancellation-in-flight vanilla row must not depend on the workflow TABLES
    to be recovered.
    """
    name = f"{module_pg_schema.schema_name}_prewf_iso"
    await clean_pg_conn.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')
    await clean_pg_conn.execute(f'CREATE SCHEMA "{name}"')
    await apply_pending(clean_pg_conn, schema=name, target=PRE_WORKFLOW_TARGET)

    # The premise of the window: the workflow COLUMNS are present here, the
    # workflow tables are not.
    assert (
        await clean_pg_conn.fetchval(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema = $1 AND table_name = 'jobs' AND column_name = 'step_key'",
            name,
        )
        == 1
    ), "fixture broken: the pre-workflow window should still carry the column"
    assert (
        await clean_pg_conn.fetchval(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = $1 AND table_name = 'wf_step_ledger'",
            name,
        )
        == 0
    )  # type: ignore[operator]  # Why: asyncpg fetchval returns Any; the comparison is the assertion itself., "fixture broken: this window must NOT have the workflow tables"

    worker_id = new_uuid()
    running_job = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{name}".jobs ('
        "id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "scheduled_at, started_at, locked_by_worker, lock_expires_at, "
        "cancel_phase, cancel_requested_at"
        ") VALUES ("
        "$1, 'probe', 'default', '{}'::jsonb, 'running', 0, 3, 'transient', "
        "now(), now(), $2, now() - interval '1 hour', 1, now())",
        running_job,
        worker_id,
    )

    selected = await clean_pg_conn.fetch(
        _SELECT_RUNNING_JOBS_SQL_TEMPLATE.format(schema=name),
        worker_id,
        [],
        [],
    )
    assert [r["id"] for r in selected] == [running_job]

    await clean_pg_conn.execute(
        _SWEEP_1_SQL.format(schema=name),
        timedelta(seconds=5),
        timedelta(seconds=5),
        DEFAULT_EVENT_WRITER_BATCH_SIZE,
        DEFAULT_MAX_RETRY_BACKOFF.total_seconds(),
        DEFAULT_CLAIM_LEASE.total_seconds(),
    )
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT status::text FROM "{name}".jobs WHERE id = $1', running_job
        )
        == "cancelled"
    )
