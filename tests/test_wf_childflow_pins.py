"""The child flows' pins: the spawn→join happy path (the parent's
body gets the child's typed result; the parent↔child links both
directions), the child-fail face (the parent's ``ChildFailed`` arm —
never a silent swallow), the cancel cascade (the parent cancelled → the
child's rows terminal), the retry's idempotency (the retry ADOPTS the
same child — the two-claims law at the flow level), the fan-out (K
children → the fan-in → the typed results list), the slot law (the
parent's node rests in the held representation — no failed attempt, no
slot held — while the child's work sits in its own rows), and the
crash-mid-wait (the wake arm delivers; the successor's reclaim joins;
the hold-stamp reconcile is the belt for a lost resume).

The receipt: this suite ran against the pre-child-flow tree — every
import of the child-flow surface reds (``ChildHandle``/``ChildOk``/
``ChildFailed``/``ChildCancelled`` do not exist; ``ctx.spawn_flow`` is
not on the context); the capture rides
``.measurements/t28-childflow-.txt``.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any, cast

import asyncpg
import pytest
from asyncpg.transaction import Transaction
from pydantic import BaseModel, model_validator

from taskq.backend._protocol import JobId
from taskq.ratelimit.refs import KeyedReservationRef
from taskq.workflows import (
    ChildCancelled,
    ChildFailed,
    ChildHandle,
    ChildOk,
    Expired,
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    WorkflowSymbol,
    build,
    step,
)
from taskq.workflows.api import _runner as flow_runner_module
from taskq.workflows.engine import render_workflow_sql
from tests._heartbeat_budget import assert_state_heartbeat_budget
from tests._wf_fixtures import OneShotCheckoutTimeoutPool, StatementRecordingPool

# ── the app pairs: every test builds its own (the D1 registry is
# global — the workflow names are UNIQUE per test... and one name per
# app pair here: the child is a real flow, registered like any other). ─


class SubProbe(BaseModel):
    doc_id: str


class SubReport(BaseModel):
    findings: list[str]


class ParentIn(BaseModel):
    doc_id: str


class ParentOut(BaseModel):
    findings: list[str]
    verdict: str


def _child_app(name: str = "childflow_child", *, fail: bool = False) -> WorkflowApp:
    """The CHILD workflow's app: one step reading ``ctx.input`` (the
    flow's own input — the spawn's), returning the typed report. The
    name is UNIQUE PER TEST (the D1 registry is global)."""
    app = WorkflowApp()

    @app.actor(queue="cpu", max_attempts=1)
    async def probe(ctx: StepContext) -> SubReport:
        # the spawn's ``input=`` rides the child root's payload; the body
        # re-hydrates it.
        probe_input = SubProbe.model_validate(ctx.input)
        if fail:
            raise RuntimeError("the sub-investigation blew up")
        return SubReport(findings=[f"found:{probe_input.doc_id}"])

    @app.workflow(name)
    def childflow_child() -> Promise[object]:
        return build(step(probe, key="probe"))

    return app


def _parent_app(
    child_name: str | WorkflowSymbol[Any],
    *,
    body: Any = None,
    name: str = "childflow_parent",
) -> WorkflowApp:
    """The PARENT workflow's app: one step spawning + joining the child.
    The body is the DEFAULT happy-path join (the full four-arm match —
    the checker's forcing, spelled) unless overridden. The names are
    UNIQUE PER TEST (the D1 registry is global)."""
    app = WorkflowApp()

    if body is None:

        async def join_body(ctx: StepContext, params: ParentIn) -> ParentOut:
            handle = await ctx.spawn_flow(
                child_name,
                input=SubProbe(doc_id=params.doc_id),
                result=SubReport,
            )
            outcome = await handle.wait()
            match outcome:
                case ChildOk(result=report):
                    return ParentOut(findings=report.findings, verdict="ok")
                case ChildFailed():
                    return ParentOut(findings=[], verdict="failed")
                case ChildCancelled():
                    return ParentOut(findings=[], verdict="cancelled")
                case Expired():
                    return ParentOut(findings=[], verdict="expired")
            raise AssertionError("unreachable: the checker forces the arms")  # pragma: no cover

    else:
        join_body = body

    @app.actor(queue="cpu", max_attempts=3)
    async def parent_actor(ctx: StepContext, params: ParentIn) -> ParentOut:
        return await join_body(ctx, params)  # type: ignore[operator]

    @app.workflow(name)
    def childflow_parent() -> Promise[object]:
        return build(step(parent_actor, ParentIn(doc_id="d1"), key="spawn_join"))

    return app


async def _run_parent_to_terminal(
    parent_app: WorkflowApp,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    name: str = "childflow_parent",
) -> tuple[JobId, Any, FlowRunner]:
    """The FULL dev-loop drive: the child is a real flow — the driver's
    tick walks the receipts and executes the descendant flows."""
    runner = FlowRunner(parent_app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    outcome = await runner.drive(claim.flow_id, until="terminal", max_ticks=4000)
    return claim.flow_id, outcome, runner


async def _spawn_and_hold(runner: FlowRunner, flow_id: JobId) -> None:
    """one body execution of the parent's spawn_join node: the spawn +
    the join hold (the body re-executes from the top on the later
    resume). Direct claim+run — the manual staging the crash/slot faces
    need (the dev driver's tick would drive the child in the same
    pass)."""
    rows = await runner._claimable(flow_id)
    assert len(rows) == 1, f"expected exactly the spawn_join node, got {rows}"
    await runner._run_node(flow_id, rows[0], run_priority=None)


async def _node_row(
    wf_conn: asyncpg.Connection, wf_schema: str, flow_id: JobId, step_key: str
) -> dict[str, Any]:
    row = await wf_conn.fetchrow(
        f'SELECT id, status, metadata FROM "{wf_schema}".jobs '
        "WHERE step_key = $1 AND (metadata->>'flow_id')::uuid = $2",
        step_key,
        flow_id,
    )
    assert row is not None, f"no {step_key!r} row under {flow_id}"
    node = dict(row)
    raw_meta = node["metadata"]
    # asyncpg hands jsonb back as str on un-coded connections.
    node["metadata"] = json.loads(raw_meta) if isinstance(raw_meta, str) else raw_meta
    return node


def _child_flow_id(parent_node: dict[str, Any]) -> JobId:
    receipts = parent_node["metadata"].get("child_flows")
    assert isinstance(receipts, list) and len(receipts) == 1, receipts
    return JobId(str(receipts[0]))


class TestSpawnJoinHappyPath:
    async def test_the_parent_body_gets_the_childs_typed_result(
        self, wf_pool: asyncpg.Pool, wf_schema: str
    ) -> None:
        _child_app("childflow_child_hp1").get(
            "childflow_child_hp1"
        )  # the registration door — the spawn's registry read
        parent_app = _parent_app("childflow_child_hp1", name="childflow_parent_hp1")
        flow_id, outcome, runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_hp1"
        )
        assert outcome == "terminal"
        # The flow result is the jsonb-decoded value — re-hydrated
        # through the declared model (the house pattern).
        result = ParentOut.model_validate(await runner.result(flow_id))
        assert result.verdict == "ok"
        assert result.findings == ["found:d1"]

    async def test_the_spawn_accepts_the_childs_decorated_symbol(
        self, wf_pool: asyncpg.Pool, wf_schema: str
    ) -> None:
        """The parent holds the child's DECORATED symbol, not a string: the
        spawn resolves it to the name that app registered, so the child is a
        real run and the join reads its typed result."""
        child_app = WorkflowApp()

        @child_app.actor(queue="cpu", max_attempts=1)
        async def investigate(ctx: StepContext) -> SubReport:
            spawn_input = SubProbe.model_validate(ctx.input)
            return SubReport(findings=[f"found:{spawn_input.doc_id}"])

        @child_app.workflow("childflow_symbol_child")
        def childflow_symbol_child() -> Promise[object]:
            return build(step(investigate, key="investigate"))

        parent_app = _parent_app(childflow_symbol_child, name="childflow_symbol_parent")
        flow_id, outcome, runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_symbol_parent"
        )
        assert outcome == "terminal"
        result = ParentOut.model_validate(await runner.result(flow_id))
        assert result.verdict == "ok"
        assert result.findings == ["found:d1"]

    async def test_the_links_carry_both_directions(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        _child_app("childflow_child_hp2").get("childflow_child_hp2")
        parent_app = _parent_app("childflow_child_hp2", name="childflow_parent_hp2")
        flow_id, _outcome, _runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_hp2"
        )

        # the spawning node's row carries the child's flow id.
        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        child_flow_id = _child_flow_id(parent_node)

        # the child's root row names its parent.
        root = await wf_conn.fetchrow(
            f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', child_flow_id
        )
        assert root is not None, "the child's root row is missing — the child is not a REAL flow"
        raw_root_meta = root["metadata"]
        meta = json.loads(raw_root_meta) if isinstance(raw_root_meta, str) else dict(raw_root_meta)
        assert meta.get("parent_flow_id") == str(flow_id)
        assert meta.get("parent_node_id") == str(parent_node["id"])
        assert meta.get("parent_step_key") == "spawn_join"

    async def test_the_child_is_a_real_flow_its_own_rows_and_terminal(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        _child_app("childflow_child_hp3").get("childflow_child_hp3")
        parent_app = _parent_app("childflow_child_hp3", name="childflow_parent_hp3")
        flow_id, _outcome, _runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_hp3"
        )

        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        child_flow_id = _child_flow_id(parent_node)
        root = await wf_conn.fetchrow(
            f'SELECT step_key, status FROM "{wf_schema}".jobs WHERE id = $1', child_flow_id
        )
        assert root is not None
        assert root["step_key"] == "__flow__"  # the real flow root's own shape
        assert root["status"] == "succeeded"
        # The child has its own node rows — a separate flow's census,
        # never the parent's.
        probe = await _node_row(wf_conn, wf_schema, child_flow_id, "probe")
        assert probe["status"] == "succeeded"


class TestSpawnCheckoutBound:
    async def test_spawn_and_join_inherit_the_parent_runners_checkout_bound(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        """The nested runner that creates the child and the join's own reads
        use the parent attempt's configured bound, not the runner default."""
        _child_app("childflow_child_checkout_bound").get("childflow_child_checkout_bound")
        parent_app = _parent_app(
            "childflow_child_checkout_bound", name="childflow_parent_checkout_bound"
        )
        recording = StatementRecordingPool(wf_pool)
        runner = FlowRunner(
            parent_app.get("childflow_parent_checkout_bound"),
            cast("asyncpg.Pool", recording),
            wf_schema,
            acquire_timeout=2.75,
        )
        flow_id = (await runner.create_flow()).flow_id

        await _spawn_and_hold(runner, flow_id)

        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        assert parent_node["status"] == "pending"
        _child_flow_id(parent_node)
        assert recording.timeouts, "the spawn and join made no pool checkouts"
        assert set(recording.timeouts) == {2.75}, (
            "a child-create or join checkout left the parent runner's bound: "
            f"{sorted({str(value) for value in recording.timeouts})}"
        )

    async def test_a_child_create_checkout_timeout_reclaims_the_parent_attempt(
        self,
        wf_pool: asyncpg.Pool,
        wf_schema: str,
        wf_conn: asyncpg.Connection,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The nested create is spawn machinery, not author code: an expired
        child-create checkout reclaims the parent without spending its ladder."""
        child_name = "childflow_child_create_timeout"
        _child_app(child_name).get(child_name)
        parent_app = _parent_app(child_name, name="childflow_parent_create_timeout")
        pool = OneShotCheckoutTimeoutPool(wf_pool)
        runner = FlowRunner(
            parent_app.get("childflow_parent_create_timeout"),
            cast("asyncpg.Pool", pool),
            wf_schema,
            acquire_timeout=2.75,
        )
        flow_id = (await runner.create_flow()).flow_id
        original_create = FlowRunner.create_flow

        async def expire_child_create(self: FlowRunner, *args: Any, **kwargs: Any) -> Any:
            if self.compiled.name == child_name:
                pool.expire_next_bounded_checkout()
            return await original_create(self, *args, **kwargs)

        monkeypatch.setattr(FlowRunner, "create_flow", expire_child_create)
        with pytest.raises(TimeoutError):
            await _spawn_and_hold(runner, flow_id)

        assert pool.expired == [2.75]
        ledger = await wf_conn.fetch(
            f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND step_key = 'spawn_join' ORDER BY attempt",
            flow_id,
        )
        assert [dict(row) for row in ledger] == [
            {"status": "crashed", "error_class": "TimeoutError"}
        ]
        parent_node = await wf_conn.fetchrow(
            f'SELECT status, attempt FROM "{wf_schema}".jobs '
            "WHERE step_key = 'spawn_join' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        assert parent_node is not None
        assert parent_node["status"] == "scheduled"
        assert parent_node["attempt"] == 1

    @pytest.mark.parametrize("failure_site", ["root_insert", "commit"])
    async def test_a_child_create_statement_timeout_reclaims_the_parent_attempt(
        self,
        wf_pool: asyncpg.Pool,
        wf_schema: str,
        wf_conn: asyncpg.Connection,
        monkeypatch: pytest.MonkeyPatch,
        failure_site: str,
    ) -> None:
        """The create's own writes are machinery: a statement that expires
        inside the child create reclaims the parent rather than charging the
        author's body for a stalled database."""
        child_name = f"childflow_child_create_statement_{failure_site}"
        parent_name = f"childflow_parent_create_statement_{failure_site}"
        _child_app(child_name).get(child_name)
        parent_app = _parent_app(child_name, name=parent_name)
        runner = FlowRunner(parent_app.get(parent_name), wf_pool, wf_schema)
        flow_id = (await runner.create_flow()).flow_id
        original_insert = flow_runner_module.insert_flow_run
        expired: list[str] = []

        async def expire_root_insert(*args: Any, **kwargs: Any) -> Any:
            entry = kwargs["entry"]
            if failure_site == "root_insert" and entry.name == child_name and not expired:
                expired.append(entry.name)
                raise TimeoutError("the create's root insert expired")
            return await original_insert(*args, **kwargs)

        monkeypatch.setattr(flow_runner_module, "insert_flow_run", expire_root_insert)
        if failure_site == "commit":
            original_create = FlowRunner.create_flow
            original_exit = Transaction.__aexit__
            in_child_create = False

            async def track_child_create(self: FlowRunner, *args: Any, **kwargs: Any) -> Any:
                nonlocal in_child_create
                if self.compiled.name != child_name:
                    return await original_create(self, *args, **kwargs)
                in_child_create = True
                try:
                    return await original_create(self, *args, **kwargs)
                finally:
                    in_child_create = False

            async def expire_child_commit(
                transaction: Transaction, extype: Any, exc: Any, tb: Any
            ) -> Any:
                if in_child_create and extype is None and not expired:
                    expired.append("commit")
                    raise TimeoutError("the create's commit expired")
                return await original_exit(transaction, extype, exc, tb)

            monkeypatch.setattr(FlowRunner, "create_flow", track_child_create)
            monkeypatch.setattr(Transaction, "__aexit__", expire_child_commit)
        with pytest.raises(TimeoutError):
            await _spawn_and_hold(runner, flow_id)

        assert expired == [child_name if failure_site == "root_insert" else "commit"]
        ledger = await wf_conn.fetch(
            f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND step_key = 'spawn_join' ORDER BY attempt",
            flow_id,
        )
        assert [dict(row) for row in ledger] == [
            {"status": "crashed", "error_class": "TimeoutError"}
        ]
        parent_node = await wf_conn.fetchrow(
            f'SELECT status, attempt FROM "{wf_schema}".jobs '
            "WHERE step_key = 'spawn_join' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        assert parent_node is not None
        assert parent_node["status"] == "scheduled"
        assert parent_node["attempt"] == 1

    async def test_a_timeout_from_the_childs_keyed_payload_model_burns_the_ladder(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        """Child creation validates dictionary input for its keyed reservation.
        That author model's timeout is not a child-create statement fault."""
        child_name = "childflow_child_keyed_deadline"

        class DeadlineProbe(BaseModel):
            doc_id: str

            @model_validator(mode="after")
            def _deadline(self) -> DeadlineProbe:
                raise TimeoutError("the author's keyed-payload validation deadline")

        keyed = KeyedReservationRef.typed(
            DeadlineProbe,
            base_name="child-input-deadline",
            key_fn=lambda payload: payload.doc_id,
            slots=1,
            lease=timedelta(seconds=30),
        )
        child_app = WorkflowApp()

        @child_app.actor(queue="cpu", max_attempts=1)
        async def probe(ctx: StepContext) -> SubReport:
            return SubReport(findings=["unreachable"])

        @child_app.workflow(child_name)
        def child() -> Promise[object]:
            return build(step(probe, key="probe", reservations=[keyed]))

        child_app.get(child_name)

        async def deadline_body(ctx: StepContext, params: ParentIn) -> ParentOut:
            await ctx.spawn_flow(
                child_name,
                input={"doc_id": params.doc_id},
                result=SubReport,
            )
            raise AssertionError("unreachable: the keyed payload model always times out")

        parent_app = _parent_app(
            child_name,
            body=deadline_body,
            name="childflow_parent_keyed_deadline",
        )
        runner = FlowRunner(parent_app.get("childflow_parent_keyed_deadline"), wf_pool, wf_schema)
        flow_id = (await runner.create_flow()).flow_id
        outcome = await runner.drive(flow_id, until="terminal", max_ticks=12)
        assert outcome == "terminal"

        node = await wf_conn.fetchrow(
            f'SELECT status, error_class FROM "{wf_schema}".jobs '
            "WHERE step_key = 'spawn_join' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        assert node is not None
        assert (node["status"], node["error_class"]) == ("failed", "TimeoutError"), dict(node)
        rows = await wf_conn.fetch(
            f'SELECT status FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1',
            flow_id,
        )
        statuses = [row["status"] for row in rows]
        assert statuses.count("failed") == 3, statuses
        assert "crashed" not in statuses, statuses

    async def test_a_timeout_from_the_parents_result_model_burns_the_ladder(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        """The join validates the child's result through the PARENT's declared
        model while it holds the joined connection, and that model's validator
        is author code. Its ``TimeoutError`` is the author's failure: the
        parent's ladder spends its attempts and the node fails, instead of the
        attempt reclaiming forever on a deterministic validator."""
        _child_app("childflow_child_result_deadline").get("childflow_child_result_deadline")

        class DeadlineReport(BaseModel):
            findings: list[str]

            @model_validator(mode="after")
            def _deadline(self) -> DeadlineReport:
                raise TimeoutError("the parent's own result-model deadline")

        async def deadline_body(ctx: StepContext, params: ParentIn) -> ParentOut:
            handle = await ctx.spawn_flow(
                "childflow_child_result_deadline",
                input=SubProbe(doc_id=params.doc_id),
                result=DeadlineReport,
            )
            await handle.wait()
            raise AssertionError(
                "unreachable: the result model always times out"
            )  # pragma: no cover

        parent_app = _parent_app(
            "childflow_child_result_deadline",
            body=deadline_body,
            name="childflow_parent_result_deadline",
        )
        flow_id, outcome, _runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_result_deadline"
        )
        assert outcome == "terminal"

        node = await wf_conn.fetchrow(
            f'SELECT status, error_class FROM "{wf_schema}".jobs '
            "WHERE step_key = 'spawn_join' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        assert node is not None
        assert (node["status"], node["error_class"]) == ("failed", "TimeoutError"), dict(node)
        rows = await wf_conn.fetch(
            f'SELECT status FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1',
            flow_id,
        )
        statuses = [row["status"] for row in rows]
        assert statuses.count("failed") == 3, statuses
        assert "crashed" not in statuses, (
            f"an author model's TimeoutError was marked as machinery: {statuses}"
        )


class TestSpawnValidationReuse:
    async def test_repeated_spawns_do_not_revalidate_an_unchanged_child_graph(
        self,
        wf_pool: asyncpg.Pool,
        wf_schema: str,
        wf_conn: asyncpg.Connection,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Every spawn constructs a ``FlowRunner`` for the child's compiled
        graph; the graph is already validated, so the rules pass runs once
        per graph object however many children are spawned. The second run
        still creates its own child, joins it and terminals with the typed
        result — the fast path changes no semantics."""
        from taskq.workflows.api import _validate

        passes: list[Any] = []
        original = _validate._run_rules

        def counting_rules(compiled: Any) -> list[Any]:
            passes.append(compiled)
            return original(compiled)

        monkeypatch.setattr(_validate, "_run_rules", counting_rules)

        _child_app("childflow_child_reuse").get("childflow_child_reuse")
        parent_app = _parent_app("childflow_child_reuse", name="childflow_parent_reuse")
        runner = FlowRunner(parent_app.get("childflow_parent_reuse"), wf_pool, wf_schema)

        first = await runner.create_flow()
        assert await runner.drive(first.flow_id, until="terminal", max_ticks=4000) == "terminal"
        after_first = list(passes)

        second = await runner.create_flow()
        assert await runner.drive(second.flow_id, until="terminal", max_ticks=4000) == "terminal"
        assert passes == after_first, (
            "the second run re-ran the graph's validation rules — the spawn "
            f"re-validates an unchanged compile per child ({len(passes)} passes)"
        )

        for flow_id in (first.flow_id, second.flow_id):
            result = ParentOut.model_validate(await runner.result(flow_id))
            assert result.verdict == "ok"
            child_roots = await wf_conn.fetch(
                f"SELECT status FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "
                "AND (metadata->>'parent_flow_id')::uuid = $1",
                flow_id,
            )
            assert [row["status"] for row in child_roots] == ["succeeded"]


class TestChildFailFace:
    async def test_the_failed_child_arrives_as_the_typed_member(
        self, wf_pool: asyncpg.Pool, wf_schema: str
    ) -> None:
        _child_app("childflow_child_fail1", fail=True).get("childflow_child_fail1")
        parent_app = _parent_app("childflow_child_fail1", name="childflow_parent_fail1")
        flow_id, outcome, runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_fail1"
        )
        assert outcome == "terminal"
        result = ParentOut.model_validate(await runner.result(flow_id))
        # never a silent swallow: the parent's body decided off the
        # ChildFailed member — the verdict is the body's own arm.
        assert result.verdict == "failed"
        assert result.findings == []


class TestCancelCascade:
    async def test_the_parent_cancelled_cancels_the_childs_rows(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        from taskq.workflows import cancel_workflow_run

        _child_app("childflow_child_casc1").get("childflow_child_casc1")
        parent_app = _parent_app("childflow_child_casc1", name="childflow_parent_casc1")
        runner = FlowRunner(parent_app.get("childflow_parent_casc1"), wf_pool, wf_schema)
        flow_id = (await runner.create_flow()).flow_id

        # The spawn + the join hold — the child EXISTS, its work still
        # pending (the manual staging: the dev driver never drove it).
        await _spawn_and_hold(runner, flow_id)
        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        child_flow_id = _child_flow_id(parent_node)

        cancelled = await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=flow_id)
        assert cancelled >= 1

        # the child's root and its nodes terminal.
        child_root = await wf_conn.fetchrow(
            f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', child_flow_id
        )
        assert child_root is not None
        assert child_root["status"] == "cancelled"
        probe = await _node_row(wf_conn, wf_schema, child_flow_id, "probe")
        assert probe["status"] == "cancelled"

        # idempotent: a second cancel cancels nothing.
        assert await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=flow_id) == 0


class TestRetryIdempotency:
    async def test_the_resume_adopts_the_same_child_never_duplicates(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        _child_app("childflow_child_adopt1").get("childflow_child_adopt1")
        parent_app = _parent_app("childflow_child_adopt1", name="childflow_parent_adopt1")
        flow_id, _outcome, _runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_adopt1"
        )

        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        receipts = parent_node["metadata"]["child_flows"]

        # exactly one child root row exists for the spawn — the body
        # re-executed from the top (the hold's resume) and every re-execution
        # adopted the same child by the run key.
        child_roots = await wf_conn.fetch(
            f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "
            "AND (metadata->>'parent_flow_id')::uuid = $1",
            flow_id,
        )
        assert len(child_roots) == 1
        assert str(child_roots[0]["id"]) == receipts[0]
        # And the receipt has no duplicates (the ensure-append's dedup).
        assert len(receipts) == len(set(receipts))

    async def test_a_second_spawn_site_under_an_explicit_key_adopts_too(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        """The explicit ``key=`` face: the same key ADOPTS the same
        child (the caller's identity is the arbiter's rememberer)."""
        _child_app("childflow_child_adopt2").get("childflow_child_adopt2")

        spawns: list[JobId] = []

        async def twice_body(ctx: StepContext, params: ParentIn) -> ParentOut:
            first = await ctx.spawn_flow(
                "childflow_child_adopt2",
                input=SubProbe(doc_id=params.doc_id),
                result=SubReport,
                key="the-probe",
            )
            spawns.append(first.flow_id)
            outcome = await first.wait()
            match outcome:
                case ChildOk():
                    return ParentOut(findings=[], verdict="ok")
                case ChildFailed() | ChildCancelled() | Expired():
                    return ParentOut(findings=[], verdict="not-ok")
            raise AssertionError("unreachable")  # pragma: no cover

        parent_app = _parent_app(
            "childflow_child_adopt2", body=twice_body, name="childflow_parent_adopt2"
        )
        flow_id, _outcome, _runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_adopt2"
        )
        # The body ran twice (the hold's resume re-executes from the
        # top) — both executions recorded the same child id.
        assert len(spawns) == 2
        assert spawns[0] == spawns[1]
        child_roots = await wf_conn.fetch(
            f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__' "
            "AND (metadata->>'parent_flow_id')::uuid = $1",
            flow_id,
        )
        assert len(child_roots) == 1


class TestFanOut:
    async def test_k_children_fan_in_to_the_typed_results_list(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        _child_app("childflow_child_fan1").get("childflow_child_fan1")

        class Bundle(BaseModel):
            verdicts: list[str]
            n: int

        async def fanout_body(ctx: StepContext, params: ParentIn) -> Bundle:
            probes = [SubProbe(doc_id=f"{params.doc_id}-{i}") for i in range(3)]
            handles: list[ChildHandle[SubReport]] = [
                await ctx.spawn_flow("childflow_child_fan1", input=p, result=SubReport)
                for p in probes
            ]
            outcomes = [await h.wait() for h in handles]
            print("fan-out outcomes:", [repr(o)[:160] for o in outcomes])
            verdicts: list[str] = []
            for outcome in outcomes:
                match outcome:
                    case ChildOk(result=report):
                        verdicts.append(report.findings[0])
                    case ChildFailed():
                        verdicts.append("failed")
                    case ChildCancelled():
                        verdicts.append("cancelled")
                    case Expired():
                        verdicts.append("expired")
            return Bundle(verdicts=verdicts, n=len(handles))

        parent_app = _parent_app(
            "childflow_child_fan1", body=fanout_body, name="childflow_parent_fan1"
        )
        flow_id, outcome, runner = await _run_parent_to_terminal(
            parent_app, wf_pool, wf_schema, "childflow_parent_fan1"
        )
        assert outcome == "terminal"
        result = Bundle.model_validate(await runner.result(flow_id))
        assert result.n == 3
        assert result.verdicts == ["found:d1-0", "found:d1-1", "found:d1-2"]

        # K receipts on the parent row, K distinct children, zero dupes.
        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        receipts = parent_node["metadata"]["child_flows"]
        assert sorted(receipts) == sorted(set(receipts))
        assert len(receipts) == 3


class TestSlotLaw:
    async def test_the_parent_holds_without_an_attempt_burned_while_the_child_is_its_own_rows(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        from taskq.workflows.api._hitl import sweep_child_joins

        _child_app("childflow_child_slot1").get("childflow_child_slot1")
        parent_app = _parent_app("childflow_child_slot1", name="childflow_parent_slot1")
        runner = FlowRunner(parent_app.get("childflow_parent_slot1"), wf_pool, wf_schema)
        flow_id = (await runner.create_flow()).flow_id

        await _spawn_and_hold(runner, flow_id)

        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        child_flow_id = _child_flow_id(parent_node)

        # pending + the hold marker (the slot law — the row is invisible to
        # dispatch, no slot held).
        assert parent_node["status"] == "pending"
        assert "hold" in parent_node["metadata"]

        # the attempt recorded 'awaited' — never a failed attempt for the hold.
        ledger = await wf_conn.fetchval(
            f'SELECT status FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND step_key = 'spawn_join'",
            flow_id,
        )
        assert ledger == "awaited"

        # The child's work sits in its own rows, pending — the child is
        # a real flow, executable by any driver while the parent holds.
        probe = await _node_row(wf_conn, wf_schema, child_flow_id, "probe")
        assert probe["status"] == "pending"

        # The wake arm on a still-running child: no wake (the hold
        # stands — the arm is the child-terminal's resolver, never a
        # poll that guesses).
        assert await sweep_child_joins(wf_pool, render_workflow_sql(wf_schema)) == 0


class TestCrashMidWait:
    async def test_the_wake_arm_delivers_and_the_successor_joins(
        self, wf_pool: asyncpg.Pool, wf_schema: str, wf_conn: asyncpg.Connection
    ) -> None:
        """The crash-mid-wait face: the parent's attempt dies mid-hold —
        the hold row STANDS (durable); the child terminalizes; the wake
        arm delivers + resumes; the successor's re-claim re-executes the
        body (the spawn adopts; the wait reads the child's terminal) and
        lands the typed result. The belt: a hold stamp that SURVIVED a
        lost resume (the crash between the CAS and the resume) is
        cleared by the hold-stamp reconcile — nothing wedges."""
        from taskq.workflows._sweep import sweep_hold_stamps
        from taskq.workflows.api._hitl import sweep_child_joins

        child_app = _child_app("childflow_child_crash1").get("childflow_child_crash1")
        parent_app = _parent_app("childflow_child_crash1", name="childflow_parent_crash1")
        runner = FlowRunner(parent_app.get("childflow_parent_crash1"), wf_pool, wf_schema)
        flow_id = (await runner.create_flow()).flow_id

        await _spawn_and_hold(runner, flow_id)
        parent_node = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        child_flow_id = _child_flow_id(parent_node)

        # The attempt "dies" here (no finalize, no resume — the process
        # image ends). The child's driver (any process's) runs it to
        # terminal.
        child_runner = FlowRunner(child_app, wf_pool, wf_schema)
        assert await child_runner.drive(child_flow_id, until="terminal", max_ticks=2000) == (
            "terminal"
        )

        # the child terminal → the join hold delivered (the child's own
        # driver's tick runs the wake arm — any process's sweep resolves the
        # waiter; the explicit pass below is the belt) and the parent's held
        # marker cleared.
        hold_status = await wf_conn.fetchval(
            f'SELECT status FROM "{wf_schema}".wf_signals '
            "WHERE signal_name = $1 ORDER BY hold_epoch DESC LIMIT 1",
            f"__child__:{child_flow_id}",
        )
        assert hold_status == "delivered", hold_status
        assert await sweep_child_joins(wf_pool, render_workflow_sql(wf_schema)) == 0

        # the parent's node re-claims; the body re-executes from the top (the
        # spawn adopts; the wait reads the child's terminal) — the typed result
        # lands.
        rows = await runner._claimable(flow_id)
        assert len(rows) == 1
        await runner._run_node(flow_id, rows[0], run_priority=None)
        finished = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        assert finished["status"] == "succeeded"

        # a hold stamp that survived the resolution is cleared + the row
        # re-claims — the reconcile arm's law, exercised on the delivered
        # hold's row.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET metadata = metadata || '
            "'{\"hold\": \"orphan-stamp\"}'::jsonb, status = 'pending' "
            "WHERE step_key = 'spawn_join' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        cleared = await sweep_hold_stamps(wf_pool, render_workflow_sql(wf_schema))
        assert cleared >= 1
        row = await _node_row(wf_conn, wf_schema, flow_id, "spawn_join")
        assert "hold" not in row["metadata"]


class TestChildWakeBatch:
    """The child-terminal wake arm's batch contract: the terminal filter is
    part of the window, not a post-LIMIT filter, and a hold a cancel already
    resolved is never delivered.

    Runs on a schema of its own: these tests seed child-flow rows whose only
    job is to give the wake arm something to select, so they must not sit in
    the module schema where the file's other pins walk every real run.
    """

    @pytest.fixture
    async def wake_schema(self, pg_dsn: str) -> Any:
        from taskq.testing.fixtures import pg_backend_on_throwaway_schema

        async with pg_backend_on_throwaway_schema(
            pg_dsn,
            prefix="childwake",
            # Production heartbeat budget: the sweep runs one-shot on
            # deps.heartbeat_pool, whose command_timeout absorbs cold
            # statement preparation. The 12s lease meets the cascade floor
            # max(0.5, 2.0) + 4 * (0.5 + 2.0) = 12.0.
            settings_overrides={
                "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "2.0",
                "TASKQ_LOCK_LEASE": "12.0",
            },
        ) as app:
            conn = await asyncpg.connect(pg_dsn)
            try:
                yield conn, app
            finally:
                await conn.close()

    async def _seed_child_flow(
        self,
        conn: asyncpg.Connection,
        schema: str,
        status: str,
    ) -> JobId:
        from taskq._ids import new_uuid

        child_id = JobId(new_uuid())
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
            "metadata, fairness_key) "
            "VALUES ($1, 'wf-child', 'default', '{}'::jsonb, $2, 3, 'transient', "
            "'__flow__', $3::jsonb, $4)",
            child_id,
            status,
            json.dumps({"flow_id": str(child_id), "workflow": "child_wake_batch"}),
            str(child_id),
        )
        return child_id

    async def _seed_join_hold(
        self,
        conn: asyncpg.Connection,
        schema: str,
        child_id: JobId,
    ) -> JobId:
        from taskq._ids import new_uuid
        from taskq.workflows.api._hitl import CHILD_JOIN_SIGNAL_PREFIX

        hold_id = JobId(new_uuid())
        await conn.execute(
            f'INSERT INTO "{schema}".wf_signals '
            "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status) "
            "VALUES ($1, $2, 'spawn_join', $3, 1, 'call:5:0', 'held')",
            hold_id,
            new_uuid(),
            f"{CHILD_JOIN_SIGNAL_PREFIX}{child_id}",
        )
        return hold_id

    async def test_a_terminal_child_is_woken_past_still_running_ones(
        self, wake_schema: Any
    ) -> None:
        """A batch of one must still find the terminal child behind a queue of
        still-running children. The window admits only joins whose child is
        already terminal, so the LIMIT can never be spent on a hold that is
        not ready - the starvation the post-LIMIT filter produced (the
        lowest-id running child's hold filled every batch and the completed
        child behind it was never delivered)."""
        from taskq.workflows.api._hitl import sweep_child_joins

        conn, app = wake_schema
        assert_state_heartbeat_budget(app.deps)
        schema = app.deps.settings.schema_name
        running_holds = []
        for _ in range(3):
            child = await self._seed_child_flow(conn, schema, "running")
            running_holds.append(await self._seed_join_hold(conn, schema, child))
        terminal_child = await self._seed_child_flow(conn, schema, "succeeded")
        terminal_hold = await self._seed_join_hold(conn, schema, terminal_child)

        delivered = await sweep_child_joins(
            app.deps.heartbeat_pool, render_workflow_sql(schema), batch_size=1
        )

        assert delivered == 1, (
            f"the batch of one delivered {delivered} holds with a completed "
            "child waiting behind still-running ones"
        )
        status = await conn.fetchval(
            f'SELECT status FROM "{schema}".wf_signals WHERE id = $1',
            terminal_hold,
        )
        assert status == "delivered", status
        still_held = [
            await conn.fetchval(f'SELECT status FROM "{schema}".wf_signals WHERE id = $1', hold)
            for hold in running_holds
        ]
        assert still_held == ["held", "held", "held"], still_held

    async def test_a_cancelled_hold_is_never_delivered(self, wake_schema: Any) -> None:
        """An operator cancel that resolves the hold before the wake arm reaches
        it wins: the hold keeps ``cancelled`` and the arm delivers nothing (a
        delivery over a resolved hold would push a wake the request
        retracted)."""
        from taskq.workflows.api._hitl import cancel_run_signals, sweep_child_joins

        conn, app = wake_schema
        assert_state_heartbeat_budget(app.deps)
        schema = app.deps.settings.schema_name
        child = await self._seed_child_flow(conn, schema, "succeeded")
        hold = await self._seed_join_hold(conn, schema, child)
        cancelled = await cancel_run_signals(
            conn,
            schema=schema,
            workflow_id=await conn.fetchval(
                f'SELECT workflow_id FROM "{schema}".wf_signals WHERE id = $1', hold
            ),
        )
        assert cancelled == 1

        assert await sweep_child_joins(app.deps.heartbeat_pool, render_workflow_sql(schema)) == 0
        status = await conn.fetchval(
            f'SELECT status FROM "{schema}".wf_signals WHERE id = $1', hold
        )
        assert status == "cancelled", status
