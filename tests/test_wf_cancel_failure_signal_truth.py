"""Failure-signal contract pins for workflow cancellation and loop deferral.

Pins four operational observability invariants:

1. ``loop.defer-terminal`` logs ``outcome="failed"`` only when the ordinary
   failure terminal actually committed, and logs ``outcome="fenced"`` when the
   exhaustion CAS was refused because another writer moved the row first.
2. ``taskq.cancel.notify_sent`` counts every ``pg_notify`` call fired across
   all cancel-notify producers (two channels per woken target).
3. ``worker/run.py::_terminalize_flow_operator_claim`` includes structured
   ``stage`` and ``acquire_timeout_s`` fields matching its sibling handlers.
4. ``_CancelController.run_post_tx`` catches ``ConcurrentLedgerFenceError``
   narrowly and re-queues the entry without burning ``heartbeat_failures``.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound.

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Any, cast
from unittest.mock import MagicMock

import asyncpg
import pytest
import structlog

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.exceptions import RetryAfter
from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, loop
from taskq.workflows.api import _runner_exit as exit_mod
from taskq.workflows.api._runner_loop import LoopOps
from taskq.workflows.ledger import claim_step_ledger
from tests._wf_fixtures import seed_flow, seed_running_node

# ── 1. the loop exhaust's echoed verdict ────────────────────────────────


@pytest.mark.integration
async def test_a_loop_exhaustion_whose_cas_held_is_not_logged_as_a_failure(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_exhaust_loop`` answering ``None`` from its CAS-loss exit writes
    nothing, so the record must not claim the node terminalised ``failed``."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="counter")
    await wf_conn.execute(f'UPDATE "{wf_schema}".jobs SET max_attempts = 1 WHERE id = $1', node_id)
    row = await wf_conn.fetchrow(
        f"SELECT locked_by_worker, attempt::int AS attempt, claim_epoch::int AS claim_epoch "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert row is not None and row["locked_by_worker"] is not None
    holder = JobId(row["locked_by_worker"])
    attempt = int(row["attempt"])
    claim_epoch = int(row["claim_epoch"])

    app = WorkflowApp()
    name = f"cancel_exhaust_signal_{node_id.hex[:8]}"

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext, _carry: object) -> object:
            return {}

        return build(loop("counter", _body, max_iterations=3))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    ledger = await claim_step_ledger(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="counter",
        map_index=None,
        attempt=attempt,
        claim_epoch=claim_epoch,
    )
    real_exhaust = LoopOps._exhaust_loop
    exhaust_called = False

    async def _cas_lost_exhaustion(self: Any, *args: Any, **kwargs: Any) -> Any:
        # Simulate another writer advancing the row's claim_epoch between
        # ``defer_row_law`` and ``_exhaust_loop`` so the real exhaust CAS loses
        # without mocking ``_exhaust_loop``'s return contract.
        nonlocal exhaust_called
        exhaust_called = True
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET claim_epoch = claim_epoch + 1 WHERE id = $1',
            node_id,
        )
        return await real_exhaust(self, *args, **kwargs)

    monkeypatch.setattr(LoopOps, "_exhaust_loop", _cas_lost_exhaustion)
    with structlog.testing.capture_logs() as logs:
        outcome = await runner._defer_loop_step(  # pyright: ignore[reportPrivateUsage]  # Why: the loop deferral's committed echo is the subject.
            flow_id,
            {"id": node_id, "step_key": "counter", "map_index": None},
            attempt,
            ledger.ledger_id,
            RetryAfter(timedelta(0), consume_budget=True),
            claim_epoch=claim_epoch,
            ledger_claimed_at=ledger.claimed_at,
        )

    assert exhaust_called, "the consuming deferral never reached its exhaustion door"
    records = [entry for entry in logs if entry.get("event") == "loop.defer-terminal"]
    assert records, f"loop.defer-terminal was never emitted: {[e['event'] for e in logs]}"
    assert records[0]["outcome"] != "failed", (
        "the exhaust CAS held and this driver wrote nothing, but the record "
        f"claims a committed outcome: {records[0]['outcome']!r}"
    )
    assert outcome == "fenced", (
        f"a CAS-refused exhaustion wrote nothing and must report 'fenced', got {outcome!r}"
    )


# ── 3. the dispatch door's terminal-failure record ──────────────────────


async def test_the_dispatch_door_names_the_settlement_stage_it_escaped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The settlement timeout's step and bound are the two facts that decide
    whether the row needs a retry or only its wake-up; the sibling records
    (``workflow-cancel-terminal-failed``, ``workflow-cancel-write-failed``)
    carry them as fields."""
    from unittest.mock import Mock

    from taskq.exceptions import tag_settlement_stage
    from taskq.worker import run as run_mod
    from tests._stub_job_row import make_job

    async def _timed_out(*args: object, **kwargs: object) -> None:
        exc = TimeoutError("finalize_node timed out after 30.0s")
        tag_settlement_stage(exc, "finalize_node")
        raise exc

    monkeypatch.setattr(run_mod, "terminalize_workflow_operator_cancel", _timed_out)
    deps = Mock()
    deps.settings.dispatcher_command_timeout = 30.0

    with structlog.testing.capture_logs() as logs:
        verdict = await run_mod._terminalize_flow_operator_claim(  # pyright: ignore[reportPrivateUsage]  # Why: the door's own failure arm is the subject.
            deps,
            new_uuid(),
            make_job(job_id=new_uuid(), actor="flow", attempt=1),
            failure_event="flow-operator-cancel-terminal-failed",
        )

    assert verdict is None
    records = [
        entry for entry in logs if entry.get("event") == "flow-operator-cancel-terminal-failed"
    ]
    assert records, f"the failure event was never emitted: {[e['event'] for e in logs]}"
    assert records[0].get("stage") == "finalize_node", (
        f"the record does not name the settlement step it escaped: {sorted(records[0])}"
    )
    assert records[0].get("acquire_timeout_s") == 30.0, (
        "the record does not carry the pool-checkout bound the step timed out "
        f"under: {sorted(records[0])}"
    )


# ── 4. the ladder drain's ordinary fence race ───────────────────────────


async def test_a_fence_race_in_the_ladder_drain_is_not_reported_as_a_tick_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``ConcurrentLedgerFenceError`` is documented as an ordinary race its
    owner catches per item. The ladder's post-tx drain is such an owner: a
    raise here becomes ``heartbeat-tick-unexpected-error`` (ERROR +
    traceback), increments ``heartbeat_failures``, and counts toward the
    threshold that calls ``isolate_self`` on every running job."""
    from unittest.mock import Mock

    from taskq.backend._protocol import Backend
    from taskq.worker.cancel import _CancelController
    from taskq.workflows.engine import ConcurrentLedgerFenceError

    deps = Mock()
    deps.settings.schema_name = "taskq"
    deps.settings.cancellation_grace_period = 30.0
    deps.settings.cleanup_grace_period = 10.0
    controller = _CancelController(deps, new_uuid(), cast(Any, MagicMock(spec=Backend)))

    async def _race(self: Any, *args: Any, **kwargs: Any) -> bool:
        raise ConcurrentLedgerFenceError(
            "the workflow ledger's cancelled terminal lost its exact claim "
            "(flow f, step 'counter', ledger l) to a concurrent fence; the "
            "transaction rolled back so recovery can retry"
        )

    monkeypatch.setattr(_CancelController, "_terminal_verdict", _race)
    job_id = new_uuid()
    controller._pending_abandons.append((job_id, None))  # pyright: ignore[reportPrivateUsage]  # Why: the unheld class is the drain's own queue shape.

    await controller.run_post_tx()

    assert list(controller._pending_abandons) == [(job_id, None)]  # pyright: ignore[reportPrivateUsage]  # Why: the entry stays re-armed for the next tick, exactly as the sweep's per-candidate catch leaves the row for the next pass.


async def test_a_fence_race_defers_only_its_own_entry_and_survives_a_later_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The raced entry is re-queued, not dropped and not retried in place.

    Two shapes the re-arm has to carry: the rest of this tick's queue still
    drains behind a race (a re-append-and-loop would re-pop the same entry on
    the same tick and never reach the others), and a later entry's ordinary
    failure — which still propagates — cannot take the raced entries with it.
    """
    from unittest.mock import Mock

    from taskq.backend._protocol import Backend
    from taskq.worker.cancel import _CancelController
    from taskq.workflows.engine import ConcurrentLedgerFenceError

    deps = Mock()
    deps.settings.schema_name = "taskq"
    deps.settings.cancellation_grace_period = 30.0
    deps.settings.cleanup_grace_period = 10.0
    controller = _CancelController(deps, new_uuid(), cast(Any, MagicMock(spec=Backend)))

    first, second, failing = new_uuid(), new_uuid(), new_uuid()
    seen: list[JobId] = []

    async def _verdict(self: Any, job_id: Any, *args: Any, **kwargs: Any) -> bool:
        seen.append(job_id)
        if job_id == failing:
            raise RuntimeError("the abandon write failed")
        raise ConcurrentLedgerFenceError(
            "the workflow ledger's cancelled terminal lost its exact claim "
            f"(job {job_id}) to a concurrent fence; the transaction rolled back"
        )

    monkeypatch.setattr(_CancelController, "_terminal_verdict", _verdict)
    controller._pending_abandons.extend(  # pyright: ignore[reportPrivateUsage]  # Why: the drain's own queue is the mechanism under test.
        [(first, None), (second, None), (failing, None)]
    )

    with pytest.raises(RuntimeError, match="the abandon write failed"):
        await controller.run_post_tx()

    assert seen == [first, second, failing], (
        f"a fence race ended the tick's drain before the rest of the queue ran: {seen}"
    )
    assert list(controller._pending_abandons) == [  # pyright: ignore[reportPrivateUsage]  # Why: the surviving queue IS the contract: every unresolved entry stays armed for the next tick.
        (failing, None),
        (first, None),
        (second, None),
    ]


# ── 2. the notify counter's declared unit ───────────────────────────────


async def test_the_notify_counter_counts_the_pg_notify_calls_it_declares(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``record_cancel_notify_sent`` is documented as "the number of
    ``pg_notify`` calls fired" for the cancel path; one target fires two
    (the fleet channel and the worker's own)."""
    calls: list[int] = []
    counted: list[int] = []

    async def _capture(conn: object, sql: str, *params: object) -> None:
        channels = params[0]
        assert isinstance(channels, list)
        calls.append(len(channels))

    monkeypatch.setattr(exit_mod, "fire_cancel_notify", _capture)
    monkeypatch.setattr(
        exit_mod,
        "record_cancel_notify_sent",
        lambda schema, count=1: counted.append(count),
    )

    class _Conn:
        async def execute(self, *args: object, **kwargs: object) -> None: ...

    class _Pool:
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            # Why: mirrors asyncpg.Pool.acquire, the seam the notifier checks out through.
            timeout: float | None = None,  # noqa: ASYNC109
        ) -> AsyncGenerator[_Conn]:
            yield _Conn()

    target = {
        "id": "11111111-1111-1111-1111-111111111111",
        "locked_by_worker": "22222222-2222-2222-2222-222222222222",
    }

    await exit_mod._notify_cancel_targets(  # pyright: ignore[reportPrivateUsage]  # Why: the producer's counter unit is the subject.
        schema="taskq", pool=_Pool(), targets=[target]
    )

    assert calls == [2], f"one target must knock two channels, got {calls}"
    assert sum(counted) == sum(calls), (
        "the counter is declared as the number of pg_notify calls fired, but it "
        f"advanced by {sum(counted)} while {sum(calls)} pg_notify calls fired"
    )


async def test_write_cancel_request_counts_the_pg_notify_calls_it_fires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``PostgresBackend.write_cancel_request`` fires two ``pg_notify`` calls
    (fleet + worker) for one running job and must bump
    ``taskq.cancel.notify_sent`` by that call count."""
    from unittest.mock import Mock

    from taskq.backend import postgres as pg_mod
    from taskq.backend.clock import SystemClock

    worker_id = new_uuid()
    job_id = new_uuid()
    calls: list[int] = []
    counted: list[int] = []

    class _Tx:
        async def __aenter__(self) -> _Tx:
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

    class _SingleConn:
        def transaction(self) -> _Tx:
            return _Tx()

        async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
            assert "is_workflow_excluded" in sql, (
                f"_SingleConn models the conditional-update read only; got {sql[:120]!r}"
            )
            return {
                "applied_status": "running",
                "locked_by_worker": worker_id,
                "is_workflow_excluded": False,
                "prev_status": "running",
                "step_key": None,
                "flow_ref": None,
            }

    @contextlib.asynccontextmanager
    async def _checkout(*args: object, **kwargs: object) -> AsyncGenerator[_SingleConn]:
        yield _SingleConn()

    async def _capture(conn: object, sql: str, *params: object) -> None:
        # "SELECT pg_notify($1, $2), pg_notify($3, $4)" -> 2 channel/payload pairs
        calls.append(len(params) // 2)

    monkeypatch.setattr(pg_mod, "_bounded_checkout", _checkout)
    monkeypatch.setattr(pg_mod, "_fire_cancel_notify", _capture)
    monkeypatch.setattr(
        pg_mod,
        "_record_cancel_notify_sent",
        lambda schema, count=1: counted.append(count),
    )

    deps = Mock()
    deps.settings.schema_name = "taskq"
    backend = pg_mod.PostgresBackend(
        deps=deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=10),
    )

    assert await backend.write_cancel_request(JobId(job_id), "stop") is True
    assert calls == [2], f"write_cancel_request must fire 2 pg_notify calls, got {calls}"
    assert sum(counted) == sum(calls), (
        "write_cancel_request bumped taskq.cancel.notify_sent by "
        f"{sum(counted)} while firing {sum(calls)} pg_notify calls"
    )


async def test_cancel_where_counts_the_pg_notify_calls_it_fires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``PostgresBackend.cancel_where`` fires two ``pg_notify`` calls per
    notified target and must bump ``taskq.cancel.notify_sent`` by that call
    count."""
    from unittest.mock import Mock

    from taskq.backend import postgres as pg_mod
    from taskq.backend._cancel_bulk import NotifyTarget
    from taskq.backend._protocol import BulkCancelResult, JobFilter
    from taskq.backend.clock import SystemClock

    calls: list[int] = []
    counted: list[int] = []

    class _Conn:
        async def execute(self, *args: object, **kwargs: object) -> None: ...

    @contextlib.asynccontextmanager
    async def _checkout(*args: object, **kwargs: object) -> AsyncGenerator[_Conn]:
        yield _Conn()

    async def _fake_cancel_where(
        *args: object, **kwargs: object
    ) -> tuple[BulkCancelResult, list[NotifyTarget]]:
        t1 = NotifyTarget(job_id=JobId(new_uuid()), worker_id=new_uuid())
        t2 = NotifyTarget(job_id=JobId(new_uuid()), worker_id=new_uuid())
        return (
            BulkCancelResult(
                cancelled_directly=0,
                cancel_requested=2,
                cancelled_ids=[],
                cancel_requested_ids=[t1.job_id, t2.job_id],
            ),
            [t1, t2],
        )

    async def _capture(conn: object, sql: str, *params: object) -> None:
        channels = params[0]
        assert isinstance(channels, list)
        calls.append(len(channels))

    monkeypatch.setattr(pg_mod, "_bounded_checkout", _checkout)
    monkeypatch.setattr(pg_mod, "_cancel_where", _fake_cancel_where)
    monkeypatch.setattr(pg_mod, "_fire_cancel_notify", _capture)
    monkeypatch.setattr(
        pg_mod,
        "_record_cancel_notify_sent",
        lambda schema, count=1: counted.append(count),
    )

    deps = Mock()
    deps.settings.schema_name = "taskq"
    deps.settings.event_writer_batch_size = 100
    deps.settings.event_writer_statement_timeout_ms = 5000
    backend = pg_mod.PostgresBackend(
        deps=deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=10),
    )

    await backend.cancel_where(JobFilter(queue="default"), "stop")
    assert calls == [4], f"2 bulk targets must fire 4 pg_notify calls, got {calls}"
    assert sum(counted) == sum(calls), (
        "cancel_where bumped taskq.cancel.notify_sent by "
        f"{sum(counted)} while firing {sum(calls)} pg_notify calls"
    )
