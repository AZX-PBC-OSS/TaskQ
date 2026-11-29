"""Shutdown phase bounded straggler join, late-answer retention, and RELEASING
summary ``entries`` accounting contracts.
"""

from __future__ import annotations

import asyncio
import gc
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
import structlog

from taskq._ids import new_uuid
from taskq.backend._protocol import Backend, JobId
from taskq.worker import (
    shutdown as shutdown_mod,  # pyright: ignore[reportPrivateImportUsage]  # Why: drain_local_queue_to_pending is patched through its defining module namespace.
)
from taskq.worker.shutdown import (
    _run_bounded,  # pyright: ignore[reportPrivateUsage]  # Why: the bounded straggler join is the private phase-budget helper's own contract.
    orchestrate_shutdown,
)
from tests.test_shutdown_orchestrator import (  # pyright: ignore[reportPrivateUsage]  # Why: reuses the orchestrator's shared unit harness.
    FakeActiveJobRegistry,
    FakeClock,
    _make_deps,
    _make_fake_active_job,
    _patch_clock,
    _worker_settings,
)

_JOB_ID = UUID("11111111-1111-1111-1111-111111111111")


@pytest.mark.load_sensitive
async def test_run_bounded_bounds_straggler_join_when_arm_absorbs_cancellation() -> None:
    """An arm that absorbs the deadline cancellation and keeps working cannot
    hold ``_run_bounded`` open past a small bounded join cap."""
    loop = asyncio.get_running_loop()
    budget = 0.02
    absorbed_work = 1.5
    entered = asyncio.Event()

    async def absorbs_one_cancel_then_works() -> str:
        try:
            entered.set()
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(absorbed_work)
        return "finished"

    task = asyncio.create_task(absorbs_one_cancel_then_works())
    await entered.wait()
    job_id = JobId(new_uuid())
    calls: dict[asyncio.Task[str], JobId] = {task: job_id}

    started = loop.time()
    try:
        with structlog.testing.capture_logs() as logs:
            result = await _run_bounded(calls, budget, phase="FORCING")
        elapsed = loop.time() - started
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert result == {}, f"a detached straggler must be absent from the result, got {result!r}"
    assert elapsed < 0.75, (
        f"_run_bounded returned after {elapsed:.3f}s for a {budget}s phase budget "
        "(an arm that absorbed the deadline cancellation kept the phase alive)"
    )
    detached = [
        entry for entry in logs if entry.get("event") == "shutdown-phase-straggler-detached"
    ]
    assert len(detached) == 1, f"the detachment must be observable exactly once: {logs!r}"
    assert detached[0]["log_level"] == "warning"
    assert detached[0]["phase"] == "FORCING"
    assert detached[0]["detached"] == 1
    assert detached[0]["job_ids"] == [str(job_id)]


@pytest.mark.load_sensitive
async def test_run_bounded_bounds_the_external_cancellation_join_behind_a_stalled_arm() -> None:
    """An arm that absorbs the orchestrator's OWN cancellation and keeps
    working cannot hold the orchestrator open.

    The phase-budget path is not the only unbounded join this helper had: when
    the orchestrator itself is cancelled, it delivers the cancel into the
    per-entry tasks and waits for them, and an arm that absorbs the first
    ``CancelledError`` (``worker/cancel.py::hydrate_operator_record`` retries
    its read) used to hold that wait open for up to
    ``2 * dispatcher_command_timeout``. A cancellation that arrives during a
    deploy must end the orchestrator, so the join is bounded by the same grace:
    the stalled entry is detached and the cancellation is re-raised.
    """
    loop = asyncio.get_running_loop()
    absorbed_work = 1.5
    entered = asyncio.Event()

    async def absorbs_one_cancel_then_works() -> str:
        entered.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(absorbed_work)
        return "finished"

    task = asyncio.create_task(absorbs_one_cancel_then_works())
    await entered.wait()
    calls: dict[asyncio.Task[str], JobId] = {task: JobId(new_uuid())}
    phase = asyncio.create_task(_run_bounded(calls, 30.0, phase="FORCING"))
    # Let the phase reach its ``asyncio.wait`` before the cancellation lands.
    await asyncio.sleep(0.01)

    started = loop.time()
    try:
        phase.cancel()
        with pytest.raises(asyncio.CancelledError):
            await phase
        elapsed = loop.time() - started
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert elapsed < 0.75, (
        f"the orchestrator's cancellation took {elapsed:.3f}s to propagate past a "
        f"stalled absorbing arm (it absorbed {absorbed_work}s of work); the "
        "cancellation must not wait on it"
    )


async def test_run_bounded_collects_late_answer_finished_during_bounded_join() -> None:
    """An arm that finishes normally during the bounded straggler join must be
    retained in the returned map instead of misreported as unprobed/unsettled."""
    job_id = JobId(new_uuid())
    entered = asyncio.Event()

    async def absorbs_cancel_and_answers_immediately() -> str:
        try:
            entered.set()
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            return "answered"
        return "unexpected"

    task = asyncio.create_task(absorbs_cancel_and_answers_immediately())
    await entered.wait()
    calls: dict[asyncio.Task[str], JobId] = {task: job_id}

    result = await _run_bounded(calls, 0.01, phase="RELEASING")
    assert result == {job_id: "answered"}, (
        f"an arm that answered during the bounded join was discarded: {result!r}"
    )


async def test_detached_straggler_failure_is_retrieved_without_an_asyncio_warning() -> None:
    """A straggler that fails after detachment must not produce asyncio's
    ``Task exception was never retrieved`` report.

    The phase has returned by then, so its result mapping cannot consume the
    exception. The detached task's done-callback owns that outcome instead.
    """
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    fail_now = asyncio.Event()

    async def absorbs_cancel_then_fails() -> str:
        try:
            entered.set()
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await fail_now.wait()
        raise RuntimeError("late detached failure")

    task = asyncio.create_task(absorbs_cancel_then_fails())
    await entered.wait()
    calls: dict[asyncio.Task[str], JobId] = {task: JobId(new_uuid())}
    contexts: list[dict[str, Any]] = []
    previous_handler = loop.get_exception_handler()
    cleanup_task: asyncio.Task[str] | None = task
    loop.set_exception_handler(lambda _loop, context: contexts.append(context))
    try:
        assert await _run_bounded(calls, 0.01, phase="FORCING") == {}
        fail_now.set()
        # asyncio.wait observes completion WITHOUT retrieving the exception.
        await asyncio.wait({task}, timeout=1.0)
        assert task.done(), "the detached arm did not finish after it was released"
        # Run the done callback, then drop every reference to the task. Only
        # that path lets asyncio report an outcome nobody consumed; awaiting
        # the task here would make this assertion pass without the production
        # callback under test.
        await asyncio.sleep(0)
        del task, calls
        cleanup_task = None
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous_handler)
        if cleanup_task is not None and not cleanup_task.done():
            cleanup_task.cancel()
            await asyncio.gather(cleanup_task, return_exceptions=True)

    unretrieved = [
        context
        for context in contexts
        if context.get("message") == "Task exception was never retrieved"
    ]
    assert unretrieved == [], f"the detached outcome was never consumed: {unretrieved!r}"


async def test_releasing_shutdown_phase_summary_emits_entries_matching_partition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The RELEASING summary emits ``entries`` so
    ``released + noop + cancelled + unsettled == entries`` is verifiable from the log."""
    job = _make_fake_active_job(job_id=_JOB_ID)
    registry = FakeActiveJobRegistry([job])
    settings = _worker_settings(cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _make_deps(registry=registry, settings=settings)

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(return_value="scheduled")
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))
    _patch_clock(monkeypatch, FakeClock(), Mock())

    with structlog.testing.capture_logs() as logs:
        rc = await orchestrate_shutdown(
            deps,
            deps.settings,
            new_uuid(),
            asyncio.Event(),
            None,
            backend=backend,
        )
    assert rc == 0

    records = cast(
        "list[dict[str, Any]]",
        [entry for entry in logs if entry.get("event") == "shutdown-phase"],
    )
    summaries = [
        entry for entry in records if entry.get("phase") == "RELEASING" and "unsettled" in entry
    ]
    assert len(summaries) == 1, f"expected one RELEASING summary: {records}"
    summary = summaries[0]
    assert "entries" in summary, (
        f"RELEASING summary must emit `entries` beside the partition buckets: {sorted(summary)}"
    )
    assert summary["entries"] == 1
    assert (
        summary["released"] + summary["noop"] + summary["cancelled"] + summary["unsettled"]
        == summary["entries"]
    )
