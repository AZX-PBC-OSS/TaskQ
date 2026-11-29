"""The shutdown's phase summaries must account for every entry they started.

Both bounded phases close with a single ``shutdown-phase`` record, and those
records are the only account of what happened to each registered entry:

* ``RELEASING`` reports ``released`` / ``noop`` / ``cancelled`` / ``unsettled``.
  They partition the entries the phase started — an entry whose write did not
  answer (a detached cancellation, a PG failure, an expired budget) is
  ``unsettled``, never silently settled; ``noop`` means the row was cleanly
  fenced by another writer, and one entry never contributes two dispositions.
* ``FORCING`` reports ``unprobed`` / ``probes_failed`` beside its deliveries, so
  a phase that never ran its row-side probes cannot read as one that ran them
  and found nothing.

Each test drives the real ``orchestrate_shutdown``; only the backend, the pool
and the workflow seam are doubled (the true external boundaries).
"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import asyncpg
import pytest
import structlog

from taskq._ids import new_uuid
from taskq.backend._protocol import Backend
from taskq.context import CancelOrigin
from taskq.worker import (
    shutdown as shutdown_mod,  # pyright: ignore[reportPrivateImportUsage]  # Why: the orchestrator and its drain helper are patched through the module namespace they are looked up in.
)
from taskq.worker._wf_seam import WorkflowCancelVerdict
from taskq.worker.shutdown import orchestrate_shutdown
from tests.test_shutdown_orchestrator import (  # pyright: ignore[reportPrivateUsage]  # Why: the orchestrator's shared unit harness (fake clock, deps, active-job factory) - one implementation, reused rather than copied.
    FakeActiveJobRegistry,
    FakeClock,
    _make_deps,
    _make_fake_active_job,
    _patch_clock,
    _worker_settings,
)

_JOB_ID = UUID("11111111-1111-1111-1111-111111111111")


def _releasing_summary(logs: list[dict[str, Any]]) -> dict[str, Any]:
    for entry in logs:
        if (
            entry.get("event") == "shutdown-phase"
            and entry.get("phase") == "RELEASING"
            and "unsettled" in entry
        ):
            return entry
    raise AssertionError(f"no RELEASING summary was emitted: {[e.get('event') for e in logs]}")


def _assert_single_disposition(
    logs: list[dict[str, Any]], *, bucket: str, entries: int
) -> dict[str, Any]:
    """The summary reports *entries* entries, *bucket* of them in one field."""
    summary = _releasing_summary(logs)
    counted = sum(
        int(summary.get(key, 0) or 0) for key in ("released", "noop", "cancelled", "unsettled")
    )
    assert counted == entries, (
        f"the RELEASING summary reports {counted} dispositions for {entries} entries: "
        f"released={summary.get('released')} noop={summary.get('noop')} "
        f"cancelled={summary.get('cancelled')} unsettled={summary.get('unsettled')}"
    )
    assert summary[bucket] == entries, (
        f"the entry belongs in {bucket!r}, the summary reports: "
        f"released={summary.get('released')} noop={summary.get('noop')} "
        f"cancelled={summary.get('cancelled')} unsettled={summary.get('unsettled')}"
    )
    return summary


async def test_a_failed_release_write_is_counted_as_unsettled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A PG failure in the release write leaves the row running and locked.

    The arm logs ``release-pg-write-failed`` and never retries (the
    lease-expiry sweep owns the row), so the entry's row is still running under
    a dying process: the summary must say so rather than count it as settled.
    """
    job = _make_fake_active_job(job_id=_JOB_ID)
    registry = FakeActiveJobRegistry([job])
    settings = _worker_settings(cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _make_deps(registry=registry, settings=settings)

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(
        side_effect=asyncpg.PostgresConnectionError("worker pool is gone")
    )
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))

    _patch_clock(monkeypatch, FakeClock(), Mock())

    with structlog.testing.capture_logs() as logs:
        assert (
            await orchestrate_shutdown(
                deps,
                deps.settings,
                new_uuid(),
                asyncio.Event(),
                None,
                backend=backend,
            )
            == 0
        )

    assert [entry for entry in logs if entry.get("event") == "release-pg-write-failed"], (
        f"the release failure was not logged: {[e.get('event') for e in logs]}"
    )
    assert backend.mark_interrupted.call_count == 1
    _assert_single_disposition(logs, bucket="unsettled", entries=1)


async def test_a_release_cut_by_the_orchestrators_cancellation_is_accounted_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An entry whose release write was cut mid-flight is not a settled entry.

    The orchestrator is cancelled while ``mark_interrupted`` is in flight; the
    per-entry arm absorbs the cancellation (its shielded write is detached), so
    the phase completes — but the entry's row was not released, not fenced and
    not cancelled by the phase, so its fate is unknown when the summary is
    written.
    """
    job = _make_fake_active_job(job_id=_JOB_ID)
    registry = FakeActiveJobRegistry([job])
    settings = _worker_settings(cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _make_deps(registry=registry, settings=settings)

    write_entered = asyncio.Event()
    release_write = asyncio.Event()

    async def _blocked_release(*args: object, **kwargs: object) -> str:
        write_entered.set()
        await release_write.wait()
        return "scheduled"

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(side_effect=_blocked_release)
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))

    _patch_clock(monkeypatch, FakeClock(), Mock())

    with structlog.testing.capture_logs() as logs:
        orchestrator = asyncio.create_task(
            orchestrate_shutdown(
                deps,
                deps.settings,
                new_uuid(),
                asyncio.Event(),
                None,
                backend=backend,
            )
        )
        try:
            await asyncio.wait_for(write_entered.wait(), 5.0)
            orchestrator.cancel()
            assert await asyncio.wait_for(orchestrator, 5.0) == 0
        finally:
            # Let the detached write finish so the test leaves nothing pending.
            release_write.set()
            await asyncio.sleep(0.05)

        absorbed = [
            entry for entry in logs if entry.get("event") == "shutdown-phase-cancel-absorbed"
        ]
        assert absorbed, (
            f"the absorbed cancellation was not reported: {[e.get('event') for e in logs]}"
        )
        assert absorbed[0]["phase"] == "RELEASING", (
            f"the absorbed-cancellation record must name the phase it happened in: {absorbed[0]!r}"
        )
        _assert_single_disposition(logs, bucket="unsettled", entries=1)


async def test_an_operator_entry_fenced_by_a_peer_is_still_accounted_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A peer already owned the workflow node's terminal: a clean refusal.

    The workflow seam answers ``FENCED`` (a peer owns the row, or its terminal
    already committed), which is the healthy outcome of the race the phase
    documents — not a write that did not answer.
    """
    job = _make_fake_active_job(job_id=_JOB_ID)
    job.workflow_claim = True
    job.cancel_origin = CancelOrigin.OPERATOR
    registry = FakeActiveJobRegistry([job])
    settings = _worker_settings(cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _make_deps(registry=registry, settings=settings)
    deps.workflow_execution_capable = True

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(return_value="scheduled")
    backend.mark_cancelled = AsyncMock(return_value=True)
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))
    seam = AsyncMock(return_value=WorkflowCancelVerdict.FENCED)
    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", seam)

    _patch_clock(monkeypatch, FakeClock(), Mock())

    with structlog.testing.capture_logs() as logs:
        assert (
            await orchestrate_shutdown(
                deps,
                deps.settings,
                new_uuid(),
                asyncio.Event(),
                None,
                backend=backend,
            )
            == 0
        )

    # The engine owned the terminal; the generic writer must not run.
    assert seam.await_count == 1
    assert backend.mark_cancelled.call_count == 0
    _assert_single_disposition(logs, bucket="noop", entries=1)


async def test_an_operator_entry_whose_terminal_did_not_answer_is_unsettled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A workflow claim's failed terminal is not a clean refusal.

    The seam raised (a pool or statement failure): the row is still the
    operator's to cancel and nothing wrote it. Reporting it as ``noop`` would
    claim a peer owns a row nobody settled.
    """
    job = _make_fake_active_job(job_id=_JOB_ID)
    job.workflow_claim = True
    job.cancel_origin = CancelOrigin.OPERATOR
    registry = FakeActiveJobRegistry([job])
    settings = _worker_settings(cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _make_deps(registry=registry, settings=settings)
    deps.workflow_execution_capable = True
    deps.settings.dispatcher_command_timeout = 5.0

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(return_value="scheduled")
    backend.mark_cancelled = AsyncMock(return_value=True)
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))

    async def _boom(*args: object, **kwargs: object) -> WorkflowCancelVerdict:
        raise asyncpg.PostgresConnectionError("worker pool is gone")

    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", _boom)

    _patch_clock(monkeypatch, FakeClock(), Mock())

    with structlog.testing.capture_logs() as logs:
        assert (
            await orchestrate_shutdown(
                deps,
                deps.settings,
                new_uuid(),
                asyncio.Event(),
                None,
                backend=backend,
            )
            == 0
        )

    assert [entry for entry in logs if entry.get("event") == "workflow-cancel-write-failed"]
    # The generic writer is not the workflow row's owner: nothing else wrote.
    assert backend.mark_cancelled.call_count == 0
    _assert_single_disposition(logs, bucket="unsettled", entries=1)


async def test_the_releasing_account_partitions_every_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The SIGTERM-first ordering: the row's operator mark fences the release.

    ``mark_interrupted`` no-ops because the row carries the operator's mark
    (the shutdown stamped SHUTDOWN first, the operator's request landed on the
    row afterwards). The phase writes the operator's own verdict, so the entry
    is ``cancelled`` — one disposition, never a ``noop`` beside it.
    """
    job = _make_fake_active_job(job_id=_JOB_ID)
    job.workflow_claim = True
    job.cancel_origin = CancelOrigin.SHUTDOWN
    registry = FakeActiveJobRegistry([job])
    settings = _worker_settings(cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _make_deps(registry=registry, settings=settings)
    deps.workflow_execution_capable = True

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    # The row carries the operator's mark: the shutdown's own release is fenced.
    backend.mark_interrupted = AsyncMock(return_value="noop")
    backend.mark_cancelled = AsyncMock(return_value=True)
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))
    seam = AsyncMock(return_value=WorkflowCancelVerdict.APPLIED)
    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", seam)

    _patch_clock(monkeypatch, FakeClock(), Mock())

    with structlog.testing.capture_logs() as logs:
        assert (
            await orchestrate_shutdown(
                deps,
                deps.settings,
                new_uuid(),
                asyncio.Event(),
                None,
                backend=backend,
            )
            == 0
        )

    assert seam.await_count == 1
    _assert_single_disposition(logs, bucket="cancelled", entries=1)


async def test_a_release_that_outlives_the_budget_is_counted_as_unsettled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The budget-expiry path: the phase closed before the write answered."""
    job = _make_fake_active_job(job_id=_JOB_ID)
    registry = FakeActiveJobRegistry([job])
    settings = _worker_settings(cancellation_grace=0.0, cleanup_grace=0.0, termination_grace=10.0)
    deps = _make_deps(registry=registry, settings=settings)

    release_write = asyncio.Event()

    async def _hung_release(*args: object, **kwargs: object) -> str:
        await release_write.wait()
        return "scheduled"

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(side_effect=_hung_release)
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))

    clock = FakeClock()
    _patch_clock(monkeypatch, clock, Mock())
    # 50ms of the 10s budget left when the release phase starts: the real
    # asyncio.wait timeout (the fake clock only replaces sleep/time).
    deps.shutdown_started_at = clock.time_val - 9.95

    with structlog.testing.capture_logs() as logs:
        try:
            assert (
                await orchestrate_shutdown(
                    deps,
                    deps.settings,
                    new_uuid(),
                    asyncio.Event(),
                    None,
                    backend=backend,
                )
                == 0
            )
        finally:
            release_write.set()
            await asyncio.sleep(0.05)

    _assert_single_disposition(logs, bucket="unsettled", entries=1)


def _forcing_summary(logs: list[dict[str, Any]]) -> dict[str, Any]:
    for entry in logs:
        if (
            entry.get("event") == "shutdown-phase"
            and entry.get("phase") == "FORCING"
            and "deliveries_delivered" in entry
        ):
            return entry
    raise AssertionError(f"no FORCING summary was emitted: {[e.get('event') for e in logs]}")


async def _run_forcing_phase(
    monkeypatch: pytest.MonkeyPatch,
    *,
    started_at: float | None,
    clock_start: float,
) -> tuple[list[Any], AsyncMock]:
    """One real ``orchestrate_shutdown`` run over a single registered entry."""
    registry = FakeActiveJobRegistry([_make_fake_active_job(job_id=_JOB_ID)])
    deps = _make_deps(registry=registry, settings=_worker_settings(cancellation_grace=0.0))
    if started_at is not None:
        # An already-expired termination budget: the shutdown's own clock is
        # what ``_phase_budget`` counts down from, so a start stamped long
        # ago is the state a phase that overran its graces reaches.
        deps.shutdown_started_at = started_at

    backend = AsyncMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(return_value="scheduled")
    backend.mark_abandoned = AsyncMock(return_value=True)
    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", AsyncMock(return_value=0))

    _patch_clock(monkeypatch, FakeClock(start=clock_start), Mock())

    with structlog.testing.capture_logs() as logs:
        assert (
            await orchestrate_shutdown(
                deps, deps.settings, new_uuid(), asyncio.Event(), None, backend=backend
            )
            == 0
        )
    return logs, backend


async def test_an_exhausted_forcing_budget_is_not_a_completed_forcing_phase(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A forcing phase that never ran its probes must not read as one that did.

    ``_run_bounded`` cancels freshly created probe tasks before their first
    step when the remaining budget is exhausted and returns an empty result.
    Without an explicit ``unprobed`` count the FORCING summary is identical to
    a phase where every probe ran and answered — so an unobserved operator
    cancel on those rows is never stamped and nothing in the record says so.
    """
    healthy_logs, healthy_backend = await _run_forcing_phase(
        monkeypatch, started_at=None, clock_start=0.0
    )
    assert healthy_backend.write_cancel_escalation.call_count == 1, (
        "the healthy run must actually probe: "
        f"{healthy_backend.write_cancel_escalation.call_count} escalation writes"
    )

    exhausted_logs, exhausted_backend = await _run_forcing_phase(
        monkeypatch, started_at=0.0, clock_start=1_000.0
    )
    assert exhausted_backend.write_cancel_escalation.call_count == 0, (
        "the exhausted run must skip every probe: "
        f"{exhausted_backend.write_cancel_escalation.call_count} escalation writes"
    )

    healthy = _forcing_summary(healthy_logs)
    exhausted = _forcing_summary(exhausted_logs)
    assert healthy["unprobed"] == 0, healthy
    assert exhausted["unprobed"] == 1, exhausted
    assert healthy["probes_failed"] == 0
    assert exhausted["probes_failed"] == 0
