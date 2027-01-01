"""Tests for taskq._shield's two cancellation shapes.

``shield_with_retrieval`` must be byte-for-byte asyncio.shield on the
non-cancelled path (result returned, inner exception re-raised to the caller)
and must, when a cancellation detaches the inner task, retrieve that detached
outcome - logging an inner failure instead of leaving asyncio to report
"Task exception was never retrieved" (the lost-infra-signal bug measured
during the reconnect-storm campaign: 2 unretrieved exceptions per
double-cancel).

``shield_until_complete`` is the opposite ownership: the operation finishes
before the caller's cancellation is re-raised, so a write that is its row's
only writer still lands before the teardown that closes its pool.
"""

import asyncio
import contextlib
import gc
from collections.abc import Awaitable
from types import SimpleNamespace

import pytest
import structlog
from pydantic import BaseModel

import taskq._shield as _shield_impl
import taskq.shield as public_shield
from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.shield import shield_until_complete, shield_with_retrieval
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.cancel import ActiveJobRegistry, _CancelController
from taskq.worker.shutdown import ShutdownPhase


def test_public_module_reexports_both_shield_helpers() -> None:
    """The documented module exposes the tested implementation unchanged."""
    assert public_shield.__all__ == ["shield_until_complete", "shield_with_retrieval"]
    assert public_shield.shield_until_complete is _shield_impl.shield_until_complete
    assert public_shield.shield_with_retrieval is _shield_impl.shield_with_retrieval


class _SeedPayload(BaseModel):
    """Minimal payload model for the abandon seed's JobContext."""


def _abandon_seed_ctx(job_id: JobId) -> JobContext[_SeedPayload]:
    """Mint a minimal JobContext for a seeded abandon-queue entry."""
    from datetime import UTC, datetime

    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend

    return JobContext(
        job_id=job_id,
        actor="abandon-seed",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=new_uuid(),
        payload=_SeedPayload(),
        jobs=SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=None,
            backend=InMemoryBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC))),
        ),
        log=structlog.get_logger("taskq.test"),
    )


def _install_capture_handler() -> tuple[list[dict[str, object]], object]:
    """Install a loop exception handler capturing un-retrieved-exception
    reports; return (captured contexts, previous handler to restore).
    """
    calls: list[dict[str, object]] = []
    loop = asyncio.get_running_loop()

    def handler(loop: object, context: dict[str, object]) -> None:
        calls.append(context)

    prev = loop.set_exception_handler(handler)
    return calls, prev


async def _drive_site(inner: Awaitable[object]) -> None:
    """Simulate a consumer terminal-write site: the first cancel is already
    being handled; the shielded write below eats the second one.
    """
    try:
        await asyncio.sleep(3600)
    except asyncio.CancelledError:
        try:
            await shield_with_retrieval(inner)
        finally:
            raise


class TestNonCancelledPath:
    async def test_result_is_returned(self) -> None:
        """Inner success: the result is awaited normally."""

        async def inner() -> int:
            await asyncio.sleep(0)
            return 42

        assert await shield_with_retrieval(inner()) == 42

    async def test_inner_exception_reraises_to_caller(self) -> None:
        """Inner failure with no cancellation: shield semantics - the
        exception propagates to the awaiting caller, unchanged.
        """

        async def inner() -> None:
            raise ValueError("boom")

        with pytest.raises(ValueError, match="boom"):
            await shield_with_retrieval(inner())

    async def test_inner_failure_on_normal_path_is_not_detached_logged(self) -> None:
        """When the caller receives the inner exception directly, no
        detached-retrieval warning is logged (the callback only attaches on
        the cancellation path - no duplicate reporting).
        """

        async def inner() -> None:
            raise ValueError("boom")

        with structlog.testing.capture_logs() as logs:
            with contextlib.suppress(ValueError):
                await shield_with_retrieval(inner())
            await asyncio.sleep(0)

        assert not any(e["event"] == "shield-detached-task-failed" for e in logs)


class TestShieldUntilComplete:
    """``shield_until_complete`` keeps the caller's ownership of the work.

    ``shield_with_retrieval`` detaches; this one must not. A pre-registration
    release is the only writer its row will ever get, and the teardown that
    closes its pool is ordered after the caller that awaits it.
    """

    async def test_cancellation_waits_for_the_inner_operation(self) -> None:
        """A cancel is held until the work finishes, then re-raised untouched."""
        started = asyncio.Event()
        release = asyncio.Event()
        finished = False

        async def inner() -> int:
            nonlocal finished
            started.set()
            await release.wait()
            finished = True
            return 1

        async def site() -> int:
            return await shield_until_complete(inner())

        task = asyncio.create_task(site())
        await started.wait()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(task), timeout=0.1)
        assert not task.done(), "the cancellation detached the operation instead of owning it"
        assert not finished

        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)
        assert finished
        assert task.cancelled()

    async def test_inner_failure_after_cancellation_is_logged_not_raised(self) -> None:
        """The absorbed failure is retrieved and logged; the caller stays cancelled."""
        started = asyncio.Event()
        release = asyncio.Event()

        async def inner() -> None:
            started.set()
            await release.wait()
            raise RuntimeError("pg went down mid-release")

        async def site() -> None:
            await shield_until_complete(inner())

        with structlog.testing.capture_logs() as logs:
            task = asyncio.create_task(site())
            await started.wait()
            task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=2.0)
            for _ in range(5):
                await asyncio.sleep(0)

        assert task.cancelled()
        held = [e for e in logs if e["event"] == "shield-held-task-failed"]
        assert len(held) == 1
        assert held[0]["error_type"] == "RuntimeError"
        assert "pg went down mid-release" in str(held[0]["error"])
        assert not any(e["event"] == "shield-detached-task-failed" for e in logs), (
            "a held write's failure was reported as a detached one: the caller "
            "waited for this write before re-raising, so the row's only writer "
            "failed rather than being abandoned"
        )

    async def test_repeated_cancellation_still_waits_for_the_inner_operation(self) -> None:
        """A second cancel cannot cut through the ownership hold."""
        started = asyncio.Event()
        release = asyncio.Event()
        finished = False

        async def inner() -> None:
            nonlocal finished
            started.set()
            await release.wait()
            finished = True

        task = asyncio.create_task(shield_until_complete(inner()))
        await started.wait()
        task.cancel("first stop")
        await asyncio.sleep(0)
        task.cancel("second stop")
        await asyncio.sleep(0)
        assert not task.done(), "repeated cancellation detached the held operation"
        assert not finished

        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)
        assert finished
        assert task.cancelled()

    async def test_taskgroup_join_waits_for_the_held_operation(self) -> None:
        """The join that precedes the pool close cannot finish without it.

        ``_main`` runs the consumer loops as ``TaskGroup`` children and closes
        the role pools only after the group exits. A child that finishes its
        work after being cancelled is what makes that ordering cover the
        release; a detached release would let the group exit first.
        """
        release = asyncio.Event()
        started = asyncio.Event()

        async def child() -> None:
            async def operation() -> None:
                started.set()
                await release.wait()

            await shield_until_complete(operation())

        async def crashing_sibling() -> None:
            await started.wait()
            raise RuntimeError("sibling crash aborts the group")

        async def host() -> None:
            with pytest.raises(ExceptionGroup):
                async with asyncio.TaskGroup() as group:
                    group.create_task(child())
                    group.create_task(crashing_sibling())

        host_task = asyncio.create_task(host())
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(host_task), timeout=0.25)
        assert not host_task.done(), (
            "the group exited without waiting for the operation it cancelled"
        )

        release.set()
        await asyncio.wait_for(host_task, timeout=2.0)

    async def test_result_is_returned_without_cancellation(self) -> None:
        async def inner() -> int:
            await asyncio.sleep(0)
            return 42

        assert await shield_until_complete(inner()) == 42

    async def test_inner_exception_reraises_without_cancellation(self) -> None:
        async def inner() -> None:
            raise ValueError("boom")

        with pytest.raises(ValueError, match="boom"):
            await shield_until_complete(inner())


class TestCancellationPath:
    async def test_outer_cancel_raises_and_inner_keeps_running(self) -> None:
        """First cancel during the shielded await: the caller sees
        CancelledError and the inner coroutine keeps running to completion
        (plain shield semantics preserved).
        """
        inner_finished = False
        release = asyncio.Event()

        async def inner() -> None:
            nonlocal inner_finished
            await release.wait()
            inner_finished = True

        async def site() -> None:
            await shield_with_retrieval(inner())

        task = asyncio.create_task(site())
        await asyncio.sleep(0)
        task.cancel("first cancel")
        with contextlib.suppress(asyncio.CancelledError):
            await task

        assert not inner_finished
        release.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert inner_finished

    async def test_double_cancel_inner_failure_is_logged_not_lost(self) -> None:
        """The campaign scenario: a second CancelledError lands while the
        detached inner write is still running, and the inner write FAILS.

        The failure must be logged (shield-detached-task-failed) and must
        not surface as asyncio's "Task exception was never retrieved".
        """
        started = asyncio.Event()
        release = asyncio.Event()
        ran_detached = False

        async def inner_write() -> None:
            nonlocal ran_detached
            started.set()
            await release.wait()
            ran_detached = True
            raise RuntimeError("pg went down mid-write")

        calls, prev_handler = _install_capture_handler()
        try:
            with structlog.testing.capture_logs() as logs:
                sim = asyncio.create_task(_drive_site(inner_write()))
                await asyncio.sleep(0)
                sim.cancel("first cancel")
                # Cancel lands on the actor-body sleep; the handler then
                # enters the shielded write, which starts the inner task.
                await started.wait()
                await asyncio.sleep(0)
                sim.cancel("second cancel")
                with contextlib.suppress(asyncio.CancelledError):
                    await sim

                # Detached inner still running here. Let it fail, then give
                # the done-callback a chance to run and retrieve it.
                release.set()
                for _ in range(5):
                    await asyncio.sleep(0)

                assert ran_detached
                detached = [e for e in logs if e["event"] == "shield-detached-task-failed"]
                assert len(detached) == 1
                assert detached[0]["error_type"] == "RuntimeError"
                assert "pg went down mid-write" in str(detached[0]["error"])

            # Nothing was left for the GC to report as unretrieved.
            gc.collect()
            await asyncio.sleep(0)
            assert not any("never retrieved" in str(c.get("message", "")) for c in calls), (
                f"unretrieved-task report reached the loop handler: {calls}"
            )
        finally:
            asyncio.get_running_loop().set_exception_handler(prev_handler)

    async def test_double_cancel_inner_success_is_silent(self) -> None:
        """Detached inner that eventually SUCCEEDS: no warning (success is
        superseded by the cancellation handling, nothing to retrieve).
        """
        started = asyncio.Event()
        release = asyncio.Event()

        async def inner_write() -> None:
            started.set()
            await release.wait()

        with structlog.testing.capture_logs() as logs:
            sim = asyncio.create_task(_drive_site(inner_write()))
            await asyncio.sleep(0)
            sim.cancel("first cancel")
            await started.wait()
            await asyncio.sleep(0)
            sim.cancel("second cancel")
            with contextlib.suppress(asyncio.CancelledError):
                await sim
            release.set()
            for _ in range(5):
                await asyncio.sleep(0)

        assert not any(e["event"] == "shield-detached-task-failed" for e in logs)


class TestCancelAbandonSite:
    """The ``run_post_tx`` abandon site (``taskq.worker.cancel``).

    ``mark_abandoned`` ran under plain ``asyncio.shield`` - the one shield
    site the reconnect-storm campaign's conversion pass skipped - so a
    double cancel (shutdown racing the force-cancel escalation) detached a
    failing PG write that nobody retrieved. The test drives the REAL
    controller: a first cancel (heartbeat tick body) hands control to
    ``run_post_tx`` via its always-run contract; the second cancel lands on
    the shielded abandon write itself.
    """

    async def test_double_cancel_abandon_failure_is_logged_not_lost(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        ran_detached = False

        class _FailingBackend:
            async def mark_abandoned(self, job_id: JobId) -> bool:
                nonlocal ran_detached
                started.set()
                await release.wait()
                ran_detached = True
                raise RuntimeError("pg went down mid-abandon")

        deps = SimpleNamespace(
            settings=SimpleNamespace(
                schema_name="jobs",
                cancellation_grace_period=0.0,
                cleanup_grace_period=0.0,
                heartbeat_interval=5.0,
            ),
            active_jobs=ActiveJobRegistry(),
            # run_post_tx renews the heartbeat loop's detector-2 stamp
            # between abandon round trips (the same discipline as the
            # in-tx escalation drain), so the stub carries a liveness
            # registry alongside the grace fields.
            liveness=LoopLiveness(),
            # The drain's shutdown handover reads the orchestration phase
            # to pick the held abandon's verdict (mark_cancelled under an
            # active orchestration, mark_abandoned otherwise); none keeps
            # the ladder's own terminal here.
            shutdown_phase=ShutdownPhase.NONE,
            # The workflow-aware cancel route's gate: this shell is vanilla
            # (a production WorkerDeps always carries the boot-resolved
            # capability), so the generic writers own every row.
            workflow_execution_capable=False,
        )
        controller = _CancelController(
            deps,  # pyright: ignore[reportArgumentType]  # Why: run_post_tx only touches settings' grace fields, active_jobs, liveness, and the orchestration phase, all stubbed above
            new_uuid(),
            _FailingBackend(),  # pyright: ignore[reportArgumentType]  # Why: only mark_abandoned is called on the abandon path
        )
        # The queue carries (job_id, entry) pairs (issue 461): the drain's
        # delivery and deregister are scoped to the attempt the tick
        # queued. The seed mirrors the production shape: the entry is
        # registered in the live registry, exactly as a queued tick's
        # phase-3 arm leaves it.
        seeded_job_id = JobId(new_uuid())
        seeded_dummy = asyncio.create_task(asyncio.sleep(3600), name="abandon-seed-dummy")
        seeded_entry = await deps.active_jobs.register(
            seeded_job_id, seeded_dummy, _abandon_seed_ctx(seeded_job_id)
        )
        controller._pending_abandons.append((seeded_job_id, seeded_entry))  # pyright: ignore[reportPrivateUsage]  # Why: run_in_tx queues abandons from a PG tick; the unit test seeds the queue directly

        async def heartbeat_finally_site() -> None:
            try:
                await asyncio.sleep(3600)  # the tick body
            finally:
                # heartbeat_loop's contract: run_post_tx even on cancellation.
                await controller.run_post_tx()

        calls, prev_handler = _install_capture_handler()
        try:
            with structlog.testing.capture_logs() as logs:
                site = asyncio.create_task(heartbeat_finally_site())
                await asyncio.sleep(0)
                site.cancel("shutdown cancel")
                # Cancel lands on the tick-body sleep; the finally enters
                # run_post_tx, which starts the abandon write.
                await started.wait()
                await asyncio.sleep(0)
                site.cancel("second cancel")
                with contextlib.suppress(asyncio.CancelledError):
                    await site

                # Detached abandon write still running. Let it fail, then
                # give the done-callback a chance to retrieve it.
                release.set()
                for _ in range(5):
                    await asyncio.sleep(0)

                assert ran_detached
                detached = [e for e in logs if e["event"] == "shield-detached-task-failed"]
                assert len(detached) == 1
                assert detached[0]["error_type"] == "RuntimeError"
                assert "pg went down mid-abandon" in str(detached[0]["error"])

            gc.collect()
            await asyncio.sleep(0)
            assert not any("never retrieved" in str(c.get("message", "")) for c in calls), (
                f"unretrieved-task report reached the loop handler: {calls}"
            )
        finally:
            seeded_dummy.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await seeded_dummy
            asyncio.get_running_loop().set_exception_handler(prev_handler)
            asyncio.get_running_loop().set_exception_handler(prev_handler)
