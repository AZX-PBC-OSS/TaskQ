"""Regression tests for the 200k identity proof's harness contracts.

``tests/test_wf_identity_p3_200k.py`` pushes 200 pages (200,000 records at
1,000 records/page) through a two-pod fleet. These tests drive the harness's
observable behaviour on a real fleet:

1. Structured step-batch cancellation: claimed step batches in ``work()``
   must cancel and await every sibling ``run_fleet_claimed_step`` task on
   both inner timeout and single-step failure before ``_exercise`` tears
   down pools and runs ``DROP SCHEMA ... CASCADE``. The nesting re-raises
   the deadline wrapped: the outer ``TaskGroup`` surfaces an
   ``ExceptionGroup`` whose leaf is the ``TimeoutError`` — the shape
   ``except* TimeoutError`` matches, never a bare ``TimeoutError``.
2. Page sharing: no pod may claim a whole 1,000-record page, so both
   worker pods work every dispatched page instead of one pod starving
   while the other spins on empty dispatch rounds.
3. Parking: a proof that never parks its source at the shipped default
   bound must not report success.

Every drive declares an explicit ``xdist_group``: each opens a real two-pod
fleet against the one shared Postgres container, and ``-n 2`` would
otherwise run two fleets at once. The conftest hook's injected per-module
group keeps ``integration`` items of one module together, so these markers
state the same affinity from the place the constraint lives; the drives do
not then depend on the tier's default for their own safety.
The schedules that keep an overrun inside the inner deadline rather than a
``SIGALRM`` or job cancel live in ``pyproject.toml``'s ``pytest-timeout``
marker and ``.github/workflows/ci.yaml``'s ``slow-suite`` cap; they are
configuration, not harness behaviour, and are reviewed there.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncGenerator, Sequence
from typing import Any, cast

import asyncpg
import pytest

import tests.test_wf_identity_p3_200k as identity_200k
from taskq.backend._protocol import JobRow
from taskq.workflows import FlowRunner
from taskq.workflows import _emit as emit_module
from taskq.workflows import _worker_execution as wf_worker_execution
from taskq.workflows import definitions as wf_definitions
from taskq.workflows.api._ctx_cancel import CancelCarrier
from taskq.workflows.api._runner import FLOW_INPUT_UNREAD
from taskq.workflows.api._sql_runner import ITEM_KEY
from tests._fleet import Pod
from tests._ns_patch import patch_ns

#: One emitted page: the smallest batch that exercises multi-task step dispatch.
_ONE_PAGE = 1000

#: Two emitted pages: the smallest run in which the shipped default bound
#: (``max_in_flight == _PAGE``) must park its source at least once.
_TWO_PAGES = identity_200k._PAGE * 2

#: Real step-execution door, preserved so non-injected steps (such as
#: ``source``) run through the production path.
_REAL_RUN_CLAIMED_STEP = FlowRunner.run_fleet_claimed_step


class _SocketWriteError(Exception):
    """Stands in for an asyncpg socket-transport write failure mid-step."""


#: How long an interrupted step task takes to finish unwinding, standing in for
#: an asyncpg query's cancellation and rollback. Only a watchdog completes it,
#: starting when the first sibling is cancelled, so an abandoned batch is still
#: unwinding when the pools close and an awaited one holds teardown open until
#: it is done. It has to outlast every other thing ``_exercise`` does between the
#: cancellation and ``pool.close()``, so it is generous by an order of
#: magnitude: a run that leaks is caught well inside it.
_SIBLING_UNWIND_S = 1.0


def _live_step_tasks(baseline: frozenset[asyncio.Task[Any]]) -> list[asyncio.Task[Any]]:
    current = asyncio.current_task()
    return [
        task for task in asyncio.all_tasks() - baseline if task is not current and not task.done()
    ]


@pytest.fixture
def isolated_workflow_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give each harness test a fresh process-global workflow registry so
    calling ``_exercise`` multiple times never collides on the shared
    ``identity_scale_records`` registration."""
    monkeypatch.setattr(wf_definitions, "_default_registry", wf_definitions.WorkflowRegistry())
    monkeypatch.setattr(wf_worker_execution, "_compiled", {})


@pytest.mark.integration
@pytest.mark.xdist_group("wf_identity_p3_harness")
async def test_inner_timeout_cancels_and_awaits_all_step_tasks_before_teardown(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_workflow_registry: None,
) -> None:
    """When the inner orchestration timeout fires while a page is in flight,
    every claimed step task must be cancelled and awaited before ``finally``
    closes pools and runs ``DROP SCHEMA ... CASCADE``.

    With a bare ``asyncio.gather``, the first child that finishes cancelling
    immediately resolves the gather with ``CancelledError`` while sibling tasks
    still unwinding (for example, cancelling an in-flight Postgres query) keep
    running into teardown.

    Every fifth record step of the cancelled batch runs through the real
    production door, not a synthetic coroutine: what the batch drains must
    include ``run_fleet_claimed_step``'s own claim-ledger unwind, since that is
    what a regression there would leave holding a connection through
    ``DROP SCHEMA``.
    """
    sibling_cancelled = asyncio.Event()
    sibling_release = asyncio.Event()
    siblings_unwound = False

    async def release_siblings() -> None:
        nonlocal siblings_unwound
        await sibling_cancelled.wait()
        await asyncio.sleep(_SIBLING_UNWIND_S)
        siblings_unwound = True
        sibling_release.set()

    release_task = asyncio.create_task(release_siblings())
    baseline = frozenset(asyncio.all_tasks())
    record_calls = 0
    real_record_calls = 0
    batch_ready = asyncio.Event()
    real_wait_for = asyncio.wait_for
    real_pool_close = asyncpg.Pool.close
    live_at_first_pool_close: list[asyncio.Task[Any]] | None = None

    async def injected_step(
        self: FlowRunner,
        flow_id: Any,
        row: asyncpg.Record,
        *,
        attempt: int,
        claim_epoch: int,
        run_priority: int | None = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None = None,
        admission_refusal: Exception | None = None,
    ) -> Any:
        nonlocal record_calls, real_record_calls
        if row["step_key"] != "record":
            return await _REAL_RUN_CLAIMED_STEP(
                self,
                flow_id,
                row,
                attempt=attempt,
                claim_epoch=claim_epoch,
                run_priority=run_priority,
                flow_input=flow_input,
                cancel_state=cancel_state,
                admission_refusal=admission_refusal,
            )
        record_calls += 1
        call_index = record_calls
        if call_index >= 2:
            batch_ready.set()
        if call_index % 5 == 2:
            # Every fifth record step of the batch is the real production door,
            # so the drain this pin asserts also covers real claim-ledger
            # unwinds rather than only coroutines that hold no connection: with
            # 500 claimed records most of these are still in flight when the
            # inner deadline cancels the batch.
            real_record_calls += 1
            return await _REAL_RUN_CLAIMED_STEP(
                self,
                flow_id,
                row,
                attempt=attempt,
                claim_epoch=claim_epoch,
                run_priority=run_priority,
                cancel_state=cancel_state,
                admission_refusal=admission_refusal,
            )
        if call_index == 1 or call_index % 5:
            # Mirrors a coroutine queued on ``pool.acquire()``: it cancels on the
            # first tick, and one of these is enough to resolve a bare gather.
            await asyncio.Event().wait()
            return "succeeded"
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            # Mirrors an asyncpg query cancelling and rolling back: the task
            # finishes only once the watchdog releases it.
            sibling_cancelled.set()
            await sibling_release.wait()
            raise
        return "succeeded"

    real_timeout = asyncio.timeout

    async def shortened_wait_for(aw: Any, *args: Any, **kwargs: Any) -> Any:
        if getattr(aw, "__name__", None) == "orchestrate":
            await real_wait_for(batch_ready.wait(), timeout=30.0)
            return await real_wait_for(aw, timeout=0.05)
        declared = kwargs.get("timeout", args[0] if args else None)
        if isinstance(declared, int | float) and declared > 60:
            # Fail fast instead of sitting on the shipped 2,700 s deadline for
            # the whole outer pytest-timeout: a long-budget wait this pin did
            # not recognise is ``_exercise``'s own deadline under a new name.
            # Close the coroutine we never awaited so the drift path raises its
            # AssertionError without also emitting ``RuntimeWarning``.
            close = getattr(aw, "close", None)
            if callable(close):
                close()
            raise AssertionError(
                "the inner deadline moved to an unrecognised coroutine "
                f"({getattr(aw, '__name__', aw)!r}); update this pin's shortening"
            )
        return await real_wait_for(aw, *args, **kwargs)

    @contextlib.asynccontextmanager
    async def shortened_timeout(_delay: float | None) -> AsyncGenerator[None]:
        async with real_timeout(30.0) as cm:

            async def _arm_short_deadline() -> None:
                await batch_ready.wait()
                cm.reschedule(asyncio.get_running_loop().time() + 0.05)

            arm_task = asyncio.create_task(_arm_short_deadline())
            try:
                yield
            finally:
                arm_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await arm_task

    async def spy_pool_close(self: asyncpg.Pool) -> None:
        nonlocal live_at_first_pool_close
        if live_at_first_pool_close is None:
            live_at_first_pool_close = _live_step_tasks(baseline)
        return await real_pool_close(self)

    monkeypatch.setattr(FlowRunner, "run_fleet_claimed_step", injected_step)
    patch_ns(
        monkeypatch,
        identity_200k,
        "asyncio",
        wait_for=shortened_wait_for,
        timeout=shortened_timeout,
    )
    monkeypatch.setattr(asyncpg.Pool, "close", spy_pool_close)

    remaining: list[asyncio.Task[Any]] = []
    timed_out = False
    try:
        await identity_200k._exercise(pg_dsn, _ONE_PAGE)
    except* TimeoutError:
        timed_out = True
    finally:
        # Instrumentation cleanup runs on EVERY exit path, not only the inner
        # deadline: the drive's own fail-closed drift guard (or any other
        # ``_exercise`` failure) must not leave the watchdog pending for the
        # suite's leak gate to report on top of the real error.
        remaining = _live_step_tasks(baseline)
        for task in remaining:
            task.cancel()
        for task in remaining:
            with contextlib.suppress(BaseException):
                await task
        release_task.cancel()
        with contextlib.suppress(BaseException):
            await release_task

    assert timed_out, "inner orchestration timeout did not raise TimeoutError"
    assert record_calls > 1, f"expected multiple claimed record steps, saw {record_calls}"
    assert real_record_calls >= 1, (
        "the timeout drive cancelled only synthetic step doubles: route at least one record "
        "step through _REAL_RUN_CLAIMED_STEP so the production door's cancellation unwind is "
        "what this batch pin drains"
    )
    assert siblings_unwound, (
        "_exercise tore the fleet down while the cancelled step batch was still "
        "unwinding after the inner timeout: the batch was abandoned, not awaited"
    )
    assert live_at_first_pool_close is not None, "teardown never reached pool.close()"
    assert not live_at_first_pool_close, (
        f"{len(live_at_first_pool_close)} of {record_calls} step tasks were still "
        "running when teardown began closing pools after inner timeout"
    )
    assert not remaining, f"{len(remaining)} step tasks remained pending after _exercise"


#: Whole-drive bound for the prepare-cancellation regression: ``_exercise``'s
#: setup (a fresh schema's migrations plus two pod opens), the cancelled
#: orchestration, and teardown. A healthy drive finishes in well under a second,
#: but the bound must not race a loaded runner's setup, so it is generous rather
#: than tight; what it exists to catch is a leaked schema lock colliding with
#: ``open_fleet``'s ``DROP SCHEMA ... CASCADE``, which otherwise parks until the
#: outer ``pytest-timeout`` (300s suite-wide, 60s for this module's gate run).
_EXERCISE_DRIVE_GUARD_S = 30.0


@pytest.mark.integration
@pytest.mark.xdist_group("wf_identity_p3_harness")
async def test_inner_timeout_during_control_prepare_does_not_deadlock_teardown(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_workflow_registry: None,
) -> None:
    """When the inner timeout cancels ``orchestrate()`` right after asyncpg's
    uncached ``prepare`` (``Parse + Describe + Flush`` without ``Sync``) on the
    root-status query, PostgreSQL holds an ``AccessShareLock`` on ``jobs`` in
    an implicit extended-query transaction until that connection syncs or
    closes.

    ``_exercise`` teardown must not self-deadlock by running ``open_fleet``'s
    ``DROP SCHEMA ... CASCADE`` while the pool connection the cancellation hit
    is still open and holding that lock: teardown must close the pool (bounded)
    before the DROP, so ``PoolConnectionHolder.release`` resets or terminates
    the wedged connection instead of the DROP waiting on it.
    """
    baseline = frozenset(asyncio.all_tasks())
    previous_log_disable = logging.root.manager.disable
    prepare_completed = asyncio.Event()
    prepare_intercepted = False
    real_wait_for = asyncio.wait_for
    real_timeout = asyncio.timeout
    real_connect = asyncpg.connect
    real_get_statement = asyncpg.Connection._get_statement  # pyright: ignore[reportAttributeAccessIssue]  # Why: asyncpg stubs omit the internal prepare/execute boundary needed to align cancellation between Parse+Describe+Flush and Sync.
    real_introspect_types = asyncpg.Connection._introspect_types  # pyright: ignore[reportAttributeAccessIssue]  # Why: same extended-query boundary between prepare and type-introspection Sync.
    opened_conns: list[asyncpg.Connection] = []
    preparing_status_conns: set[asyncpg.Connection] = set()

    async def tracking_connect(*args: Any, **kwargs: Any) -> asyncpg.Connection:
        conn = await real_connect(*args, **kwargs)
        opened_conns.append(conn)
        return conn

    async def intercept_introspect_types(
        self: asyncpg.Connection, *args: Any, **kwargs: Any
    ) -> Any:
        nonlocal prepare_intercepted
        if not prepare_intercepted and self in preparing_status_conns:
            prepare_intercepted = True
            prepare_completed.set()
            # Hold until shortened_wait_for delivers the inner timeout right
            # after Parse+Describe+Flush and before _introspect_types sends Sync.
            await asyncio.Event().wait()
        return await real_introspect_types(self, *args, **kwargs)

    async def intercept_get_statement(
        self: asyncpg.Connection, query: str, *args: Any, **kwargs: Any
    ) -> Any:
        nonlocal prepare_intercepted
        is_status_query = not prepare_intercepted and "SELECT status FROM" in query
        if is_status_query:
            preparing_status_conns.add(self)
        try:
            stmt = await real_get_statement(self, query, *args, **kwargs)
        finally:
            preparing_status_conns.discard(self)
        if is_status_query and not prepare_intercepted:
            # Fallback if status is ever a built-in type (no introspection):
            # cancel before bind_execute sends Sync.
            prepare_intercepted = True
            prepare_completed.set()
            await asyncio.Event().wait()
        return stmt

    async def blocked_step(
        self: FlowRunner,
        flow_id: Any,
        row: asyncpg.Record,
        *,
        attempt: int,
        claim_epoch: int,
        run_priority: int | None = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None = None,
        admission_refusal: Exception | None = None,
    ) -> Any:
        del self, flow_id, row, attempt, claim_epoch, run_priority
        del flow_input, cancel_state, admission_refusal
        await asyncio.Event().wait()
        return "succeeded"

    async def shortened_wait_for(aw: Any, *args: Any, **kwargs: Any) -> Any:
        if getattr(aw, "__name__", None) == "orchestrate":
            async with real_timeout(15.0) as cm:

                async def _cancel_after_prepare() -> None:
                    await prepare_completed.wait()
                    cm.reschedule(asyncio.get_running_loop().time())

                trigger = asyncio.create_task(_cancel_after_prepare())
                try:
                    return await aw
                finally:
                    trigger.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await trigger
        return await real_wait_for(aw, *args, **kwargs)

    @contextlib.asynccontextmanager
    async def shortened_timeout(delay: float | None) -> AsyncGenerator[None]:
        if delay is None or delay <= 60:
            async with real_timeout(delay):
                yield
            return
        async with real_timeout(15.0) as cm:

            async def _cancel_after_prepare() -> None:
                await prepare_completed.wait()
                cm.reschedule(asyncio.get_running_loop().time())

            trigger = asyncio.create_task(_cancel_after_prepare())
            try:
                yield
            finally:
                trigger.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await trigger

    monkeypatch.setattr(asyncpg, "connect", tracking_connect)
    monkeypatch.setattr(asyncpg.Connection, "_get_statement", intercept_get_statement)
    monkeypatch.setattr(asyncpg.Connection, "_introspect_types", intercept_introspect_types)
    monkeypatch.setattr(FlowRunner, "run_fleet_claimed_step", blocked_step)
    patch_ns(
        monkeypatch,
        identity_200k,
        "asyncio",
        wait_for=shortened_wait_for,
        timeout=shortened_timeout,
    )

    timed_out = False
    drive_overran = False
    log_disable_after_exercise: int | None = None
    remaining: list[asyncio.Task[Any]] = []

    async def _run_exercise() -> None:
        nonlocal timed_out
        try:
            await identity_200k._exercise(pg_dsn, _ONE_PAGE)
        except ExceptionGroup as exc_group:
            # Match only the TaskGroup-wrapped inner TimeoutError; a bare
            # TimeoutError escaping from teardown (e.g. a bounded DROP SCHEMA
            # failing against a pool connection still wedged mid-prepare) must not pass.
            matched, rest = exc_group.split(TimeoutError)
            if rest is not None:
                raise
            timed_out = matched is not None

    try:
        try:
            await real_wait_for(_run_exercise(), timeout=_EXERCISE_DRIVE_GUARD_S)
        except TimeoutError:
            drive_overran = True
    finally:
        log_disable_after_exercise = logging.root.manager.disable
        logging.disable(previous_log_disable)
        for conn in opened_conns:
            if not conn.is_closed():
                with contextlib.suppress(BaseException):
                    await real_wait_for(conn.close(), timeout=2.0)
        remaining = _live_step_tasks(baseline)
        for task in remaining:
            task.cancel()
        for task in remaining:
            with contextlib.suppress(BaseException):
                await task

    assert prepare_intercepted, (
        "orchestrate() never executed its root-status SELECT through asyncpg._get_statement"
    )
    assert not drive_overran, (
        f"_exercise ran past the {_EXERCISE_DRIVE_GUARD_S}s drive bound after the inner timeout "
        "cancelled orchestrate() between Parse+Describe+Flush and Sync. Teardown parking on a "
        "leaked schema lock is the failure this bound exists to catch: a connection still open "
        "holding AccessShareLock on jobs while fleet_resources.aclose() waits on "
        "DROP SCHEMA ... CASCADE. If the drive was merely slow, widen the bound rather than "
        "hunt a lock."
    )
    assert timed_out, "inner orchestration timeout did not surface as ExceptionGroup(TimeoutError)"
    assert log_disable_after_exercise == previous_log_disable, (
        "_exercise leaked its logging.disable(INFO) suppression into the next test"
    )
    assert not remaining, f"{len(remaining)} tasks remained pending after _exercise"


def _pending_named(name: str) -> list[asyncio.Task[Any]]:
    current = asyncio.current_task()
    return [
        task
        for task in asyncio.all_tasks()
        if task is not current
        and not task.done()
        and getattr(task.get_coro(), "__name__", "") == name
    ]


async def test_failed_timeout_drive_leaves_no_watchdog_task_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-``TimeoutError`` exit from ``_exercise`` must still cancel and
    await the drive's own ``release_siblings`` watchdog.

    The reachable trigger is the drive's fail-closed drift guard: the day the
    shipped deadline is re-spelled, that AssertionError is precisely what a
    maintainer needs to read, and it must not arrive buried under the leak
    gate's report of the drive's own instrumentation.
    """

    async def drifted_exercise(_dsn: str, _count: int) -> dict[str, object]:
        # The shape of a real drift: the orchestration deadline moved to a
        # coroutine this pin does not recognise. The guard raises before
        # awaiting the coroutine, so it propagates as an AssertionError.
        async def recosted_driver() -> None:
            await asyncio.sleep(0.0)

        await identity_200k.asyncio.wait_for(
            recosted_driver(), timeout=identity_200k._INNER_TIMEOUT_S
        )
        return {}

    monkeypatch.setattr(identity_200k, "_exercise", drifted_exercise)

    with pytest.raises(AssertionError, match="unrecognised coroutine"):
        await test_inner_timeout_cancels_and_awaits_all_step_tasks_before_teardown(
            "unused-dsn", monkeypatch, None
        )

    leaked = _pending_named("release_siblings")
    for task in leaked:
        task.cancel()
        with contextlib.suppress(BaseException):
            await task

    assert not leaked, (
        "the timeout drive exited without cancelling its own watchdog, so the central leak "
        "gate reports it on top of the real error"
    )


@pytest.mark.integration
@pytest.mark.xdist_group("wf_identity_p3_harness")
async def test_claimed_step_failure_cancels_and_awaits_sibling_tasks(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_workflow_registry: None,
) -> None:
    """When one claimed step raises, every sibling step task in the batch must
    be cancelled and awaited before ``_exercise`` tears down the fleet.

    With a bare ``asyncio.gather``, the first exception immediately escapes
    ``work()`` without cancelling sibling tasks, leaving the rest of the claimed
    page live while ``finally`` closes pools and drops the schema.
    """
    baseline = frozenset(asyncio.all_tasks())
    record_calls = 0
    sibling_gate = asyncio.Event()

    async def injected_step(
        self: FlowRunner,
        flow_id: Any,
        row: asyncpg.Record,
        *,
        attempt: int,
        claim_epoch: int,
        run_priority: int | None = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None = None,
        admission_refusal: Exception | None = None,
    ) -> Any:
        nonlocal record_calls
        if row["step_key"] != "record":
            return await _REAL_RUN_CLAIMED_STEP(
                self,
                flow_id,
                row,
                attempt=attempt,
                claim_epoch=claim_epoch,
                run_priority=run_priority,
                flow_input=flow_input,
                cancel_state=cancel_state,
                admission_refusal=admission_refusal,
            )
        record_calls += 1
        if record_calls == 1:
            await asyncio.sleep(0)
            raise _SocketWriteError("Fatal write error on socket transport")
        await sibling_gate.wait()
        return "succeeded"

    monkeypatch.setattr(FlowRunner, "run_fleet_claimed_step", injected_step)

    try:
        with pytest.raises(BaseException) as failure:
            await identity_200k._exercise(pg_dsn, _ONE_PAGE)
    finally:
        sibling_gate.set()

    remaining = _live_step_tasks(baseline)
    for task in remaining:
        task.cancel()
    for task in remaining:
        with contextlib.suppress(BaseException):
            await task

    assert record_calls > 1, f"only {record_calls} record step ran (raised {failure.type.__name__})"
    assert not remaining, (
        f"{len(remaining)} of {record_calls} claimed step tasks were still running "
        f"after _exercise exited with {failure.type.__name__}"
    )


#: How long the page-sharing pin waits for the second pod to receive record
#: work. A pod that claimed the whole page cannot claim again while its own
#: batch runs, so a starved pod never receives any and this deadline is what
#: turns that stall into a failure instead of a hang.
_SECOND_POD_CLAIM_DEADLINE_S = 20.0


@pytest.mark.integration
@pytest.mark.xdist_group("wf_identity_p3_harness")
async def test_both_pods_share_every_claimed_page(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_workflow_registry: None,
) -> None:
    """No pod may claim a whole page, and both worker pods must execute the
    records of the one page the proof dispatches.

    A whole-page claim hands all 1,000 records to one pod's twelve connections
    while the other pod burns ``dispatch_batch`` rounds that return nothing
    against the same Postgres — contention the proof pays for on every page
    without asserting anything.
    """
    baseline = frozenset(asyncio.all_tasks())
    claim_limits: list[int] = []
    records_per_pod: dict[str, int] = {}
    record_steps_entered = 0
    both_pods_claimed = asyncio.Event()
    real_claim = Pod.claim

    async def spying_claim(self: Pod, queues: Sequence[str], limit: int) -> list[JobRow]:
        claimed = await real_claim(self, queues, limit)
        claim_limits.append(limit)
        # ``chain_start`` riders carry the page's record under the canonical
        # ``ITEM_KEY``, so this counts record work alone — the flow root and
        # the source step claim through the same door.
        records = sum(1 for row in claimed if ITEM_KEY in row.payload)
        if records:
            records_per_pod[self.name] = records_per_pod.get(self.name, 0) + records
            if len(records_per_pod) > 1:
                both_pods_claimed.set()
        return claimed

    async def gated_step(
        self: FlowRunner,
        flow_id: Any,
        row: dict[str, Any],
        *,
        attempt: int,
        claim_epoch: int,
        run_priority: int | None = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None = None,
        admission_refusal: Exception | None = None,
    ) -> Any:
        nonlocal record_steps_entered
        # Hold every record batch until both pods hold record work. The
        # claiming pod is awaiting its own batch, so a whole-page claim keeps
        # the rest of the page out of the other pod's reach and this wait
        # expires with the page still owned by one pod.
        if row["step_key"] == "record":
            record_steps_entered += 1
            await asyncio.wait_for(both_pods_claimed.wait(), timeout=_SECOND_POD_CLAIM_DEADLINE_S)
        return await _REAL_RUN_CLAIMED_STEP(
            self,
            flow_id,
            row,
            attempt=attempt,
            claim_epoch=claim_epoch,
            run_priority=run_priority,
            flow_input=flow_input,
            cancel_state=cancel_state,
            admission_refusal=admission_refusal,
        )

    monkeypatch.setattr(Pod, "claim", spying_claim)
    monkeypatch.setattr(FlowRunner, "run_fleet_claimed_step", gated_step)

    failure: BaseException | None = None
    facts: dict[str, object] | None = None
    try:
        facts = await identity_200k._exercise(pg_dsn, _ONE_PAGE)
    except BaseException as exc:  # the assertions below carry the diagnosis
        failure = exc

    remaining = _live_step_tasks(baseline)
    for task in remaining:
        task.cancel()
    for task in remaining:
        with contextlib.suppress(BaseException):
            await task

    widest = max(claim_limits, default=0)
    spy_counted = sum(records_per_pod.values())
    assert spy_counted >= record_steps_entered, (
        f"the page-sharing spy counted {spy_counted} record rows across "
        f"{sorted(records_per_pod)} while gated_step entered {record_steps_entered} "
        f"record steps: it is blind to the record payload key {ITEM_KEY!r}, so the "
        f"diagnosis below would blame the proof's claim granularity for the spy's "
        f"own blindness (failure={failure!r})"
    )
    assert widest <= identity_200k._PAGE // 2, (
        f"a pod claimed {widest} rows of a {identity_200k._PAGE}-record page; one pod then "
        "works the whole page while the other spins on empty dispatch rounds"
    )
    assert failure is None, f"the page's record work never reached both pods: {failure!r}"
    assert spy_counted == _ONE_PAGE, (
        f"the page-sharing spy counted {spy_counted} record rows across "
        f"{sorted(records_per_pod)} while the proof dispatched {_ONE_PAGE}"
    )
    assert facts is not None
    worker_pods = cast("list[str]", facts["worker_pods"])
    assert set(records_per_pod) == set(worker_pods), (
        f"only {sorted(records_per_pod)} claimed records of the page, expected every pod in "
        f"{worker_pods} to take a share"
    )


def _exception_leaves(exc: BaseException) -> list[BaseException]:
    if isinstance(exc, BaseExceptionGroup):
        return [leaf for sub in exc.exceptions for leaf in _exception_leaves(sub)]
    return [exc]


@pytest.mark.integration
@pytest.mark.xdist_group("wf_identity_p3_harness")
async def test_a_proof_that_never_parks_its_source_must_not_report_success(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    isolated_workflow_registry: None,
) -> None:
    """A run whose source streams every page in one attempt exercised none of
    #717's backpressure, so the proof must refuse it itself.

    The fault injected here is capacity reported as always empty, so the
    emit's admission never raises ``EmitBackpressure`` and the source never
    parks. Every record, ledger, edge and cursor assertion still holds, and the
    source-ledger history check is satisfied vacuously by a single row — only
    the runtime park floor added to ``_exercise`` can catch this shape.
    """
    real_observe = emit_module.observe_emit_capacity

    async def never_full(*args: Any, **kwargs: Any) -> Any:
        observation = await real_observe(*args, **kwargs)
        return observation.__class__(
            live_rows=0,
            reservations=0,
            min_waiting_width=observation.min_waiting_width,
        )

    monkeypatch.setattr(emit_module, "observe_emit_capacity", never_full)

    facts: dict[str, object] | None = None
    failure: BaseException | None = None
    try:
        facts = await identity_200k._exercise(pg_dsn, _TWO_PAGES)
    except BaseException as exc:  # the assertions below carry the diagnosis
        failure = exc

    assert facts is None, (
        "the proof reported success for a run in which the shipped default bound "
        f"never refused a page ({_TWO_PAGES // identity_200k._PAGE} pages emitted in one "
        f"source attempt: source_calls={(facts or {}).get('source_calls')}), so the run "
        "exercised none of #717's backpressure and nothing in its contract noticed"
    )
    assert failure is not None
    assert any(isinstance(leaf, AssertionError) for leaf in _exception_leaves(failure)), (
        f"the run failed for a reason unrelated to the unexercised bound: {failure!r}"
    )
