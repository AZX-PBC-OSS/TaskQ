"""Behavioural guards for the test harness's own machinery.

Each piece of the harness below makes a silent failure visible at the test that
caused it; these pins hold that behaviour in place by driving the real
machinery, not by inspecting its source:

* the asyncio task-leak guard (``pytest_runtest_call``'s call-end snapshot plus
  the autouse drain in ``tests/conftest.py``) - including its ownership rules,
  its release-tail allowlist, and the failure it must raise for every other
  leak;
* the per-run isolation token and the hashed database/schema names built on it,
  which keep two overlapping serial runs off each other's state;
* the warn-once stamp reset, which keeps a warning-existence pin from being
  suppressed by a stamp a previous test left behind;
* the workflow schema cache clear, which must evict a cleared schema's entries
  from the emit sweep-cursor and emit capability caches between xdist modules
  and must fail loudly when either cache's seam drifts;
* the SSE library-watcher settle (``tests/_sse_asgi.py``), which ends
  sse-starlette's shutdown watcher inside the call that minted it;
* the lost-job soak's stage-2 residue reap, which must name a survivor, surface
  a reaped crash, and stay quiet when residue honours its cancellation;
* the system ledger fixture's connection closure and teardown failure precedence
  when setup, table dropping, or connection closing fails.

The deliberately-leaking bodies here run under tightened drain bounds (see
``_tight_drain_bounds``): the guard reads its bounds at call time, so a pin
costs milliseconds instead of the production 10s budget without changing what
production code does.
"""

import asyncio
import contextlib
import contextvars
import gc
import inspect
import os
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator
from types import SimpleNamespace
from typing import Any, cast

import pytest

import tests.conftest as harness_conftest
from taskq.testing.fixtures import (
    RUN_TOKEN_ENV_VAR,
    _schema_name_from_module,  # pyright: ignore[reportPrivateUsage]  # Why: the naming helper under test; the private prefix scopes it to the testing package.
    _schema_name_from_test,  # pyright: ignore[reportPrivateUsage]  # Why: same as above.
    run_isolation_token,
)
from tests.conftest import (
    _call_window_leak_report,  # pyright: ignore[reportPrivateUsage]  # Why: the guard's call-end report under test.
    _fail_on_leaked_asyncio_tasks,  # pyright: ignore[reportPrivateUsage]  # Why: the autouse guard fixture under test; its raw async-gen function is driven manually below (a fixture cannot be re-entered through the real request).
    _is_benign_release_tail,  # pyright: ignore[reportPrivateUsage]  # Why: the release-tail classifier under test.
    _leaked_pending_task_report,  # pyright: ignore[reportPrivateUsage]  # Why: the guard's live-diff report under test.
    _module_db_name,  # pyright: ignore[reportPrivateUsage]  # Why: the run-isolation naming helper under test.
    _reset_warn_once_stamps_reset,  # pyright: ignore[reportPrivateUsage]  # Why: the warn-once stamp reset under test; see the pin below.
    pytest_runtest_call,  # pyright: ignore[reportPrivateUsage]  # Why: the call-end snapshot hook under test, driven manually below.
)
from tests.test_rt_lost_job_soak import (
    stop_worker_and_reap_bootstrap,  # pyright: ignore[reportPrivateUsage]  # Why: the soak's stage-2 residue reap under test, owned by the soak module.
)


@pytest.fixture(autouse=True)
def _tight_drain_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tighten the leak guard's drain bounds for this module's pins.

    Every leaking body below pays the guard's drain, and the production bounds
    (a 10s budget with a 5s natural-completion grace) exist to let real pool
    releases finish - not to shape a synthetic one. ``_drain_to_quiescence``
    resolves the three module globals at call time, so patching them here
    changes nothing outside these pins.
    """
    monkeypatch.setattr(harness_conftest, "_DRAIN_BUDGET_SECONDS", 0.6)
    monkeypatch.setattr(harness_conftest, "_DRAIN_NATURAL_GRACE_SECONDS", 0.02)
    monkeypatch.setattr(harness_conftest, "_DRAIN_CANCEL_STEP_SECONDS", 0.02)


async def _parked_forever() -> None:
    await asyncio.Event().wait()


async def _noop() -> None:
    return None


# ── The leak reports themselves ──────────────────────────────────────
#
# The guard fails any test that leaves an asyncio task pending on the module
# event loop: a live loop keeps writing shared state into later tests. These
# pins hold each report to its contract - leaks are named (task name and
# coroutine), completed tasks and inherited baselines are not leaks, and a
# task that was pending when the test body finished is named even when it is
# reaped during the teardown window.


async def test_leaked_pending_task_report_names_the_leaked_task() -> None:
    """A pending task minted by the test is reported by name and coroutine;
    a task that completed and tasks pending since before the test are
    not leaks; cleaning the leak clears the report."""
    before = asyncio.all_tasks()
    done_task = asyncio.create_task(_noop(), name="harness-completed-task")
    await done_task
    leaked_task = asyncio.create_task(_parked_forever(), name="harness-leaked-task")
    try:
        report = _leaked_pending_task_report(before, asyncio.all_tasks())
        assert report is not None, "a pending task minted by the test went unreported"
        assert "'harness-leaked-task'" in report
        assert "_parked_forever" in report
        assert "harness-completed-task" not in report, "a completed task is not a leak"
    finally:
        leaked_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await leaked_task
    assert _leaked_pending_task_report(before, asyncio.all_tasks()) is None


async def test_leaked_pending_task_report_treats_inherited_tasks_as_clean() -> None:
    """Tasks already pending when the test started (a module fixture's
    long-lived worker) are the test's inheritance, not its leak - the
    guard is a baseline-diff, so a long-lived task inherited and left
    running reports nothing."""
    inherited = asyncio.create_task(_parked_forever(), name="harness-inherited")
    try:
        before = asyncio.all_tasks()
        # Simulate a test that creates nothing and tears down cleanly: the
        # inherited task is still pending, but it was pending at baseline.
        assert _leaked_pending_task_report(before, asyncio.all_tasks()) is None
    finally:
        inherited.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await inherited


async def test_call_window_leak_report_names_test_end_residue() -> None:
    """The call-window snapshot's contract: a task that was pending when the
    test's body finished is named - whether it is still pending by the
    guard's teardown check (the live diff's case) or finished during the
    teardown window (the shape the live diff cannot see: a worker bootstrap
    left mid-drain at test end, reaped by an awaiting teardown fixture -
    exactly the shape the leak report must land on the leaking test). An
    empty window reports nothing."""
    window_dead: list[asyncio.Task[object]] = []
    finished = asyncio.create_task(_noop(), name="harness-window-finished")
    await finished  # completed in-call: never pending at call end
    still = asyncio.create_task(_parked_forever(), name="harness-window-still")
    reaped = asyncio.create_task(_parked_forever(), name="harness-window-reaped")
    reaped.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await reaped
    # `reaped` is done now, but the snapshot model is: it was pending at
    # call end and done by teardown - so the pin feeds the done task list
    # the guard's teardown would hand the classifier.
    window_dead.append(reaped)
    try:
        report = _call_window_leak_report(window_dead)
        assert report is not None, "a task pending at call end, gone by teardown, went unreported"
        assert "'harness-window-reaped'" in report
        assert "pending at test end" in report
        # The live-diff case: the same guard names a task still pending.
        live_case = _leaked_pending_task_report(set(), asyncio.all_tasks())
        assert live_case is not None
        assert "'harness-window-still'" in live_case
    finally:
        still.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await still
    assert _call_window_leak_report([]) is None


# ── Guard wiring, end to end ────────────────────────────────────────
#
# The reports above are driven with hand-fed sets: deleting the
# pytest_runtest_call hook (or the guard's window wiring) would leave them
# green. These pins drive the real hook and the real guard fixture through one
# simulated item lifecycle, so the wiring is under test: the hook must capture
# the call-end residue, and the guard's teardown must turn it into a failure on
# the leaking test.


class _GuardStubItem:
    """The minimal item the guard and the snapshot hook touch: the stash
    (the loop key at setup, the call-window key at call end) and the
    report sections (the guard's drained-leak report lands there)."""

    def __init__(self) -> None:
        self.stash = pytest.Stash()
        self.report_sections: list[tuple[str, str, str]] = []

    def add_report_section(self, when: str, key: str, content: str) -> None:
        self.report_sections.append((when, key, content))


class _GuardStubRequest:
    """The minimal request the guard fixture touches: ``node`` (whose
    stash carries the keys) and its own (unused) ``stash``."""

    def __init__(self) -> None:
        self.stash = pytest.Stash()
        self.node = _GuardStubItem()


_GUARD_RAW_FIXTURE = cast(
    "Callable[[_GuardStubRequest], AsyncIterator[None]]",
    inspect.unwrap(_fail_on_leaked_asyncio_tasks),
)


async def _drive_guarded_call(
    during_call: Callable[[], Awaitable[None]],
    during_teardown_window: Callable[[], Awaitable[None]] | None = None,
    during_setup: Callable[[], Awaitable[None]] | None = None,
) -> _GuardStubItem:
    """Run the REAL guard fixture and the REAL call-end snapshot hook
    through one simulated item lifecycle:

    guard setup (baseline) → *during_setup* (a function fixture's task,
    minted after the guard's baseline and before the call) → call-start
    snapshot → *during_call* (the test body) → call-end snapshot →
    *during_teardown_window* (the OTHER fixtures' teardowns, which run
    the loop and can reap residue) → guard teardown (raises the guard's
    failure on a leak the drain could not clean, ends the async generator
    cleanly otherwise).

    Raises whatever the guard's teardown raises (``pytest.fail.Exception``
    on a leak the drain could not clean; ``StopAsyncIteration`` on a
    clean loop) so each pin asserts the outcome itself. Returns the stub
    item: the drain's report sections (the drained leaks, named) are
    readable there.
    """
    request = _GuardStubRequest()
    item = request.node
    guard = _GUARD_RAW_FIXTURE(request)
    await guard.__anext__()  # setup: stash the loop, snapshot the baseline
    if during_setup is not None:
        await during_setup()
    hook = cast(
        "Generator[object, None, object]",
        pytest_runtest_call(cast(pytest.Item, item)),
    )
    next(hook)  # the call phase's call-start snapshot
    await during_call()
    with contextlib.suppress(StopIteration):
        hook.send(None)  # the call phase ends: the call-end snapshot lands
    if during_teardown_window is not None:
        # A fixture teardown's finalizer task runs in the context
        # pytest-asyncio captured at the fixture's setup: unrooted (no
        # call owner). The callback runs in an explicit fresh context so
        # its tasks are unrooted too, matching the real machinery.
        await asyncio.wait_for(
            asyncio.create_task(during_teardown_window(), context=contextvars.Context()),
            timeout=30.0,
        )
    with contextlib.suppress(StopAsyncIteration):
        await guard.__anext__()  # teardown: the guard's check and verdict
    return item


def _leaked_sections(item: _GuardStubItem) -> list[str]:
    return [content for _, key, content in item.report_sections if key.startswith("leaked asyncio")]


async def test_guard_catches_residue_reaped_in_the_teardown_window() -> None:
    """The wiring pin for the call-window snapshot: a task minted by the
    test body, still pending when the body finished, and REAPED by a
    later fixture's teardown (the loop ran during teardown) must fail the
    LEAKING test - the live diff alone scores it green (done tasks are
    filtered), so deleting the snapshot hook or the guard's window wiring
    turns this pin red."""
    minted: list[asyncio.Task[object]] = []

    async def body() -> None:
        # Left pending on purpose: the simulated teardown window reaps it.
        minted.append(asyncio.create_task(_parked_forever(), name="harness-wiring-residue"))

    async def teardown_window() -> None:
        residue = minted[0]
        residue.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await residue

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body, teardown_window)
    message = str(exc_info.value)
    assert "harness-wiring-residue" in message, (
        f"the teardown-window reap escaped the guard: {message}"
    )


async def test_guard_allows_the_real_asyncpg_release_tail() -> None:
    """The CI leak class, allowed by identity: a test body leaves the
    installed asyncpg ``PoolConnectionHolder.release`` coroutine itself
    pending at call end (created against a duck holder, so no pool is
    needed and the body errors harmlessly when the drain steps it), and
    the guard's quiescence drain completes it. The task's coroutine is
    the installed release code object, so the classification allows it:
    the test passes and the drained task is named in the report's
    warnings section."""
    import asyncpg.pool

    duck_holder: Any = object()

    async def body() -> None:
        asyncio.create_task(  # noqa: RUF006  # Why: the task is the leak under test; the guard's drain is its reaper.
            asyncpg.pool.PoolConnectionHolder.release(duck_holder, 5.0),
            name="harness-release-tail",
        )

    item = await _drive_guarded_call(body)
    sections = _leaked_sections(item)
    assert sections and "harness-release-tail" in sections[0], (
        f"the drained release tail must be named in the report: {item.report_sections}"
    )


async def test_guard_allows_a_release_completed_in_the_teardown_window() -> None:
    """The allowlist covers the whole call-end residue: a real asyncpg
    release that completes during a fixture's teardown, before the
    guard's drain runs, is classified by the same predicate and allowed
    (named in the warnings), not failed by the call-window report. The
    same release is green whichever teardown hop completes it. The
    duck holder errors the release, so its outcome is retrieved by the
    guard: the loop's exception handler must see no unretrieved-task
    report."""
    import asyncpg.pool

    loop_exception_reports: list[dict[str, Any]] = []
    minted: list[asyncio.Task[object]] = []

    async def body() -> None:
        minted.append(
            asyncio.create_task(
                asyncpg.pool.PoolConnectionHolder.release(object(), 5.0),
                name="harness-early-release",
            )
        )

    async def teardown_window() -> None:
        # The release completes here (the duck holder errors it instantly,
        # which is still a completion), before the guard's drain runs.
        await asyncio.wait(minted)

    loop = asyncio.get_running_loop()
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda loop, context: loop_exception_reports.append(dict(context)))
    try:
        item = await _drive_guarded_call(body, during_teardown_window=teardown_window)
        sections = _leaked_sections(item)
        assert sections and "harness-early-release" in sections[0], (
            f"the early-completed release must be allowed and named: {item.report_sections}"
        )
        # The duck holder errored the release: the guard's retrieval owns
        # the outcome. Drop every reference first - the stub item's stash
        # holds the call-window list - and collect: asyncio reports an
        # unretrieved task exception only once the task itself is gone, so a
        # surviving reference would make this assertion vacuous.
        del item
        minted.clear()
        gc.collect()
        unretrieved = [
            entry
            for entry in loop_exception_reports
            if "exception was never retrieved" in entry.get("message", "")
        ]
        assert not unretrieved, (
            f"the guard must retrieve the completed residue's outcome: {unretrieved}"
        )
    finally:
        loop.set_exception_handler(previous_handler)


async def test_guard_drains_a_child_created_by_a_done_callback() -> None:
    """Callback-created descendants are call-owned: a call-owned parent
    pending at call end registers a done callback that creates a child;
    the parent finishes during the teardown window, and the callback
    runs without a current task. The factory carries the registering
    task into the callback, so the child descends from the parent and
    the drain completes it; the failure names the tree. Without the
    callback ownership the child's parent link is empty and the child
    survives into later tests."""
    children: list[asyncio.Task[None]] = []
    release_inner = asyncio.Event()
    child_spawned = asyncio.Event()

    async def _child() -> None:
        await asyncio.Event().wait()

    async def body() -> None:
        async def _parent() -> None:
            # The callback registers on a call-owned TASK (whose
            # add_done_callback carries the registering task into the
            # callback's execution); the inner task completes during the
            # teardown window, so the callback runs there, without a
            # current task, after the call-end snapshot.
            inner = asyncio.create_task(release_inner.wait(), name="harness-cb-inner")

            def _spawn(_done: asyncio.Future[bool]) -> None:
                children.append(asyncio.create_task(_child(), name="harness-cb-child"))
                child_spawned.set()

            inner.add_done_callback(_spawn)
            await inner

        asyncio.create_task(_parent(), name="harness-cb-parent")  # noqa: RUF006  # Why: the task is the leak under test; the guard's drain is its reaper.

    async def teardown_window() -> None:
        # The parent finishes and its callback spawns the child during
        # the teardown window, after the call-end snapshot.
        release_inner.set()
        await child_spawned.wait()

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body, during_teardown_window=teardown_window)
    assert children and children[0].done(), (
        "the drain must follow a child created by a done callback"
    )
    assert "harness-cb-child" in str(exc_info.value), str(exc_info.value)


async def test_guard_rejects_a_forged_asyncpg_shaped_release() -> None:
    """The allowlist is an identity, not a shape: a coroutine compiled
    under an asyncpg/pool.py filename with the same
    ``PoolConnectionHolder.release`` qualname is not the installed code
    object, so the guard fails the test (the detached-write policy) even
    though the drain completed it. A shape heuristic would let the
    forgery hide a late write."""
    wrote_after_assertions = asyncio.Event()

    release_source = (
        "import asyncio\n"
        "\n"
        "class PoolConnectionHolder:\n"
        "    async def release(self, timeout):\n"
        "        await asyncio.sleep(0)\n"
        "        handler()\n"
    )
    release_module: dict[str, Any] = {}
    exec(  # noqa: S102  # Why: the exec'd module is the forgery the pin rejects: same filename and qualname as asyncpg's release, different code object.
        compile(release_source, "/site-packages/asyncpg/pool.py", "exec"), release_module
    )
    release_module["handler"] = wrote_after_assertions.set
    holder: Any = release_module["PoolConnectionHolder"]()

    async def body() -> None:
        asyncio.create_task(  # noqa: RUF006  # Why: the task is the leak under test; the guard's drain is its reaper.
            holder.release(5.0), name="harness-forged-release"
        )
        assert not wrote_after_assertions.is_set()

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body)
    assert wrote_after_assertions.is_set(), "the drain must have completed the forged task"
    assert "harness-forged-release" in str(exc_info.value), str(exc_info.value)


async def test_release_tail_classifier_accepts_only_the_installed_release() -> None:
    """The classifier's unit pins, both directions: a coroutine created
    from the installed release code object is allowed; the compiled
    forgery (the same filename and qualname) is not."""
    import asyncpg.pool

    real_coro = asyncpg.pool.PoolConnectionHolder.release(object(), 5.0)
    real_task = asyncio.create_task(real_coro, name="harness-classifier-real")
    try:
        assert _is_benign_release_tail(real_task) is True
    finally:
        real_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await real_task

    forged_source = (
        "import asyncio\n"
        "\n"
        "class PoolConnectionHolder:\n"
        "    async def release(self, timeout):\n"
        "        await asyncio.Event().wait()\n"
    )
    forged_module: dict[str, Any] = {}
    exec(  # noqa: S102  # Why: the exec'd module is the forgery the classifier must reject.
        compile(forged_source, "/site-packages/asyncpg/pool.py", "exec"), forged_module
    )
    forged_holder: Any = forged_module["PoolConnectionHolder"]()
    forged_task = asyncio.create_task(forged_holder.release(5.0), name="harness-classifier-forged")
    try:
        assert _is_benign_release_tail(forged_task) is False
    finally:
        forged_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await forged_task


async def test_guard_fails_a_drained_leak_that_is_not_a_release_tail() -> None:
    """The policy's negative direction at the guard level: a drained
    call-end task that is not the installed asyncpg release fails the
    test with its coroutine, even though the drain completed it."""
    minted: list[asyncio.Task[None]] = []

    async def body() -> None:
        minted.append(asyncio.create_task(_parked_forever(), name="harness-anonymous-leak"))

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body)
    smuggled = minted[0]
    assert smuggled.done(), "the drain must have completed the leaked task"
    message = str(exc_info.value)
    assert "harness-anonymous-leak" in message, message


async def test_guard_fails_a_detached_write_that_outlives_the_assertions() -> None:
    """The drain is not a pass for every leak: a task that writes shared
    state AFTER the test's assertions ran is the assertion-before-write
    class, and the guard fails the test even though the drain completed
    the task. A blanket drain-and-pass would hide exactly the late write
    the assertions did not see."""
    wrote_after_assertions = asyncio.Event()
    minted: list[asyncio.Task[None]] = []

    async def body() -> None:
        async def _late_write() -> None:
            # The drain's natural-completion grace steps the loop, so one
            # yield is all the task needs to run after the assertion.
            await asyncio.sleep(0)
            wrote_after_assertions.set()

        minted.append(asyncio.create_task(_late_write(), name="detached-write"))
        # The pre-write assertion: the state the test saw. The write lands
        # after it, during the guard's drain.
        assert not wrote_after_assertions.is_set()

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body)
    assert wrote_after_assertions.is_set(), "the drain must have completed the late write"
    assert "detached-write" in str(exc_info.value), str(exc_info.value)


async def test_guard_drains_a_task_and_the_child_it_spawns() -> None:
    """The drain follows the spawned tree and the failure names it: an
    outliving task spawns a child that is shielded from its parent's
    cancellation, so only the drain's own descendant scan can finish it.
    The guard fails the leaking test and names the child it reaped."""
    child_spawned = asyncio.Event()
    spawned: list[asyncio.Task[None]] = []

    async def _child() -> None:
        await asyncio.Event().wait()

    async def _spawner() -> None:
        await asyncio.sleep(0)
        spawned.append(asyncio.create_task(_child(), name="harness-spawner-child"))
        child_spawned.set()
        # The shield is the point: cancelling the spawner does not reach the
        # child, so a drain that only cancelled the seeds would leave it
        # running into later tests.
        await asyncio.shield(spawned[0])

    async def body() -> None:
        asyncio.create_task(_spawner(), name="harness-spawner")  # noqa: RUF006  # Why: the task is the leak under test; the guard's drain is its reaper.

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body)
    assert child_spawned.is_set(), "the pin's premise: the child was spawned during the drain"
    assert spawned[0].done(), "the drain must follow the spawned child to completion"
    assert "harness-spawner-child" in str(exc_info.value), str(exc_info.value)


async def test_guard_leaves_an_unrelated_teardown_task_alone() -> None:
    """The drain's ownership is causal: a call-owned leak drains (and
    fails the test, not being a release tail) while an unrelated task
    created by the teardown window runs untouched, because its ancestry
    reaches none of the call-owned seeds."""
    leak_done = asyncio.Event()
    minted: list[asyncio.Task[None]] = []
    teardown_tasks: list[asyncio.Task[None]] = []

    async def body() -> None:
        async def _leak() -> None:
            await asyncio.sleep(0)
            leak_done.set()

        minted.append(asyncio.create_task(_leak(), name="harness-call-leak"))

    async def teardown_window() -> None:
        teardown_tasks.append(
            asyncio.create_task(_parked_forever(), name="harness-unrelated-teardown")
        )

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body, during_teardown_window=teardown_window)
    assert leak_done.is_set(), "the call-owned leak drains"
    assert "harness-call-leak" in str(exc_info.value), str(exc_info.value)
    assert teardown_tasks, "the pin's premise: the teardown task exists"
    assert not teardown_tasks[0].done(), (
        "the unrelated teardown task must not be drained or cancelled"
    )
    teardown_tasks[0].cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await teardown_tasks[0]


async def test_guard_drains_an_orphan_child_of_a_finished_call_task() -> None:
    """The ownership is causal through finished parents: a call-owned
    task pending at call end finishes during the teardown window and
    leaves a live child; the child descends from the window's task, so
    the drain completes it too, and the failure names the tree."""
    children: list[asyncio.Task[None]] = []
    release_parent = asyncio.Event()
    child_spawned = asyncio.Event()

    async def _child() -> None:
        await asyncio.Event().wait()

    async def body() -> None:
        async def _parent() -> None:
            await release_parent.wait()
            children.append(asyncio.create_task(_child(), name="harness-orphan-child"))
            child_spawned.set()

        asyncio.create_task(_parent(), name="harness-orphan-parent")  # noqa: RUF006  # Why: the task is the leak under test; the guard's drain is its reaper.

    async def teardown_window() -> None:
        # Let the parent finish and spawn the child inside the teardown
        # window, after the call-end snapshot.
        release_parent.set()
        await child_spawned.wait()

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body, during_teardown_window=teardown_window)
    assert children and children[0].done(), (
        "the drain must follow the finished parent's child to completion"
    )
    assert "harness-orphan-child" in str(exc_info.value), str(exc_info.value)


async def test_guard_leaves_a_fixture_owned_task_alone() -> None:
    """A task a function fixture started (after the guard's setup, before
    the call) is in the call-start snapshot and the drain's ownership
    excludes it: the guard neither drains nor cancels it, and the test
    passes."""
    fixture_tasks: list[asyncio.Task[None]] = []

    async def during_setup() -> None:
        fixture_tasks.append(asyncio.create_task(_parked_forever(), name="harness-fixture-owned"))

    async def body() -> None:
        await asyncio.sleep(0)

    item = await _drive_guarded_call(body, during_setup=during_setup)
    assert fixture_tasks, "the pin's premise: the fixture task exists"
    assert not fixture_tasks[0].cancelled(), "the guard must not cancel a fixture's task"
    assert not fixture_tasks[0].done()
    sections = _leaked_sections(item)
    assert not sections, f"the fixture task must not be named as a leak: {sections}"
    fixture_tasks[0].cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await fixture_tasks[0]


async def test_guard_fails_a_survivor_within_the_drain_bound() -> None:
    """A task that ignores cancellation survives the drain: the guard
    fails the leaking test within the drain bound and names the
    survivor. The task re-parks on a release event the pin fires
    afterwards, so it exits on its own and the module loop's teardown is
    not held."""
    release = asyncio.Event()
    handles: list[asyncio.Task[None]] = []

    async def _stubborn() -> None:
        while not release.is_set():
            try:
                await asyncio.wait_for(release.wait(), timeout=0.05)
            except (TimeoutError, asyncio.CancelledError):
                continue  # the pin's survivor: cancellation is absorbed, not honoured

    async def body() -> None:
        handles.append(asyncio.create_task(_stubborn(), name="harness-survivor"))

    started = asyncio.get_running_loop().time()
    try:
        with pytest.raises(pytest.fail.Exception) as exc_info:
            await _drive_guarded_call(body)
        elapsed = asyncio.get_running_loop().time() - started
        assert "harness-survivor" in str(exc_info.value), str(exc_info.value)
        assert elapsed < 1.0, f"the drain bound did not hold: {elapsed:.2f}s"
    finally:
        # Even a missing guard verdict must not strand the stubborn task on
        # the module loop and turn this pin's failure into a suite-wide hang.
        release.set()
        if handles:
            handles[0].cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(handles[0], timeout=5.0)


async def test_guard_catches_a_fixture_looking_task_name_smuggled_by_the_body() -> None:
    """The exemption is SET MEMBERSHIP (pending when the call phase
    started), never the task's NAME: a test body that mints a task with a
    fixture-looking name and abandons it is drained and named by the
    guard like any other leak. A name-based exemption would let a real
    leak sail past wearing a trustworthy label: the drained-leak report
    section must carry the smuggled task's name."""
    minted: list[asyncio.Task[object]] = []

    async def body() -> None:
        minted.append(asyncio.create_task(_parked_forever(), name="fixture-owned-fake"))

    with pytest.raises(pytest.fail.Exception) as exc_info:
        await _drive_guarded_call(body)
    smuggled = minted[0]
    assert smuggled.done(), "the drain must have completed the smuggled leak"
    message = str(exc_info.value)
    assert "fixture-owned-fake" in message, (
        f"a fixture-looking name smuggled a real leak past the guard: {message}"
    )


async def test_guard_passes_a_genuinely_fixture_owned_task() -> None:
    """The exemption's non-leak direction, through the real machinery: a
    task pending before the call phase (a function fixture's long-lived
    worker, minted at setup) is in the guard's baseline and the hook's
    call-start snapshot, so the guard scores the test green even though
    the task is still pending at teardown - its owner reaps it. Without
    this direction the call-window snapshot would red every test that
    inherits a task from an async fixture."""
    fixture_owned = asyncio.create_task(_parked_forever(), name="harness-wiring-fixture-owned")
    try:

        async def body() -> None:
            return None

        # No failure: the guard teardown ends the generator cleanly
        # (StopAsyncIteration), never pytest.fail.
        await _drive_guarded_call(body)
    finally:
        fixture_owned.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await fixture_owned


# ── The run-isolation naming seam ──────────────────────────────────
#
# Serial bare-``pytest`` runs share ``/tmp/pytest-of-<user>`` (the shared-pair
# state dir) across all invocations and checkouts, and the pre-token hash
# inputs were only ``(worker-or-"master", module)`` - invocation-invariant.
# Two overlapping serial runs of the same module therefore landed on the same
# database on the same shared pair, and each run's module teardown
# ``drop database ... with (force)`` killed the other run's live pools
# mid-test. The run token mixes the invocation-unique basetemp dir name into
# every hash input; under xdist the worker id already is invocation-unique, so
# behavior there is unchanged.


class _StubModuleRequest:
    """The ``request.module.__name__`` / ``request.node.nodeid`` surfaces the
    naming helpers read - lets the tests vary hash inputs without building a
    real ``FixtureRequest``."""

    def __init__(self) -> None:
        self.module = SimpleNamespace(__name__="tests.test_harness_guards")
        self.node = SimpleNamespace(nodeid="tests/test_harness_guards.py::test_stub")


def test_module_db_names_diverge_across_serial_run_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two concurrent serial runs of this module hash to DIFFERENT databases
    and schemas - the per-run token is part of every hash input."""
    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    stub = cast(pytest.FixtureRequest, _StubModuleRequest())
    db_names: set[str] = set()
    module_schemas: set[str] = set()
    test_schemas: set[str] = set()
    for token in ("pytest-41", "pytest-42"):
        monkeypatch.setenv(RUN_TOKEN_ENV_VAR, token)
        db_names.add(_module_db_name(stub))
        module_schemas.add(_schema_name_from_module(stub))
        test_schemas.add(_schema_name_from_test(stub))
    assert len(db_names) == 2, f"module database names collide: {db_names}"
    assert len(module_schemas) == 2, f"module schema names collide: {module_schemas}"
    assert len(test_schemas) == 2, f"test schema names collide: {test_schemas}"


def test_run_isolation_token_prefers_the_published_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """The published run token wins over the xdist worker id - the conftest
    derives the token once at session start and the helpers read that seam."""
    monkeypatch.setenv(RUN_TOKEN_ENV_VAR, "pytest-41")
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw3")
    assert run_isolation_token() == "pytest-41"


def test_xdist_hash_inputs_are_unchanged_by_the_token_seam(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under xdist, publishing the worker id as the run token yields the same
    database name as having no published token, while a distinct serial run
    token produces a distinct name."""
    stub = cast(pytest.FixtureRequest, _StubModuleRequest())
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw0")

    monkeypatch.delenv(RUN_TOKEN_ENV_VAR, raising=False)
    without_token = _module_db_name(stub)

    monkeypatch.setenv(RUN_TOKEN_ENV_VAR, "gw0")
    with_worker_token = _module_db_name(stub)

    monkeypatch.setenv(RUN_TOKEN_ENV_VAR, "pytest-99")
    with_serial_token = _module_db_name(stub)

    assert with_worker_token == without_token
    assert with_serial_token != without_token


def test_session_publishes_run_isolation_token(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """The session conftest publishes the token before any naming helper
    runs: the invocation-unique basetemp PATH (the numbered invocation dir
    PLUS the xdist worker's own subdirectory - invocation-unique and
    worker-distinct in one string, and distinct from any subprocess
    pytest's own fresh numbered dir - the mutual-drop class's root fix).
    The OLD token (the bare worker id, or the basetemp NAME alone) failed
    one of the two uniqueness legs: ``gw7`` is identical in every ``-n 8``
    invocation on the box, so a parent session and its own subprocess
    pytest (the scratch scenarios) hashed the same (token, module) pairs to
    the same database names on one cluster, and each side's
    ``DROP DATABASE ... WITH (FORCE)`` killed the other's live connections
    mid-test. The full path is unique per invocation, per worker, and per
    subprocess, by construction."""
    token = os.environ.get(RUN_TOKEN_ENV_VAR)
    assert token is not None, "session fixture did not publish the run token"
    assert token == str(tmp_path_factory.getbasetemp())


# ── The warn-once stamp reset ───────────────────────────────────────
#
# A warned path stamps a process-global dict with a 60s log window, so a
# later warning-existence pin in the same worker finds its warning
# suppressed - an order-dependent red. The autouse reset clears every
# stamp in place; this pin holds every stamp the reset owns.


def test_warn_once_stamp_reset_clears_every_module_stamp_in_place() -> None:
    """The ``_reset_warn_once_stamps`` autouse fixture's reset must clear
    every module's log-once stamps IN PLACE (importers may hold the dict
    by value) and must be idempotent across calls.

    The pollution class it closes: a test that drives a warned path
    stamps the process-global dict; a later warning-existence pin in the
    same worker finds its warning suppressed inside the 60s log window -
    an order-dependent red under pytest-randomly. A stamp the reset misses
    reopens the class, so a new module-level warn stamp must join
    ``_reset_warn_once_stamps_reset``.
    """
    import taskq.progress._publish as publish_mod
    import taskq.worker._consumer as consumer_mod
    import taskq.worker.dispatch as dispatch_mod
    import taskq.workflows._sweep as wf_sweep_mod

    owners = [
        (dispatch_mod, "_reporter_defect_warned"),
        (consumer_mod, "_dependency_failure_warned"),
        (publish_mod, "_publish_failure_warned"),
        (wf_sweep_mod, "_null_stamp_last_warned"),
    ]
    stamps = [getattr(module, attr) for module, attr in owners]
    for stamp in stamps:
        stamp["test-stamp"] = 123.0
    _reset_warn_once_stamps_reset()
    for (module, attr), stamp in zip(owners, stamps, strict=True):
        assert stamp.get("test-stamp") is None, (
            f"{module.__name__}.{attr} survived the warn-once stamp reset - a "
            "warning-existence pin against it is order-dependent again"
        )
        assert getattr(module, attr) is stamp, (
            f"{module.__name__}.{attr} was rebound instead of cleared in place - "
            "importers holding the dict by value keep the stale stamps"
        )


# ── The workflow schema cache clear ─────────────────────────────────
#
# Template-cloned PG modules share the schema name ``tq_mod`` within one
# xdist worker, so ``_clear_workflow_schema_caches`` must evict the
# schema's entries from every workflow process-global cache between
# modules. Its lazy ``sys.modules.get`` keeps non-workflow test modules
# from forcing the ``taskq.workflows`` import, but once a module IS
# loaded the clear must hit its real seams and fail loudly on drift -
# a silent no-op here leaves the stale schema's caches poisoning the
# next module in the same worker.


def test_schema_cache_clear_evicts_the_schema_and_leaves_others_intact() -> None:
    """A populated emit sweep cursor and a populated emit capability verdict
    for the cleared schema are gone after the clear, while entries for an
    unrelated schema in the same caches survive untouched."""
    import taskq.workflows._capability as cap_mod
    import taskq.workflows._emit as emit_mod
    from taskq._ids import new_uuid

    schema, other = "tq_cleared_by_the_pin", "tq_left_alone_by_the_pin"
    cursors = emit_mod._SWEEP_CURSORS
    verdicts_by_scope = cap_mod._EMIT_OBJECTS_OK

    class _WeakRefableScope:
        """A stand-in connection scope: the capability cache keys its verdict
        dicts by one, and a bare ``object()`` instance is not weakref-able."""

    scope = _WeakRefableScope()
    other_cursor = str(new_uuid())
    cursors[schema] = str(new_uuid())
    cursors[other] = other_cursor
    verdicts_by_scope[scope] = {schema: "smallint", other: "bigint"}
    try:
        harness_conftest._clear_workflow_schema_caches(schema)

        assert schema not in cursors, "the sweep cursor survived the schema clear"
        assert cursors[other] == other_cursor, "the clear ate an unrelated schema's cursor"
        assert verdicts_by_scope[scope] == {other: "bigint"}, (
            "the clear must evict only the cleared schema's capability verdicts"
        )
    finally:
        cursors.pop(schema, None)
        cursors.pop(other, None)
        verdicts_by_scope.pop(scope, None)


def test_schema_cache_clear_fails_loudly_when_a_cache_seam_is_renamed() -> None:
    """A renamed or removed cache seam must raise out of the clear, not
    silently no-op and leave the stale schema's caches in place across the
    xdist module boundary."""
    import taskq.workflows._capability as cap_mod
    import taskq.workflows._emit as emit_mod

    with pytest.MonkeyPatch.context() as patched:
        patched.delattr(emit_mod, "_SWEEP_CURSORS")
        with pytest.raises(AttributeError):
            harness_conftest._clear_workflow_schema_caches("tq_mod")
    with pytest.MonkeyPatch.context() as patched:
        patched.delattr(cap_mod, "reset_emit_capability_cache")
        with pytest.raises(AttributeError):
            harness_conftest._clear_workflow_schema_caches("tq_mod")


# ── The SSE library watcher settle ──────────────────────────────────
#
# tests/_sse_asgi ends sse-starlette's per-thread shutdown watcher through the
# library's public application-exit contract, so the leak guard needs no
# private-implementation classifier and the SSE-driving helpers own the
# lifecycle in-call. These pins drive the real machinery: a real
# EventSourceResponse-family stream minted by a direct ASGI GET must leave
# nothing pending when the drive wrapper exits, and the public flag must come
# back to its prior value - also when two settles overlap in flight.


async def test_sse_watcher_settle_ends_the_minted_watcher_and_restores_the_flag() -> None:
    """A direct ASGI GET of an ``EventSourceResponse``-family response
    mints the library's shutdown watcher; the drive wrapper must end it
    inside the call - nothing the drive minted stays pending, which is
    exactly what the leak guard would otherwise fail - and restore the
    public application-exit flag (a flag left set ends every later SSE
    stream in the process the moment it starts)."""
    pytest.importorskip("fastapi")
    pytest.importorskip("sse_starlette")
    from sse_starlette.event import ServerSentEvent
    from sse_starlette.sse import AppStatus

    from taskq.web._sse_limit import ManagedEventSourceResponse
    from tests._sse_asgi import settled_sse_shutdown_watcher

    async def _one_event() -> AsyncGenerator[ServerSentEvent, None]:
        yield ServerSentEvent(data="settled")

    response = ManagedEventSourceResponse(_one_event())
    body: list[bytes] = []
    request_delivered = False

    async def receive() -> dict[str, Any]:
        # The first call hands the listener its request message; every
        # later call parks until the finished stream's task group cancels
        # the listener (a never-suspending receive would busy-spin it and
        # starve the loop).
        nonlocal request_delivered
        if not request_delivered:
            request_delivered = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.Event().wait()
        raise AssertionError(
            "unreachable"
        )  # pragma: no cover  # Why: the park above only returns by cancellation, when the finished stream's task group cancels the listener.

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.body" and message.get("body"):
            body.append(bytes(message["body"]))

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/",
        "raw_path": b"/",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"test")],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }

    flag_before = AppStatus.should_exit
    before = asyncio.all_tasks()
    async with settled_sse_shutdown_watcher(exit_wait=0.75):
        await response(scope, receive, send)

    assert b"".join(body), "the drive must have streamed the event"
    pending = {task for task in asyncio.all_tasks() - before if not task.done()}
    assert not pending, (
        f"the drive left task(s) pending - the watcher settle is load-bearing: {pending!r}"
    )
    assert AppStatus.should_exit is flag_before, (
        "the settle must restore the public application-exit flag"
    )


async def test_sse_watcher_settle_restores_the_flag_when_settles_overlap() -> None:
    """Two settles in flight at once - one still waiting when the second
    enters, the shape a drive whose stream left a task behind produces -
    must keep the flag set until the LAST settle finishes and then
    restore the flight's recorded prior value. A per-settle save/restore
    exits the first finisher with the flag already down and the last with
    the True the second entrant observed; either way the flag is wrong
    for the rest of the process, and a flag stuck set ends every later
    SSE stream the moment it starts."""
    pytest.importorskip("sse_starlette")
    from sse_starlette.sse import AppStatus

    from tests._sse_asgi import settle_sse_library_watcher

    flag_before = AppStatus.should_exit
    release_a = asyncio.Event()
    release_b = asyncio.Event()

    async def _gated(release: asyncio.Event) -> None:
        await release.wait()

    gated_a = asyncio.create_task(_gated(release_a), name="harness-settle-overlap-a")
    gated_b = asyncio.create_task(_gated(release_b), name="harness-settle-overlap-b")

    # Entrant A: records the flag's prior value, sets it, waits on gated_a.
    since_a = frozenset(asyncio.all_tasks() - {gated_a})
    settle_a = asyncio.create_task(settle_sse_library_watcher(since_a, exit_wait=0.75))
    await asyncio.sleep(0)
    assert AppStatus.should_exit is True, "entrant A must be in flight"

    # Entrant B joins the open flight and observes the already-set flag;
    # that value must not become the flight's baseline.
    since_b = frozenset(asyncio.all_tasks() - {gated_b})
    settle_b = asyncio.create_task(settle_sse_library_watcher(since_b, exit_wait=0.75))
    await asyncio.sleep(0)

    # The first finisher must not restore while the flight is open.
    release_a.set()
    await settle_a
    assert AppStatus.should_exit is True, (
        "the first settle to finish must not restore while the flight is open"
    )

    release_b.set()
    await settle_b
    assert AppStatus.should_exit is flag_before, (
        "the last settle to finish must restore the flight's recorded prior "
        "value - a flag left set ends every later SSE stream as it starts"
    )


# ── The soak's stage-2 residue reap, against its contract ───────────
#
# stop_worker_and_reap_bootstrap's stage 2 must hold its bound, name any
# survivor, surface a reaped task's real crash (a swallowed crash is a silent
# give-up: the doctrine is that a teardown that cannot finish is a finding),
# and stay silent when every reaped task honoured its cancellation. The
# baseline is snapshotted immediately before minting, so the reap's residue is
# exactly what these pins mint.

#: Wall-clock slack the stage-2 pins allow on top of their 0.05s reap bound.
_SOAK_REAP_SLACK_SECONDS = 1.0


async def _soak_reap_swallower(release: asyncio.Event) -> None:
    """A residue task that absorbs one cancellation and re-parks: the
    shape the reap's loud failure exists for (a sibling that survives
    cancel+await). Released by the pin's finally so it ends cleanly."""
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        await release.wait()


async def _soak_reap_crasher() -> None:
    """A residue task that catches its cancellation and dies with a REAL
    exception instead - a bootstrap cleanup that raised."""
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        raise ValueError("soak-reap-crasher boom") from None


async def test_soak_stage2_names_a_survivor_within_its_bound() -> None:
    """A residue task that swallows the cancellation survives the bounded
    await: stage 2 must fail LOUDLY, naming the survivor, and the bound
    must HOLD (the reap returns within reap_timeout + slack, not after
    some unbounded wait)."""
    baseline = frozenset(asyncio.all_tasks())
    worker_task = asyncio.create_task(_noop(), name="soak-reap-done-worker")
    await worker_task
    release = asyncio.Event()
    swallower = asyncio.create_task(_soak_reap_swallower(release), name="soak-reap-swallower")
    # The residue stage's cancels land mid-await in the real bootstrap (a
    # wedged sibling is always mid-run): let the swallower reach its park
    # point, because a cancel delivered before a task's first step throws
    # into the coroutine at position 0 - before its try is entered - and
    # the task dies cancelled instead of swallowing.
    await asyncio.sleep(0)
    started = asyncio.get_running_loop().time()
    try:
        with pytest.raises(AssertionError) as exc_info:
            await stop_worker_and_reap_bootstrap(worker_task, baseline, reap_timeout=0.05)
        elapsed = asyncio.get_running_loop().time() - started
        assert elapsed < 0.05 + _SOAK_REAP_SLACK_SECONDS, (
            f"the reap's bound did not hold: {elapsed:.2f}s"
        )
        message = str(exc_info.value)
        assert "TEARDOWN LEAK" in message
        assert "cancel+await for 0.05s" in message
        assert "soak-reap-swallower" in message, f"the survivor was not named: {message}"
    finally:
        release.set()
        swallower.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await swallower


async def test_soak_stage2_surfaces_a_reaped_task_crash() -> None:
    """A residue task that dies with a REAL exception instead of the
    delivered cancellation is a bootstrap finding, not silence: stage 2
    must name the task and its exception. The unguarded shape retrieved
    the exception and suppressed it - a crashing cleanup scored green."""
    baseline = frozenset(asyncio.all_tasks())
    worker_task = asyncio.create_task(_noop(), name="soak-reap-done-worker")
    await worker_task
    crasher = asyncio.create_task(_soak_reap_crasher(), name="soak-reap-crasher")
    # Same mid-await discipline: the crasher must be parked in its try when
    # the reap's cancel arrives, so it can die with its real exception.
    await asyncio.sleep(0)
    with pytest.raises(AssertionError) as exc_info:
        await stop_worker_and_reap_bootstrap(worker_task, baseline, reap_timeout=0.05)
    message = str(exc_info.value)
    assert "TEARDOWN CRASH" in message
    assert "soak-reap-crasher" in message, f"the crashed task was not named: {message}"
    assert "soak-reap-crasher boom" in message, f"the crash's exception was not surfaced: {message}"
    assert crasher.done(), "the reap must not leave the crashed task behind"


async def test_soak_stage2_stays_silent_when_residue_honours_cancel() -> None:
    """The quiet direction: residue that honours its cancellation is
    reaped without a raise - the reap's red is for survivors and
    crashes, not for cancellation working as delivered."""
    baseline = frozenset(asyncio.all_tasks())
    worker_task = asyncio.create_task(_noop(), name="soak-reap-done-worker")
    await worker_task
    honest = asyncio.create_task(_parked_forever(), name="soak-reap-honest")
    await stop_worker_and_reap_bootstrap(worker_task, baseline, reap_timeout=0.05)
    assert honest.cancelled() or honest.done()


class _LedgerConnection:
    def __init__(
        self,
        *,
        setup_error: Exception | None = None,
        drop_error: BaseException | None = None,
        close_error: Exception | None = None,
    ):
        self.setup_error = setup_error
        self.drop_error = drop_error
        self.close_error = close_error
        self.statements: list[str] = []
        self.closed = False

    async def execute(self, statement: str) -> None:
        self.statements.append(statement.lstrip())
        if statement.lstrip().startswith("CREATE TABLE") and self.setup_error is not None:
            raise self.setup_error
        if statement.lstrip().startswith("DROP TABLE") and self.drop_error is not None:
            raise self.drop_error

    async def close(self) -> None:
        self.closed = True
        if self.close_error is not None:
            raise self.close_error


def _raw_sys_ledger(connection: _LedgerConnection, monkeypatch: pytest.MonkeyPatch) -> Any:
    import asyncpg

    from tests.system_e2e import conftest as system_conftest

    async def _connect(*_args: object, **_kwargs: object) -> _LedgerConnection:
        return connection

    monkeypatch.setattr(asyncpg, "connect", _connect)
    raw_fixture = inspect.unwrap(system_conftest.sys_ledger)
    return raw_fixture("postgresql://unused", SimpleNamespace(schema_name="ledger_test"))


async def test_sys_ledger_drops_table_and_closes_connection_on_normal_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _LedgerConnection()
    fixture = _raw_sys_ledger(connection, monkeypatch)

    yielded = await fixture.__anext__()
    assert yielded is connection
    assert not connection.closed

    with pytest.raises(StopAsyncIteration):
        await fixture.__anext__()

    assert connection.closed
    assert [stmt.split(maxsplit=2)[:2] for stmt in connection.statements] == [
        ["CREATE", "TABLE"],
        ["DROP", "TABLE"],
    ]


async def test_sys_ledger_closes_the_connection_when_setup_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _LedgerConnection(setup_error=RuntimeError("setup failed"))
    fixture = _raw_sys_ledger(connection, monkeypatch)

    with pytest.raises(RuntimeError, match="setup failed"):
        await fixture.__anext__()

    assert connection.closed
    assert not any(stmt.startswith("DROP TABLE") for stmt in connection.statements)


async def test_sys_ledger_close_failure_does_not_replace_a_setup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _LedgerConnection(
        setup_error=RuntimeError("setup failed"),
        close_error=RuntimeError("close failed"),
    )
    fixture = _raw_sys_ledger(connection, monkeypatch)

    with pytest.raises(RuntimeError, match="setup failed"):
        await fixture.__anext__()

    assert connection.closed
    assert not any(stmt.startswith("DROP TABLE") for stmt in connection.statements)


async def test_sys_ledger_drop_failure_closes_the_connection_and_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _LedgerConnection(drop_error=RuntimeError("drop failed"))
    fixture = _raw_sys_ledger(connection, monkeypatch)
    await fixture.__anext__()

    with pytest.raises(RuntimeError, match="drop failed"):
        await fixture.__anext__()

    assert connection.closed


async def test_sys_ledger_close_failure_propagates_when_drop_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _LedgerConnection(close_error=RuntimeError("close failed"))
    fixture = _raw_sys_ledger(connection, monkeypatch)
    await fixture.__anext__()

    with pytest.raises(RuntimeError, match="close failed"):
        await fixture.__anext__()

    assert connection.closed


async def test_sys_ledger_close_failure_does_not_replace_drop_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _LedgerConnection(
        drop_error=asyncio.CancelledError(),
        close_error=RuntimeError("close failed"),
    )
    fixture = _raw_sys_ledger(connection, monkeypatch)
    await fixture.__anext__()

    with pytest.raises(asyncio.CancelledError):
        await fixture.__anext__()

    assert connection.closed


async def test_sys_ledger_close_failure_does_not_replace_a_drop_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _LedgerConnection(
        drop_error=RuntimeError("drop failed"),
        close_error=RuntimeError("close failed"),
    )
    fixture = _raw_sys_ledger(connection, monkeypatch)
    await fixture.__anext__()

    with pytest.raises(RuntimeError, match="drop failed"):
        await fixture.__anext__()

    assert connection.closed
