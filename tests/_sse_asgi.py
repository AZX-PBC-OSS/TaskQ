"""Ending sse-starlette's per-thread shutdown watcher after a test drives
a real SSE response through ASGI.

``EventSourceResponse.__call__`` — the non-HEAD path every
``ManagedEventSourceResponse`` stream takes — starts the library's
shutdown watcher: a detached task, one per thread, that polls every 0.5 s
for the application-exit signal and otherwise never ends (upstream's
cooperative-shutdown design). A test that drives a real SSE response
through ASGI on the module event loop mints it; no test holds the task
reference, and the conftest leak guard correctly counts an unended
watcher as a leaked task. The drive that minted it ends it, inside the
call — never a teardown-time classifier, which would have to track the
library's private implementation to recognize the task.

The supported lifecycle is the library's public application-exit
contract: ``AppStatus.should_exit``, the attribute the library's own
``AppStatus.disable_automatic_graceful_drain`` documentation instructs
applications to set at shutdown. Setting it makes the watcher break its
poll, broadcast to the registered exit events, and return on its own;
its ``finally`` re-arms the per-thread flag, so the next drive mints a
fresh watcher. The attribute is process-global, so the settle is
flight-tracked: the first settle in a flight records the attribute's
prior value, every entrant sets it, and the last to finish restores the
recorded value — overlapping settles (one drive's settle still waiting
when another enters) cannot strand the flag set, whatever upstream
mints. While it is set, no other test can be streaming (one test runs
at a time in a worker), and a later drive in the same test starts from
the restored value. The attribute is public and
identical across the supported ``sse-starlette>=3.4.6`` range, so a
release that moves the contract fails these imports loudly at the drive
sites instead of an unrelated teardown guard misfiring.

Tasks the drive minted that do not end under the signal are left
pending: a genuine leak stays the leak guard's to name.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Set

from sse_starlette.sse import AppStatus

#: The watcher polls every 0.5 s; four poll cycles of headroom for a
#: loaded runner before the minted tasks are left to the leak guard.
_WATCHER_EXIT_WAIT_SECS = 2.0

#: Settles in flight, and the flag value the FIRST entrant in the current
#: flight observed. The restore is the LAST finisher's job: a settle
#: entering while another is in flight reads an already-set flag, and
#: restoring that per-settle value would strand it set for the rest of
#: the process. Plain module state, mutated only in synchronous stretches
#: (no await sits between any read and its write), so cooperative
#: scheduling keeps the accounting exact.
_settles_in_flight = 0
_settles_flag_baseline = False


async def settle_sse_library_watcher(since: Set[asyncio.Task[object]]) -> None:
    """End the shutdown watcher minted since *since*, and nothing else.

    Sets the library's public application-exit flag, waits a bounded time
    for the tasks minted since *since* to finish under it, and restores
    the flag's prior value: the first settle in a flight records that
    value and the last to finish restores it, so overlapping settles
    cannot strand the flag set. Completed tasks' outcomes are retrieved,
    so a task that died with a real exception is never reported
    unretrieved. Tasks still pending when the bound expires are left
    exactly as they are: the leak guard names them, which is the point.
    """
    global _settles_in_flight, _settles_flag_baseline
    current = asyncio.current_task()
    pending = {
        task for task in asyncio.all_tasks() - since if not task.done() and task is not current
    }
    if not pending:
        return
    if _settles_in_flight == 0:
        _settles_flag_baseline = AppStatus.should_exit
    AppStatus.should_exit = True
    _settles_in_flight += 1
    try:
        done, _left_pending = await asyncio.wait(pending, timeout=_WATCHER_EXIT_WAIT_SECS)
        for task in done:
            with contextlib.suppress(asyncio.CancelledError):
                task.exception()
    finally:
        _settles_in_flight -= 1
        if _settles_in_flight == 0:
            AppStatus.should_exit = _settles_flag_baseline


@contextlib.asynccontextmanager
async def settled_sse_shutdown_watcher() -> AsyncGenerator[None, None]:
    """Wrap one direct ASGI drive of an ``EventSourceResponse``-family
    response so the shutdown watcher it mints is ended on every exit.

    The snapshot is taken before the drive and the settle runs in the
    ``finally``, so the abort paths — a send failure, a client disconnect
    surfacing as an exception — end the watcher too. Drives that mint
    nothing (HEAD short-circuits, ``ManagedStreamingResponse`` streams)
    settle no task and return immediately.
    """
    before: set[asyncio.Task[object]] = asyncio.all_tasks()
    try:
        yield
    finally:
        await settle_sse_library_watcher(before)
