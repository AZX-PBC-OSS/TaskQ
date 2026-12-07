"""the REAPER (the silent-swallow class's one legal home).

``reap_cancelled_child`` awaits a just-CANCELLED child task: the
``task.cancel()`` + ``await task`` reaper shape needs the await's
CancelledError contained — but a BARE
``contextlib.suppress(asyncio.CancelledError)`` also contains the
REAPER'S own concurrent cancellation (the shutdown's cancel dies inside
the suppress and the reaper runs on — the F-DEMO-2 finding). The
helper suppresses only the CHILD'S cancel: the uncancel accounting
distinguishes the two (the child's cancel never touched this task's
count; the reaper's own did) and re-raises what belongs to the reaper.

``cancel_and_reap_tasks`` is the multi-waiter form callers reach for at
every teardown: cancel every pending waiter, reap every one of them, and
re-raise the caller's own concurrent cancellation only after the last
child is settled.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Coroutine, Iterable
from typing import Any

__all__ = ["cancel_and_reap_tasks", "reap_cancelled_child"]

#: Anything cancel-shaped and awaitable: a Task[T] of any T, a Future, a
#: coroutine wrapper — the reaper's callers pass the task objects they
#: just cancelled, whose result types vary freely (the variance is why a
#: Future[object] parameter refused Task[None]).
type TaskLike = Awaitable[object] | Coroutine[object, object, object]


async def reap_cancelled_child(task: TaskLike) -> None:
    """Await a just-CANCELLED child task, suppressing only the CHILD'S
    own cancellation. A concurrent cancellation of THIS task (the
    shutdown's own cut) propagates — never swallowed."""
    try:
        await task
    except asyncio.CancelledError:
        me = asyncio.current_task()
        if me is not None and me.cancelling():
            raise


async def cancel_and_reap_tasks(tasks: Iterable[asyncio.Task[Any]]) -> None:
    """Tear down a set of waiter tasks: cancel all, then reap all, preserving
    the caller's own concurrent cancellation for last.

    The order is the whole contract. Cancelling and reaping one waiter per
    lap would let the reaper's own concurrent cancellation (the shutdown's
    cut arriving mid-reap) re-raise out of the first reap and orphan the
    remaining waiters — a cancelled-not-awaited task leaking onto the loop.
    The caller's cancellation is preserved, only sequenced: re-raised after
    the bounded reap completes, never swallowed.
    """
    pending = [task for task in tasks if not task.done()]
    for task in pending:
        task.cancel()
    own: asyncio.CancelledError | None = None
    for task in pending:
        try:
            await reap_cancelled_child(task)
        except asyncio.CancelledError as exc:
            own = exc
    if own is not None:
        raise own
