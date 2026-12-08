"""Task cancellation reaper helpers.

``reap_cancelled_child`` awaits a just-cancelled child task and suppresses only
the child's own cancellation. A bare ``contextlib.suppress(asyncio.CancelledError)``
would also swallow a concurrent cancellation of the caller task itself; the
reaper compares the caller's ``cancelling()`` count across the await (and checks
whether the awaited future is still pending) so a pre-existing cancellation
count on the caller never misclassifies the child's cancellation while a fresh
cancellation of the caller always propagates.

``cancel_and_reap_tasks`` is the multi-waiter form used at teardown: cancel
every pending waiter, reap every one of them, and re-raise any concurrent
cancellation of the caller only after the last child has settled.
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
    """Await a cancelled child task, suppressing only the child's cancellation.

    A new cancellation arriving on the caller task during the await propagates
    instead of being swallowed, while a pre-existing cancellation count on the
    caller (for example during ``async with`` unwinding or an
    ``except asyncio.CancelledError`` cleanup block) does not misclassify the
    child's cancellation as a fresh cancellation of the caller.
    """
    me = asyncio.current_task()
    before_cancelling = me.cancelling() if me is not None else 0
    try:
        await task
    except asyncio.CancelledError:
        if me is not None and (
            me.cancelling() > before_cancelling
            or (isinstance(task, asyncio.Future) and not task.done())
        ):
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
