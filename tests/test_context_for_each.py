"""Unit tests for ``JobContext.for_each`` per-item fault isolation (no PG required)."""

import asyncio
import functools
import traceback
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import FrozenInstanceError
from datetime import timedelta

import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq.context import ItemOutcomes
from taskq.exceptions import (
    BatchAbortedError,
    ReservationUnavailable,
    RetryAfter,
    Snooze,
)
from tests._progress_context import make_progress_context


async def _record(seen: list[str], item: str) -> None:
    seen.append(item)


class _RecordingCallable:
    """A callable object whose ``__call__`` is async, i.e. returns a coroutine."""

    def __init__(self, seen: list[str]) -> None:
        self._seen = seen

    async def __call__(self, item: str) -> None:
        self._seen.append(item)


def _make_lambda(seen: list[str]) -> Callable[[str], Awaitable[None]]:
    return lambda item: _record(seen, item)


def _make_partial(seen: list[str]) -> Callable[[str], Awaitable[None]]:
    return functools.partial(_record, seen)


def _make_callable_object(seen: list[str]) -> Callable[[str], Awaitable[None]]:
    return _RecordingCallable(seen)


# ── Collection ──────────────────────────────────────────────────────────


async def test_all_items_succeed_reports_the_tally() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []

    async def process(item: int) -> None:
        seen.append(item)

    outcomes = await ctx.for_each([1, 2, 3], process)

    assert outcomes.total == 3
    assert outcomes.succeeded == 3
    assert outcomes.failed == []
    assert outcomes.failed_count == 0
    assert seen == [1, 2, 3]


async def test_next_item_does_not_start_until_the_current_await_completes() -> None:
    ctx = make_progress_context(None)
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    seen: list[str] = []

    async def process(item: int) -> None:
        seen.append(f"start:{item}")
        if item == 1:
            first_started.set()
            await release_first.wait()
        seen.append(f"finish:{item}")

    pass_task = asyncio.create_task(ctx.for_each([1, 2], process))
    try:
        await asyncio.wait_for(first_started.wait(), timeout=1)
        # Let any erroneously eager sibling reach its first suspension before
        # observing which items started.
        await asyncio.sleep(0)
        started_before_release = seen.copy()
    finally:
        release_first.set()
        await pass_task

    assert started_before_release == ["start:1"]
    assert seen == ["start:1", "finish:1", "start:2", "finish:2"]


async def test_failed_item_is_collected_and_later_items_still_run() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    error = ValueError("unreadable item")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise error

    outcomes = await ctx.for_each([1, 2, 3], process)

    assert outcomes.total == 3
    assert outcomes.succeeded == 2
    assert outcomes.failed_count == 1
    failed_item, failed_error = outcomes.failed[0]
    assert failed_item == 2
    assert failed_error is error
    assert seen == [1, 2, 3]


async def test_multiple_failures_are_collected_in_item_order() -> None:
    ctx = make_progress_context(None)
    first = ValueError("first")
    second = RuntimeError("second")

    async def process(item: int) -> None:
        if item == 1:
            raise first
        if item == 3:
            raise second

    outcomes = await ctx.for_each([1, 2, 3], process)

    assert [(item, error) for item, error in outcomes.failed] == [(1, first), (3, second)]
    assert outcomes.succeeded == 1
    assert outcomes.total == outcomes.succeeded + outcomes.failed_count


async def test_per_item_timeout_error_is_collected() -> None:
    """An actor's own ``TimeoutError`` is an item failure, not the deadline marker."""
    ctx = make_progress_context(None)
    error = TimeoutError("slow item")

    async def process(item: int) -> None:
        raise error

    outcomes = await ctx.for_each([1], process)

    assert outcomes.failed_count == 1
    assert outcomes.failed[0][1] is error


async def test_ordinary_type_error_is_collected_and_later_items_still_run() -> None:
    """Only a non-awaitable result is a call-contract TypeError; an item's own
    TypeError remains an ordinary, collectible failure."""
    ctx = make_progress_context(None)
    seen: list[int] = []
    error = TypeError("bad item data")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 1:
            raise error

    outcomes = await ctx.for_each([1, 2], process)

    assert outcomes.failed == [(1, error)]
    assert outcomes.succeeded == 1
    assert seen == [1, 2]


async def test_batch_aborted_error_is_collected_as_an_item_failure() -> None:
    """``BatchAbortedError`` is a domain outcome of ``wait_for_batch``, not a
    worker scheduling signal, so the pass records it and keeps going."""
    ctx = make_progress_context(None)
    seen: list[int] = []
    error = BatchAbortedError(new_uuid(), consecutive_failures=3, threshold=2)

    async def process(item: int) -> None:
        seen.append(item)
        if item == 1:
            raise error

    outcomes = await ctx.for_each([1, 2], process)

    assert outcomes.failed == [(1, error)]
    assert seen == [1, 2]


async def test_failures_are_not_logged() -> None:
    """Logging and redaction are the caller's policy: the pass logs nothing."""

    async def process(item: int) -> None:
        raise ValueError(f"bad item {item}")

    ctx = make_progress_context(None)

    with structlog.testing.capture_logs() as logs:
        outcomes = await ctx.for_each([1, 2], process)

    assert outcomes.failed_count == 2
    assert logs == []


# ── on_error / max_failures ─────────────────────────────────────────────


async def test_on_error_raise_propagates_the_first_failure_immediately() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    error = ValueError("stop here")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise error

    with pytest.raises(ValueError) as excinfo:
        await ctx.for_each([1, 2, 3], process, on_error="raise")

    assert excinfo.value is error
    assert seen == [1, 2]


async def test_max_failures_bound_reraises_the_triggering_exception() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    errors = {2: ValueError("two"), 4: ValueError("four"), 5: ValueError("five")}

    async def process(item: int) -> None:
        seen.append(item)
        raised = errors.get(item)
        if raised is not None:
            raise raised

    with pytest.raises(ValueError) as excinfo:
        await ctx.for_each([1, 2, 3, 4, 5, 6], process, max_failures=2)

    # The third collected failure crosses the bound: it, not an earlier one,
    # is the exception that must escape, and item 6 never starts.
    assert excinfo.value is errors[5]
    assert seen == [1, 2, 3, 4, 5]


async def test_max_failures_allows_exactly_the_bound() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []

    async def process(item: int) -> None:
        seen.append(item)
        if item in (2, 4):
            raise ValueError(f"bad item {item}")

    outcomes = await ctx.for_each([1, 2, 3, 4], process, max_failures=2)

    assert outcomes.failed_count == 2
    assert outcomes.succeeded == 2
    assert seen == [1, 2, 3, 4]


async def test_max_failures_zero_reraises_the_first_failure() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    error = ValueError("first and only")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise error

    with pytest.raises(ValueError) as excinfo:
        await ctx.for_each([1, 2, 3], process, max_failures=0)

    assert excinfo.value is error
    assert seen == [1, 2]


@pytest.mark.parametrize(
    ("on_error", "max_failures", "abort_on"),
    [
        pytest.param("raise", None, (), id="on-error-raise"),
        pytest.param("collect", 0, (), id="failure-bound"),
        pytest.param("collect", None, ValueError, id="abort-on"),
    ],
)
async def test_reraise_preserves_the_original_failure_traceback(
    on_error: str,
    max_failures: int | None,
    abort_on: type[BaseException] | tuple[type[BaseException], ...],
) -> None:
    """Re-raising adds no new raise site ahead of the callback's traceback."""
    ctx = make_progress_context(None)
    errors = [ValueError("collected"), ValueError("reraised")]

    async def process(item: int) -> None:
        raise errors[item]

    collected = await ctx.for_each([0], process)
    original_frames = [
        (frame.filename, frame.lineno, frame.name)
        for frame in traceback.extract_tb(collected.failed[0][1].__traceback__)
    ]

    with pytest.raises(ValueError) as excinfo:
        await ctx.for_each(
            [1],
            process,
            on_error=on_error,
            max_failures=max_failures,
            abort_on=abort_on,
        )

    reraised_frames = [
        (frame.filename, frame.lineno, frame.name)
        for frame in traceback.extract_tb(excinfo.value.__traceback__)
    ]
    assert reraised_frames[-len(original_frames) :] == original_frames
    # The only additional frames are this test's await and the public
    # JobContext.for_each delegate. A `raise exc` would insert another
    # _for_each raise site between the delegate and the original frames.
    assert len(reraised_frames) == len(original_frames) + 2
    assert reraised_frames[-len(original_frames) - 1][2] == "for_each"


# ── abort_on ────────────────────────────────────────────────────────────


async def test_abort_on_single_exception_propagates_and_stops_remaining_items() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    outage = ConnectionError("upstream unreachable")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise outage

    with pytest.raises(ConnectionError) as excinfo:
        await ctx.for_each([1, 2, 3], process, abort_on=ConnectionError)

    assert excinfo.value is outage
    assert seen == [1, 2]


async def test_abort_on_matches_subclasses_via_isinstance() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    reset = ConnectionResetError("peer reset")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise reset

    with pytest.raises(ConnectionResetError) as excinfo:
        await ctx.for_each([1, 2, 3], process, abort_on=OSError)

    assert excinfo.value is reset
    assert seen == [1, 2]


@pytest.mark.parametrize(
    "make_error",
    [
        pytest.param(lambda: ConnectionError("dropped"), id="first-member"),
        pytest.param(lambda: TimeoutError("timed out"), id="second-member"),
        pytest.param(lambda: ConnectionResetError("reset"), id="subclass-of-member"),
    ],
)
async def test_abort_on_tuple_propagates_any_listed_exception_or_subclass(
    make_error: Callable[[], Exception],
) -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    raised = make_error()

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise raised

    with pytest.raises(type(raised)) as excinfo:
        await ctx.for_each([1, 2, 3], process, abort_on=(ConnectionError, TimeoutError))

    assert excinfo.value is raised
    assert seen == [1, 2]


@pytest.mark.parametrize(
    "max_failures",
    [pytest.param(None, id="unbounded"), pytest.param(10, id="high-bound")],
)
async def test_abort_on_fires_immediately_in_mixed_stream_regardless_of_max_failures(
    max_failures: int | None,
) -> None:
    """Earlier successes and collected failures do not mask an ``abort_on`` match;
    the matching error re-raises immediately and later items never start."""
    ctx = make_progress_context(None)
    seen: list[int] = []
    outage = ConnectionError("service down")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise ValueError("bad item")
        if item == 3:
            raise outage

    with pytest.raises(ConnectionError) as excinfo:
        await ctx.for_each(
            [1, 2, 3, 4],
            process,
            max_failures=max_failures,
            abort_on=ConnectionError,
        )

    assert excinfo.value is outage
    assert seen == [1, 2, 3]


async def test_abort_on_empty_tuple_collects_ordinary_exceptions() -> None:
    ctx = make_progress_context(None)
    conn_error = ConnectionError("blip")
    value_error = ValueError("bad")

    async def process(item: int) -> None:
        if item == 1:
            raise conn_error
        if item == 2:
            raise value_error

    outcomes = await ctx.for_each([1, 2, 3], process, abort_on=())

    assert outcomes.total == 3
    assert outcomes.succeeded == 1
    assert outcomes.failed == [(1, conn_error), (2, value_error)]


async def test_abort_on_leaves_non_matching_exceptions_on_normal_error_paths() -> None:
    ctx = make_progress_context(None)
    first = ValueError("first")
    second = ValueError("second")
    seen_collect: list[int] = []

    async def process_collect(item: int) -> None:
        seen_collect.append(item)
        if item == 1:
            raise first
        if item == 3:
            raise second

    with pytest.raises(ValueError) as collect_exc:
        await ctx.for_each(
            [1, 2, 3, 4],
            process_collect,
            max_failures=1,
            abort_on=ConnectionError,
        )

    assert collect_exc.value is second
    assert seen_collect == [1, 2, 3]

    seen_raise: list[int] = []

    async def process_raise(item: int) -> None:
        seen_raise.append(item)
        if item == 1:
            raise first

    with pytest.raises(ValueError) as raise_exc:
        await ctx.for_each(
            [1, 2],
            process_raise,
            on_error="raise",
            abort_on=ConnectionError,
        )

    assert raise_exc.value is first
    assert seen_raise == [1]


@pytest.mark.parametrize(
    "make_signal",
    [
        pytest.param(lambda: Snooze(timedelta(seconds=5)), id="snooze"),
        pytest.param(lambda: RetryAfter(timedelta(seconds=5)), id="retry-after"),
        pytest.param(
            lambda: ReservationUnavailable("bucket", timedelta(seconds=5)),
            id="reservation-unavailable",
        ),
        pytest.param(asyncio.CancelledError, id="cancelled-error"),
        pytest.param(KeyboardInterrupt, id="keyboard-interrupt"),
    ],
)
async def test_custom_abort_on_never_suppresses_builtin_signals_or_base_exceptions(
    make_signal: Callable[[], BaseException],
) -> None:
    ctx = make_progress_context(None)
    signal = make_signal()
    seen: list[int] = []

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise signal

    with pytest.raises(type(signal)) as excinfo:
        await ctx.for_each([1, 2, 3], process, abort_on=ConnectionError)

    assert excinfo.value is signal
    assert seen == [1, 2]


async def test_abort_on_accepts_base_exception_subclass_and_propagates_it() -> None:
    """``BaseException`` subclasses are accepted in ``abort_on`` and continue
    to propagate natively without being caught as ordinary item failures."""

    class _CustomBaseSignal(BaseException):
        pass

    ctx = make_progress_context(None)
    seen: list[int] = []
    signal = _CustomBaseSignal("halt")

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise signal

    with pytest.raises(_CustomBaseSignal) as excinfo:
        await ctx.for_each([1, 2, 3], process, abort_on=_CustomBaseSignal)

    assert excinfo.value is signal
    assert seen == [1, 2]

    outcomes = await ctx.for_each([], process, abort_on=(_CustomBaseSignal, ConnectionError))
    assert outcomes == ItemOutcomes(total=0, succeeded=0, failed=[])


async def test_custom_abort_on_still_refuses_sync_callable() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []

    def sync_process(item: int) -> None:
        seen.append(item)

    with pytest.raises(TypeError, match=r"ctx\.for_each"):
        await ctx.for_each([1, 2], sync_process, abort_on=ConnectionError)

    assert seen == [1]


# ── Control-flow signals ────────────────────────────────────────────────


@pytest.mark.parametrize(
    "make_signal",
    [
        pytest.param(lambda: Snooze(timedelta(seconds=5)), id="snooze"),
        pytest.param(lambda: RetryAfter(timedelta(seconds=5)), id="retry-after"),
        pytest.param(
            lambda: ReservationUnavailable("bucket", timedelta(seconds=5)),
            id="reservation-unavailable",
        ),
    ],
)
@pytest.mark.parametrize(
    "max_failures",
    [pytest.param(None, id="unbounded"), pytest.param(0, id="zero-bound")],
)
async def test_control_flow_signal_escapes_collection(
    make_signal: Callable[[], BaseException], max_failures: int | None
) -> None:
    """A scheduling signal ends the pass under ``on_error="collect"`` even
    with a zero failure bound, so the consumer applies the state transition
    instead of the actor reporting a run of item failures."""
    ctx = make_progress_context(None)
    signal = make_signal()
    seen: list[int] = []

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise signal

    with pytest.raises(type(signal)) as excinfo:
        await ctx.for_each([1, 2, 3], process, max_failures=max_failures)

    assert excinfo.value is signal
    assert seen == [1, 2]


@pytest.mark.parametrize(
    "signal",
    [
        pytest.param(KeyboardInterrupt(), id="keyboard-interrupt"),
        pytest.param(SystemExit(), id="system-exit"),
    ],
)
async def test_base_exception_escapes_collection(signal: BaseException) -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []

    async def process(item: int) -> None:
        seen.append(item)
        raise signal

    with pytest.raises(type(signal)) as excinfo:
        await ctx.for_each([1, 2], process)

    assert excinfo.value is signal
    assert seen == [1]


async def test_cancelled_error_escapes_collection() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    error = asyncio.CancelledError()

    async def process(item: int) -> None:
        seen.append(item)
        if item == 2:
            raise error

    with pytest.raises(asyncio.CancelledError) as excinfo:
        await ctx.for_each([1, 2, 3], process)

    assert excinfo.value is error
    assert seen == [1, 2]


async def test_cancel_requested_before_the_pass_processes_no_items() -> None:
    ctx = make_progress_context(None)
    ctx.cancel_event.set()
    seen: list[int] = []

    async def process(item: int) -> None:
        seen.append(item)

    with pytest.raises(asyncio.CancelledError):
        await ctx.for_each([1, 2], process)

    assert seen == []


async def test_cancel_requested_mid_pass_stops_before_the_next_item() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []

    async def process(item: int) -> None:
        seen.append(item)
        ctx.cancel_event.set()

    with pytest.raises(asyncio.CancelledError):
        await ctx.for_each([1, 2, 3], process)

    assert seen == [1]


# ── Iteration ───────────────────────────────────────────────────────────


async def test_lazy_iterable_failure_propagates_mid_iteration() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []
    error = RuntimeError("page fetch failed")

    def items() -> Iterable[int]:
        yield 1
        yield 2
        raise error

    async def process(item: int) -> None:
        seen.append(item)

    with pytest.raises(RuntimeError) as excinfo:
        await ctx.for_each(items(), process)

    assert excinfo.value is error
    assert seen == [1, 2]


async def test_empty_iterable_reports_an_empty_tally() -> None:
    ctx = make_progress_context(None)
    called = False

    async def process(item: int) -> None:
        nonlocal called
        called = True

    outcomes = await ctx.for_each([], process)

    assert outcomes == ItemOutcomes(total=0, succeeded=0, failed=[])
    assert called is False


# ── Callable contract ───────────────────────────────────────────────────


@pytest.mark.parametrize(
    "make_callable",
    [
        pytest.param(_make_lambda, id="lambda"),
        pytest.param(_make_partial, id="functools-partial"),
        pytest.param(_make_callable_object, id="callable-object"),
    ],
)
async def test_awaitability_is_judged_on_the_result_not_the_callable_shape(
    make_callable: Callable[[list[str]], Callable[[str], Awaitable[None]]],
) -> None:
    ctx = make_progress_context(None)
    seen: list[str] = []

    outcomes = await ctx.for_each(["a", "b"], make_callable(seen))

    assert seen == ["a", "b"]
    assert outcomes.succeeded == 2


async def test_value_returning_async_callable_has_its_result_discarded() -> None:
    """``for_each`` awaits and discards the callback's return value: any async
    callable is accepted and the tally is unaffected."""
    ctx = make_progress_context(None)
    seen: list[int] = []

    async def process(item: int) -> int:
        seen.append(item)
        return item * 10

    outcomes = await ctx.for_each([1, 2, 3], process)

    assert seen == [1, 2, 3]
    assert outcomes == ItemOutcomes(total=3, succeeded=3, failed=[])


async def test_sync_callable_is_refused_once_with_an_actionable_type_error() -> None:
    ctx = make_progress_context(None)
    seen: list[int] = []

    def process(item: int) -> None:
        seen.append(item)

    with pytest.raises(TypeError) as excinfo:
        await ctx.for_each([1, 2, 3], process)

    message = str(excinfo.value)
    assert "ctx.for_each" in message
    assert repr(process) in message
    # Refused on the first item, not once per item: the contract violation ends
    # the pass instead of collecting one error per item.
    assert seen == [1]


# ── Argument validation ────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("on_error", "max_failures"),
    [
        pytest.param("explode", None, id="unknown-on_error"),
        pytest.param("collect", -1, id="negative-max_failures"),
    ],
)
@pytest.mark.parametrize(
    "items",
    [pytest.param([], id="empty"), pytest.param([1], id="nonempty")],
)
async def test_invalid_arguments_are_refused_before_any_item_runs(
    on_error: str, max_failures: int | None, items: list[int]
) -> None:
    ctx = make_progress_context(None)
    called = False

    async def process(item: int) -> None:
        nonlocal called
        called = True

    with pytest.raises(ValueError):
        await ctx.for_each(
            items,
            process,
            on_error=on_error,
            max_failures=max_failures,
        )

    assert called is False


@pytest.mark.parametrize(
    "bad_abort_on",
    [
        pytest.param(int, id="non-exception-class"),
        pytest.param(ValueError("boom"), id="non-class-non-tuple"),
        pytest.param((ConnectionError, int), id="tuple-with-non-exception-class"),
        pytest.param((ConnectionError, TimeoutError("x")), id="tuple-with-non-class"),
    ],
)
@pytest.mark.parametrize(
    "items",
    [pytest.param([], id="empty"), pytest.param([1], id="nonempty")],
)
async def test_invalid_abort_on_is_refused_before_any_item_runs(
    bad_abort_on: object, items: list[int]
) -> None:
    ctx = make_progress_context(None)
    called = False

    async def process(item: int) -> None:
        nonlocal called
        called = True

    with pytest.raises(TypeError, match=r"abort_on.*exception class"):
        await ctx.for_each(items, process, abort_on=bad_abort_on)

    assert called is False


# ── ItemOutcomes ───────────────────────────────────────────────────────


def test_item_outcomes_is_frozen() -> None:
    outcomes: ItemOutcomes[int] = ItemOutcomes(total=1, succeeded=1, failed=[])

    with pytest.raises(FrozenInstanceError):
        outcomes.succeeded = 0  # pyright: ignore[reportAttributeAccessIssue]  # Why: deliberately assigning to a frozen field to verify FrozenInstanceError at runtime.
