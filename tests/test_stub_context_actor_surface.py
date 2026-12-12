"""The actor-facing surface of the in-memory runner's stub context.

``_StubContext`` is a declared minimal subset of the production
``taskq.context.JobContext`` - the members actors read under
``run_until_drained``. The declared contracts pinned here include:

* ``span`` - the documented trace-correlation field
  (``docs/guides/observability.md``: "``ctx.span`` is the live consumer
  span, or ``None`` when OTel is disabled"). The in-memory runner is
  uninstrumented, so the parity-correct reading is ``None`` - exactly
  what a production worker without a tracer hands the actor - and the
  read itself must not fail. This is the runner half of the stub-context
  parity contract;
  the mirror half is guarded by
  ``tests/test_job_context_mirror_field_parity.py``, which excludes
  ``_StubContext`` from its field walk (declared minimal subset), so
  the runner half is behaviour-pinned here instead.

* ``worker_id`` - the dispatching worker's identity: an actor reading
  the documented field observes exactly ``InMemoryBackend.worker_id``,
  the identity the claim locked under, and the constructor requires it
  as a keyword-only, slot-bound argument.

* The documented method surface - ``await ctx.progress(...)``,
  ``ctx.check_cancelled()``, and ``ctx.should_abort()``
  (``docs/guides/progress.md`` teaches progress reporting as a headline
  actor feature, with a no-Redis PG fallback, so it is core, not
  optional; ``should_abort`` is the documented cooperative-cancellation
  check sync actors poll). Production carries all four actor-facing
  members (``cancellation_requested``, ``check_cancelled``,
  ``should_abort``, ``progress`` - ``src/taskq/context.py:82-103``),
  and the runner's stub context now carries them too (the mirrored
  method surface): cancellation checks read the runner's cancel event,
  and progress reports land observably on the context's
  ``progress_reports`` with a strictly monotone ``seq`` - the runner
  has no Redis/Postgres wiring, so recording, not publishing, is the
  faithful harness half of the contract.

* ``await ctx.for_each(...)`` - the per-item fault isolation primitive
  (``docs/guides/actors.md``): the stub delegates to the production
  loop, so an actor's fan-out failure accounting is exercisable under
  the runner instead of raising ``AttributeError``.
"""

import asyncio
from datetime import UTC, datetime

import pytest
from pydantic import BaseModel

from taskq._ids import new_job_id, new_uuid
from taskq.actor import actor
from taskq.backend._protocol import EnqueueArgs
from taskq.context import ItemOutcomes
from taskq.testing._runner import (
    PassthroughPayload,
    _StubContext,  # pyright: ignore[reportPrivateUsage]  # Why: the constructor/slots checks below pin the stub context's declared contract directly.
)
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_START = datetime(2025, 1, 1, tzinfo=UTC)


async def test_stub_context_span_read_matches_the_documented_disabled_value() -> None:
    """An actor reading ``ctx.span`` through ``run_until_drained``
    observes ``None`` - the documented OTel-disabled value - and the job
    succeeds. A failing read would be the stub-context drift class on
    the runner path: an actor written to the documented contract
    breaking only under the test backend."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    observed: list[object] = []

    def reader(payload: object, ctx: object) -> object:
        observed.append(ctx.span)  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the read works and yields the documented disabled value.
        return {"ok": True}

    backend.register_stub("reader", reader)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="reader",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded", (
        "a stub reading the documented ctx.span field must succeed; "
        f"got status={row.status} error_class={row.error_class}"
    )
    assert observed == [None], (
        "the runner hands the actor the documented OTel-disabled value "
        f"(None, as an uninstrumented production worker would); got {observed}"
    )


async def test_stub_actor_reads_ctx_worker_id_matching_the_backend() -> None:
    """An actor reading the documented ``ctx.worker_id`` field through
    ``run_until_drained`` observes the backend's own worker identity -
    the same id the dispatch claimed under, exactly what a worker actor
    sees (the attempt runs under the worker that holds the lock). A
    failing read would be the stub-context drift class on the runner
    path: an actor written to the documented contract breaking only
    under the test backend."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    observed: list[tuple[object, object]] = []

    async def reader(payload: object, ctx: object) -> object:
        running_row = await backend.get(args.id)
        assert running_row is not None
        observed.append(
            (
                ctx.worker_id,  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the read works and yields the backend's identity.
                running_row.locked_by_worker,
            )
        )
        return {"ok": True}

    backend.register_stub("reader", reader, payload_type=PassthroughPayload)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="reader",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded", (
        "a stub reading the documented ctx.worker_id field must succeed; "
        f"got status={row.status} error_class={row.error_class}"
    )
    assert observed == [(backend.worker_id, backend.worker_id)], (
        "the claim and the actor context must carry the dispatching worker's identity; "
        f"got {observed}, backend worker_id is {backend.worker_id}"
    )


def test_stub_context_worker_id_is_required_keyword_only_and_slot_bound() -> None:
    """The declared contract: ``worker_id`` is slot-bound (no ``__dict__``
    escape hatch) and a required keyword-only constructor argument - a
    stub context cannot exist without an explicit worker identity."""
    assert "worker_id" in _StubContext.__slots__
    worker_id = new_uuid()

    stub_ctx = _StubContext(
        job_id=new_job_id(),
        attempt=1,
        payload={},
        cancel_event=None,
        worker_id=worker_id,
    )
    assert stub_ctx.worker_id is worker_id
    assert not hasattr(stub_ctx, "__dict__")

    with pytest.raises(TypeError, match="worker_id"):
        _StubContext(  # pyright: ignore[reportCallIssue]  # Why: the pinned contract is that omitting the worker identity is a constructor error.
            job_id=new_job_id(),
            attempt=1,
            payload={},
            cancel_event=None,
        )

    with pytest.raises(TypeError, match="positional"):
        _StubContext(
            new_job_id(),
            1,
            {},
            None,
            0,
            worker_id,  # pyright: ignore[reportCallIssue]  # Why: the pinned contract rejects a positional worker identity.
        )


async def test_documented_method_surface_is_exercisable_through_the_runner() -> None:
    """An actor calling the documented ``await ctx.progress(...)``,
    ``ctx.check_cancelled()``, and ``ctx.should_abort()`` through
    ``run_until_drained`` succeeds, and the progress report lands
    observably on the context - recorded with a strictly monotone
    ``seq``, the faithful harness half of a contract whose production
    half publishes."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    contexts: list[object] = []

    async def reporter(payload: object, ctx: object) -> object:
        contexts.append(ctx)
        await ctx.progress(step=1, percent=50.0)  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the documented call works and lands observably.
        await ctx.progress(step=2)  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; a second report pins the strictly-monotone seq.
        ctx.check_cancelled()  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is the documented raising check.
        assert not ctx.should_abort(), "no cancellation was requested"  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the sync-actor cooperative-cancellation check is part of the documented surface.
        return {"ok": True}

    backend.register_stub("reporter", reporter)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="reporter",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded", (
        "a stub using the documented method surface must succeed; "
        f"got status={row.status} error_class={row.error_class}"
    )
    reports = contexts[0].progress_reports  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the report is observably recorded on the context.
    assert reports == [
        {"seq": 1, "step": 1, "percent": 50.0, "detail": None, "data": None},
        {"seq": 2, "step": 2, "percent": None, "detail": None, "data": None},
    ], f"each report must land observably with a strictly monotone seq; got {reports}"


async def test_stub_context_cancellation_methods_observe_a_requested_cancel() -> None:
    """The raising half of the cancellation contract: with the job's
    cancel event already set, the stub observes
    ``cancellation_requested`` and ``should_abort()`` as True and
    ``check_cancelled()`` raises :class:`asyncio.CancelledError` - not
    only the quiet fresh-dispatch readings the exercisability pin
    covers."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    observed: dict[str, object] = {}

    def probe(payload: object, ctx: object) -> object:
        observed["cancellation_requested"] = ctx.cancellation_requested  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is the documented reading.
        observed["should_abort"] = ctx.should_abort()  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; same documented reading.
        try:
            ctx.check_cancelled()  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is the raise.
        except asyncio.CancelledError:
            observed["check_cancelled_raised"] = True
        return {"ok": True}

    backend.register_stub("probe", probe)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="probe",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    cancel_event = asyncio.Event()
    cancel_event.set()
    backend.register_cancel_event(args.id, cancel_event)
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded", (
        "the stub caught the CancelledError itself, so the job succeeds; "
        f"got status={row.status} error_class={row.error_class}"
    )
    assert observed == {
        "cancellation_requested": True,
        "should_abort": True,
        "check_cancelled_raised": True,
    }, f"the cancellation surface must observe the requested cancel; got {observed}"


# ── Real sub-job and logging surfaces ───────────────────────────────────


async def test_stub_context_jobs_enqueue_enqueues_a_row_the_drain_runs() -> None:
    """An actor calling the production sub-job surface,
    ``await ctx.jobs.enqueue(...)``, under ``run_until_drained`` enqueues
    a real row the drain then dispatches: the parent succeeds, the
    sub-job drains and succeeds. A bare ``AttributeError`` here would
    fail every actor that uses the documented sub-job pattern only under
    the test backend."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)

    class ChildPayload(BaseModel):
        value: int

    class ChildResult(BaseModel):
        doubled: int

    @actor
    async def child(payload: ChildPayload) -> ChildResult:
        return ChildResult(doubled=payload.value * 2)

    def child_stub(payload: object, ctx: object) -> object:
        return {"doubled": 42}

    async def parent_enqueuer(payload: object, ctx: object) -> object:
        handle = await ctx.jobs.enqueue(child, ChildPayload(value=21))  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the production sub-job surface works under the runner.
        child_row = await backend.get(handle.job_id)
        assert child_row is not None, "the sub-job row must exist immediately after enqueue"
        return {"ok": True}

    backend.register_stub("parent_enqueuer", parent_enqueuer, payload_type=PassthroughPayload)
    backend.register_stub(child, child_stub)

    args = EnqueueArgs(
        id=new_job_id(),
        actor="parent_enqueuer",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded", (
        "a stub using the documented ctx.jobs.enqueue surface must "
        f"succeed; got status={row.status} error_class={row.error_class}"
    )


async def test_stub_context_sub_job_drains_to_succeeded() -> None:
    """The enqueued sub-job is not just written, it drains: the runner
    picks it up in the same drain and runs its own stub to terminal."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)

    class ChildPayload(BaseModel):
        value: int

    class ChildResult(BaseModel):
        doubled: int

    @actor
    async def child(payload: ChildPayload) -> ChildResult:
        return ChildResult(doubled=payload.value * 2)

    async def parent(payload: object, ctx: object) -> object:
        await ctx.jobs.enqueue(child, ChildPayload(value=21))  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the production sub-job surface works under the runner.
        return {"ok": True}

    def child_stub(payload: object, ctx: object) -> object:
        return {"ok": True}

    backend.register_stub("parent", parent, payload_type=PassthroughPayload)
    backend.register_stub(child, child_stub)

    args = EnqueueArgs(
        id=new_job_id(),
        actor="parent",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    parent_row = await backend.get(args.id)
    assert parent_row is not None
    assert parent_row.status == "succeeded"
    child_row = next(
        (r for r in backend._jobs.values() if r.actor == child.name),  # pyright: ignore[reportPrivateUsage]  # Why: the test asserts on the runner's internal job store because list_jobs requires filter arguments; the child row's id is minted inside the stub, so a direct lookup is not available.
        None,
    )
    assert child_row is not None, "the sub-job must be dispatched by the same drain"
    assert child_row.status == "succeeded", (
        f"the sub-job must drain to succeeded like any other job; got {child_row.status}"
    )


async def test_stub_context_for_each_isolates_item_failures_under_the_runner() -> None:
    """An actor calling ``await ctx.for_each(...)`` under ``run_until_drained``
    gets the production per-item fault isolation: the failing item is recorded
    and every later item still runs, so a stub written to the documented
    primitive does not fail only under the test backend."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    outcomes_seen: list[ItemOutcomes[int]] = []
    processed: list[int] = []

    async def process(item: int) -> None:
        processed.append(item)
        if item == 2:
            raise ValueError("unreadable item")

    async def fan_out(payload: object, ctx: object) -> object:
        outcomes_seen.append(await ctx.for_each([1, 2, 3], process))  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the documented per-item primitive works under the runner.
        return {"ok": True}

    backend.register_stub("fan_out", fan_out, payload_type=PassthroughPayload)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="fan_out",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded", (
        "a stub using the documented ctx.for_each surface must succeed; "
        f"got status={row.status} error_class={row.error_class}"
    )
    outcomes = outcomes_seen[0]
    assert (outcomes.total, outcomes.succeeded, outcomes.failed_count) == (3, 2, 1), (
        f"the runner must isolate the item failure exactly as production does; got {outcomes}"
    )
    assert processed == [1, 2, 3]


async def test_stub_context_for_each_abort_on_propagates_under_the_runner() -> None:
    """``abort_on`` on ``_StubContext`` propagates matching exceptions out of
    ``for_each`` so the job fails instead of collecting run-level outages."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    processed: list[int] = []

    async def process(item: int) -> None:
        processed.append(item)
        if item == 2:
            raise ValueError("bad item")
        if item == 3:
            raise ConnectionError("upstream down")

    async def fan_out(payload: object, ctx: object) -> object:
        await ctx.for_each(  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that abort_on works under the runner.
            [1, 2, 3, 4],
            process,
            abort_on=(ConnectionError, TimeoutError),
        )
        return {"ok": True}

    backend.register_stub("fan_out", fan_out, payload_type=PassthroughPayload)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="fan_out",
        queue="default",
        payload={},
        max_attempts=1,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "failed"
    assert row.error_class == "ConnectionError"
    assert processed == [1, 2, 3]


async def test_stub_context_log_is_a_usable_bound_logger() -> None:
    """``ctx.log.info(...)`` works under the runner: the stub gets a
    structlog logger bound with the job-scope fields, so actors that log
    through the documented surface are exercisable without a bare
    ``AttributeError``."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)

    def logger_user(payload: object, ctx: object) -> object:
        ctx.log.info("doing work", extra_field="v")  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the pinned contract is that the documented logging call works.
        return {"ok": True}

    backend.register_stub("logger_user", logger_user)
    args = EnqueueArgs(
        id=new_job_id(),
        actor="logger_user",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)
    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "succeeded", (
        "a stub logging through ctx.log must succeed; "
        f"got status={row.status} error_class={row.error_class}"
    )
