"""Unit tests for the on_cancel hook and the auditability of cancelled attempts.

Cooperative cancellation is a terminal outcome an operator has to be able to
react to and account for after the fact, the same way success and retry
exhaustion are. Two properties are pinned here.

The hook is best-effort in both directions: it must fire, and it must never be
able to break or stall the terminal write it runs beside.

First, the hook surface: an actor must be able to declare an ``on_cancel``
callback alongside ``on_success`` and ``on_retry_exhausted``, and that callback
must be invoked through a best-effort, timeout-bounded helper when the job ends
cancelled. Without it, cleanup that has to happen when work is cut short (
releasing an external reservation, tearing down a remote session, notifying a
caller) has nowhere to hang, and the only signal the operator gets is a row
quietly moving to ``cancelled``.

Second, the audit trail: a cancelled attempt must record why it ended, in the
same places a failed attempt records it. ``mark_failed`` stamps ``error_class``
onto the ``job_attempts`` row and into the ``state_change`` event detail, so a
postmortem can tell one terminal outcome from another by querying history
alone. A cancelled attempt that leaves those fields empty is indistinguishable
from any other cancel, which makes "why did this job stop" unanswerable without
worker logs that may already have rolled off.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
import structlog
from pydantic import BaseModel

import taskq.obs as obs_mod
from taskq._ids import new_job_id, new_uuid
from taskq.actor import actor
from taskq.backend._protocol import EnqueueArgs, JobId, JobRow
from taskq.backend._sql_templates import render
from taskq.client import JobsClient
from taskq.constants import CANCEL_ORIGIN_COOPERATIVE
from taskq.context import JobContext
from taskq.retry import OnCancel, RetryPolicy
from taskq.testing.actor import EmptyPayload, StubActorConfig
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker._consumer import consume_one_job

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()


class _Payload(BaseModel):
    pass


class _Result(BaseModel):
    ok: bool = True


# ── on_cancel hook surface ──────────────────────────────────────────────


def test_actor_decorator_accepts_on_cancel_hook() -> None:
    """``@actor`` accepts an ``on_cancel`` keyword, mirroring the existing
    ``on_success`` / ``on_retry_exhausted`` hook surface.

    An actor whose work holds external state needs a place to run cleanup when
    it is cancelled mid-flight. If the keyword is not part of the decorator's
    signature, that cleanup cannot be declared at all and decoration raises
    TypeError.
    """
    fired: list[object] = []

    def _on_cancel(job_row: object) -> None:
        fired.append(job_row)

    try:

        @actor(
            name="on_cancel_hook_actor",
            retry=RetryPolicy(max_attempts=1),
            on_cancel=_on_cancel,  # type: ignore[call-arg]
        )
        async def _handler(payload: _Payload) -> _Result:
            return _Result()

    except TypeError as exc:
        pytest.fail(
            "on_cancel is not a supported @actor parameter, so an actor has no "
            f"way to declare cleanup for the cooperative-cancel path: {exc!r}"
        )
    else:
        # Decoration not raising is the pin; the bound actor object is the
        # proof the decorator accepted and returned it.
        assert _handler is not None


async def test_invoke_on_cancel_calls_hook_with_terminal_job_row() -> None:
    """``taskq.retry.invoke_on_cancel`` exists and calls the hook with the
    terminal job row, matching the contract ``invoke_on_success`` uses.

    This is the invocation helper the consumer's ``CancelledError`` handling
    needs alongside its shielded ``mark_cancelled`` write. Without it, an
    actor-supplied ``on_cancel`` could be declared but never fired.
    """
    try:
        from taskq.retry import invoke_on_cancel  # type: ignore[attr-defined]
    except ImportError as exc:
        pytest.fail(
            "taskq.retry.invoke_on_cancel does not exist, so the "
            "cooperative-cancel path can never call an actor-supplied "
            f"on_cancel: {exc!r}"
        )
        return

    from taskq.backend._protocol import JobRow

    fired: list[JobRow] = []

    def _on_cancel(job_row: JobRow) -> None:
        fired.append(job_row)

    job_row = JobRow(
        id="01a0a2a7-4c0e-7141-8fa5-7e348b0f9f01",  # type: ignore[arg-type]
        actor="on_cancel_hook_actor",
        queue="default",
        status="cancelled",
        payload={},
        payload_schema_ver=1,
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime(2025, 1, 1, tzinfo=UTC),
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        started_at=datetime(2025, 1, 1, tzinfo=UTC),
        finished_at=datetime(2025, 1, 1, tzinfo=UTC),
    )  # type: ignore[call-arg]

    await invoke_on_cancel(_on_cancel, job_row, timeout=3.0)

    assert fired == [job_row], (
        "invoke_on_cancel must call the on_cancel hook with the terminal "
        "(cancelled) job row, the same contract invoke_on_success uses"
    )


async def test_invoke_on_cancel_is_best_effort_and_timeout_bounded() -> None:
    """``invoke_on_cancel`` swallows a raising hook and bounds a hanging one by
    its timeout, so cleanup can never block or break the terminal write.

    The cancel hook runs next to the shielded terminal write that moves the job
    to ``cancelled``. If a buggy hook could raise into that path, or hang on a
    remote call that never answers, the row would be left ``running`` with a
    lease that only the reclaim sweep eventually clears - a cleanup callback
    turning into a stuck job. The hook is therefore best-effort and
    timeout-bounded exactly like ``on_success`` and ``on_retry_exhausted``:
    failures are logged, never propagated, and a slow hook is abandoned.
    """
    import asyncio
    import time

    try:
        from taskq.retry import invoke_on_cancel  # type: ignore[attr-defined]
    except ImportError as exc:
        pytest.fail(
            "taskq.retry.invoke_on_cancel does not exist, so the "
            "cooperative-cancel path can never call an actor-supplied "
            f"on_cancel: {exc!r}"
        )
        return

    from taskq.backend._protocol import JobRow

    job_row = JobRow(
        id="01a0a2a7-4c0e-7141-8fa5-7e348b0f9f02",  # type: ignore[arg-type]
        actor="on_cancel_hook_actor",
        queue="default",
        status="cancelled",
        payload={},
        payload_schema_ver=1,
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime(2025, 1, 1, tzinfo=UTC),
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        started_at=datetime(2025, 1, 1, tzinfo=UTC),
        finished_at=datetime(2025, 1, 1, tzinfo=UTC),
    )  # type: ignore[call-arg]

    def _raising(_row: JobRow) -> None:
        raise RuntimeError("cleanup blew up")

    await invoke_on_cancel(_raising, job_row, timeout=3.0)

    async def _hanging(_row: JobRow) -> None:
        await asyncio.sleep(30)

    started = time.monotonic()
    await invoke_on_cancel(_hanging, job_row, timeout=0.05)
    elapsed = time.monotonic() - started

    # Derived bound: the hook's own timeout is 0.05s; the await must return at
    # the timeout plus loop-turn epsilon. 5.0 s = 100x the budget — generous
    # scheduler slack, but two orders of magnitude below the hanging hook's
    # own 30s sleep this pin exists to bound.
    assert elapsed < 5.0, (
        "invoke_on_cancel must bound a hanging on_cancel hook by its timeout so "
        "cleanup never blocks the terminal cancel write; the call took "
        f"{elapsed:.2f}s against a 0.05s timeout"
    )

    await invoke_on_cancel(None, job_row, timeout=3.0)


# ── Cancelled-attempt auditability ──────────────────────────────────────


def _attempt_insert_clause(sql: str) -> str:
    """Return the ``job_attempts`` INSERT ... SELECT portion of a terminal
    write, so the columns it stamps can be inspected without a database."""
    start = sql.index("INSERT INTO", sql.index("job_attempts") - 40)
    return sql[start : sql.index("FROM upd", start)]


def test_cancelled_attempt_records_error_class() -> None:
    """The ``mark_cancelled`` write stamps an ``error_class`` onto the
    ``job_attempts`` row instead of a hardcoded NULL.

    ``mark_failed`` binds ``error_class`` there, which is what lets a
    postmortem query attempt history and tell terminal outcomes apart. A
    cancelled attempt that writes NULL erases the distinction between a
    cooperative cancel, a forced abandon, and an operator-requested stop, and
    the reason survives only in worker logs.
    """
    attempt_clause = _attempt_insert_clause(render("taskq").mark_cancelled)

    assert "'cancelled'," in attempt_clause, (
        "expected the cancelled-attempt INSERT to stamp outcome 'cancelled'; "
        f"the mark_cancelled template changed shape: {attempt_clause!r}"
    )
    assert "NULL, NULL, NULL," not in attempt_clause, (
        "mark_cancelled writes a literal NULL for error_class/error_message/"
        "error_traceback, leaving every cancelled attempt in job_attempts with "
        "no recorded reason. A cancelled attempt must record its cancel reason "
        f"the way a failed attempt records its error class: {attempt_clause!r}"
    )


def test_cancelled_state_change_event_carries_error_class() -> None:
    """The ``state_change`` event emitted by ``mark_cancelled`` includes an
    ``error_class`` in its detail.

    The failed-path event detail carries ``error_class``, so consumers reading
    the event stream can classify terminal transitions without joining back to
    the jobs table. Omitting it on the cancelled path means a stream consumer
    sees only that the job stopped, with no machine-readable reason attached.
    """
    templates = render("taskq")
    cancelled_sql = templates.mark_cancelled
    failed_sql = templates.mark_failed

    failed_detail = failed_sql[failed_sql.index("to_state', 'failed'") :]
    assert "'error_class'" in failed_detail, (
        "baseline assumption broken: the mark_failed state_change detail no "
        "longer carries error_class, so this comparison is meaningless"
    )

    cancelled_detail = cancelled_sql[cancelled_sql.index("to_state', 'cancelled'") :]
    assert "'error_class'" in cancelled_detail, (
        "the cancelled state_change event detail carries only from_state, "
        "to_state and worker_id, unlike the failed path which also carries "
        "error_class. A stream consumer therefore cannot classify why a job "
        f"was cancelled: {cancelled_detail!r}"
    )


# ── Actor-config surface ────────────────────────────────────────────────


def test_actor_config_exposes_on_cancel_and_its_timeout() -> None:
    """The actor-config contract the consumer reads exposes ``on_cancel``
    and ``on_cancel_timeout``, alongside the existing hook pairs.

    The consumer reads hooks off the config protocol, not off the
    decorator, so a hook that only the decorator accepts is a hook that
    never fires. Pairing it with its own timeout keeps the cancel hook
    bounded the same way the success and retry-exhausted hooks are, with
    the same 3-second default an operator already knows.
    """
    from taskq.retry import ActorConfigLike

    assert hasattr(ActorConfigLike, "on_cancel"), (
        "the actor-config contract has no on_cancel member, so the consumer "
        "has nothing to read on the cooperative-cancel path"
    )
    assert hasattr(ActorConfigLike, "on_cancel_timeout"), (
        "on_cancel has no paired timeout, so a slow cleanup hook would be "
        "unbounded - unlike on_success and on_retry_exhausted"
    )

    from taskq.testing.actor import StubActorConfig

    cfg = StubActorConfig(retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0))
    assert cfg.on_cancel is None  # type: ignore[attr-defined]
    assert cfg.on_cancel_timeout == 3.0, (  # type: ignore[attr-defined]
        "the cancel hook's default timeout must match the other hooks' 3s "
        "default so operators do not have to learn a second number"
    )


def test_actor_decorator_carries_on_cancel_onto_its_config() -> None:
    """An ``on_cancel`` passed to ``@actor`` reaches the config object the
    consumer reads, rather than being accepted and dropped."""

    def _on_cancel(job_row: object) -> None:  # pragma: no cover - never invoked here
        raise AssertionError("not called in this test")

    @actor(
        name="on_cancel_config_actor",
        retry=RetryPolicy(max_attempts=1),
        on_cancel=_on_cancel,  # type: ignore[call-arg]
        on_cancel_timeout=1.5,  # type: ignore[call-arg]
    )
    async def _handler(payload: _Payload) -> _Result:
        return _Result()

    config = _handler.config  # type: ignore[attr-defined]
    assert config.on_cancel is _on_cancel, (
        "@actor accepted on_cancel but did not carry it onto the actor config "
        "the consumer reads, so the hook could never fire"
    )
    assert config.on_cancel_timeout == 1.5


# ── Consumer wiring: the cooperative-cancel path fires the hook ─────────


async def test_on_cancel_fires_when_the_actor_ends_cancelled() -> None:
    """``consume_one_job`` invokes ``on_cancel`` with the job row when the
    actor's work ends in cancellation.

    This is the whole point of the hook: work cut short mid-flight usually
    holds something that has to be released - an external reservation, a
    remote session, a caller waiting on a callback. Without the
    invocation, an actor can declare cleanup that silently never runs, and
    the only trace of the cancelled job is a row quietly going terminal.

    The row is the one the terminal write itself returned: on the minimal
    double, the synthesized terminal row for the job id (status
    ``cancelled``, lock released), so the wiring from the write's result
    to the hook is observable even without a store."""
    from taskq.testing.actor import FakeBackend, as_backend
    from taskq.testing.jobs import make_job_row

    calls: list[JobRow] = []

    def hook(job_row: JobRow) -> None:
        calls.append(job_row)

    async def cancelling_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    backend = FakeBackend()
    cfg = StubActorConfig(
        retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0),
        on_cancel=hook,  # type: ignore[call-arg]
    )
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=cancelling_actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
        )

    assert len(calls) == 1, (
        "the cooperative-cancel path completed its terminal write without "
        "invoking the actor's on_cancel hook, so declared cleanup never ran"
    )
    hook_row = calls[0]
    assert hook_row.id == job.id
    assert hook_row.status == "cancelled"
    assert hook_row.finished_at is not None
    assert hook_row.locked_by_worker is None


async def test_on_cancel_is_not_called_when_the_job_succeeds() -> None:
    """A job that runs to completion never fires ``on_cancel``.

    A cleanup hook that fires on the happy path would release resources the
    finished work still owns - the failure mode is worse than not having
    the hook at all.
    """
    import taskq.obs as obs_mod
    from taskq.context import JobContext
    from taskq.testing.actor import EmptyPayload, FakeBackend, StubActorConfig, as_backend
    from taskq.testing.clock import FakeClock
    from taskq.testing.jobs import make_job_row
    from taskq.worker._consumer import consume_one_job

    calls: list[object] = []

    def hook(job_row: object) -> None:
        calls.append(job_row)

    async def ok_actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"value": 1}

    backend = FakeBackend()
    cfg = StubActorConfig(
        retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0),
        on_cancel=hook,  # type: ignore[call-arg]
    )
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=ok_actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=FakeClock(_NOW),
    )

    assert result == "succeeded"
    assert calls == [], "on_cancel fired for a job that succeeded"


async def test_a_raising_on_cancel_hook_does_not_break_the_terminal_write() -> None:
    """A buggy ``on_cancel`` cannot stop the job reaching ``cancelled``.

    The hook runs beside the shielded terminal write. If a hook's
    exception could escape into that path, a cleanup callback would leave
    the row stuck in ``running`` under a lease only the reclaim sweep
    eventually clears - turning best-effort cleanup into a stuck job.
    """
    import asyncio

    import taskq.obs as obs_mod
    from taskq.context import JobContext
    from taskq.testing.actor import EmptyPayload, FakeBackend, StubActorConfig, as_backend
    from taskq.testing.clock import FakeClock
    from taskq.testing.jobs import make_job_row
    from taskq.worker._consumer import consume_one_job

    def bad_hook(job_row: object) -> None:
        raise RuntimeError("cleanup blew up")

    async def cancelling_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    backend = FakeBackend()
    cfg = StubActorConfig(
        retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0),
        on_cancel=bad_hook,  # type: ignore[call-arg]
    )
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=cancelling_actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
        )

    assert backend.mark_cancelled_calls, (
        "a raising on_cancel hook prevented the terminal cancel write; the "
        "hook must be best-effort and never block the row going terminal"
    )


async def test_a_hanging_on_cancel_hook_is_bounded_by_its_timeout_end_to_end() -> None:
    """A slow ``on_cancel`` cannot stall ``consume_one_job`` past its own timeout.

    ``test_invoke_on_cancel_is_best_effort_and_timeout_bounded`` pins the
    timeout bound at the ``invoke_on_cancel`` unit level directly; this
    pins the same property through the real end-to-end path a worker
    actually takes (``consume_one_job``), the same way
    ``test_a_raising_on_cancel_hook_does_not_break_the_terminal_write``
    pins the raising case end-to-end rather than only at the unit level.
    A hook that never returns must still let the shielded terminal write
    land and ``consume_one_job`` return within ``on_cancel_timeout`` plus
    a small margin - never hang forever waiting on cleanup.
    """
    import asyncio
    import time

    import taskq.obs as obs_mod
    from taskq.context import JobContext
    from taskq.testing.actor import EmptyPayload, FakeBackend, StubActorConfig, as_backend
    from taskq.testing.clock import FakeClock
    from taskq.testing.jobs import make_job_row
    from taskq.worker._consumer import consume_one_job

    async def hanging_hook(job_row: object) -> None:
        # Never resolves on its own; invoke_on_cancel's asyncio.wait_for
        # must be the thing that cuts this off, not cooperative return.
        await asyncio.sleep(3600)

    async def cancelling_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    backend = FakeBackend()
    cfg = StubActorConfig(
        retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0),
        on_cancel=hanging_hook,  # type: ignore[call-arg]
        on_cancel_timeout=0.05,  # type: ignore[call-arg]
    )
    job = make_job_row()
    obs_mod.set_otel_enabled(False)

    start = time.monotonic()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(
            consume_one_job(
                as_backend(backend),
                job,
                _WORKER_ID,
                run_actor=cancelling_actor,
                actor_config=cfg,
                payload_type=EmptyPayload,
                clock=FakeClock(_NOW),
            ),
            timeout=5.0,
        )
    elapsed = time.monotonic() - start

    # Derived bound: identical arithmetic to the enclosing wait_for — the
    # consume path must return inside its own 5s guard (the hung hook's
    # configured on_cancel_timeout bounds the terminal write long before).
    # The pin is the guard's twin, not a separate measurement.
    assert elapsed < 5.0, (
        "consume_one_job did not return within the outer 5s guard; a "
        "hanging on_cancel hook stalled the terminal write past its "
        "configured on_cancel_timeout"
    )
    assert backend.mark_cancelled_calls, (
        "a hanging on_cancel hook prevented the terminal cancel write; the "
        "hook must be best-effort and never block the row going terminal"
    )


# ── ActorRef inheritance through register_stub ──────────────────────────


def _recording_cancel_hook(fired: list[UUID]) -> OnCancel:
    """A cancel hook recording the row it fired for."""

    def hook(job_row: JobRow) -> None:
        fired.append(job_row.id)

    return hook


def _yielding_cancel_hook(completed: list[str]) -> OnCancel:
    """A cancel hook that yields once before recording completion."""

    async def hook(job_row: JobRow) -> None:
        await asyncio.sleep(0)
        completed.append("completed")

    return hook


def _self_cancelling_stub(payload: object, ctx: object) -> None:
    """A stub whose actor body ends itself with CancelledError."""
    raise asyncio.CancelledError


async def test_on_cancel_inherited_from_ref_fires_when_the_actor_ends_cancelled() -> None:
    """An omitted ``on_cancel`` inherits the ref's hook, which fires once
    the job reaches the cancelled outcome."""
    fired: list[UUID] = []

    @actor(on_cancel=_recording_cancel_hook(fired))
    async def cancelling_actor(payload: _Payload) -> _Result:
        return _Result()

    backend = InMemoryBackend(clock=FakeClock(_NOW))
    client = JobsClient(backend)

    backend.register_stub(cancelling_actor, _self_cancelling_stub)

    handle = await client.enqueue(cancelling_actor, _Payload())
    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "cancelled"
    assert fired == [handle.job_id], f"got {fired}"


async def test_explicit_none_disables_inherited_on_cancel() -> None:
    """An explicit ``on_cancel=None`` disables the ref's hook, so a test
    can exercise the cancel path without the actor's cleanup side effect."""
    fired: list[UUID] = []

    @actor(on_cancel=_recording_cancel_hook(fired))
    async def cancelling_actor(payload: _Payload) -> _Result:
        return _Result()

    backend = InMemoryBackend(clock=FakeClock(_NOW))
    client = JobsClient(backend)

    backend.register_stub(cancelling_actor, _self_cancelling_stub, on_cancel=None)

    handle = await client.enqueue(cancelling_actor, _Payload())
    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "cancelled"
    assert fired == []


async def test_explicit_on_cancel_replaces_the_inherited_hook() -> None:
    """An explicit cancel hook wins over the ref's declared hook rather
    than disabling cleanup or running both callbacks."""
    declared_calls: list[UUID] = []
    override_calls: list[UUID] = []

    @actor(on_cancel=_recording_cancel_hook(declared_calls))
    async def cancelling_actor(payload: _Payload) -> _Result:
        return _Result()

    backend = InMemoryBackend(clock=FakeClock(_NOW))
    client = JobsClient(backend)
    backend.register_stub(
        cancelling_actor,
        _self_cancelling_stub,
        on_cancel=_recording_cancel_hook(override_calls),
    )

    handle = await client.enqueue(cancelling_actor, _Payload())
    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "cancelled"
    assert declared_calls == []
    assert override_calls == [handle.job_id]


async def test_on_cancel_timeout_inherited_from_ref_is_zero() -> None:
    """An omitted ``on_cancel_timeout`` inherits the ref's zero bound: the
    async hook is abandoned before its first yield and the timeout is
    logged with the inherited value."""
    completed: list[str] = []

    @actor(on_cancel=_yielding_cancel_hook(completed), on_cancel_timeout=0.0)
    async def cancelling_actor(payload: _Payload) -> _Result:
        return _Result()

    backend = InMemoryBackend(clock=FakeClock(_NOW))
    client = JobsClient(backend)

    backend.register_stub(cancelling_actor, _self_cancelling_stub)

    handle = await client.enqueue(cancelling_actor, _Payload())
    with structlog.testing.capture_logs() as captured:
        await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "cancelled"
    timeouts = [e for e in captured if e.get("event") == "on-cancel-hook-timeout"]
    assert len(timeouts) == 1, f"expected one timeout warning; captured={captured}"
    assert timeouts[0]["timeout_seconds"] == 0.0
    assert completed == []


async def test_explicit_on_cancel_timeout_override_lets_inherited_hook_complete() -> None:
    """An explicit ``on_cancel_timeout=3.0`` overrides the ref's zero bound
    while the inherited hook still fires to completion."""
    completed: list[str] = []

    @actor(on_cancel=_yielding_cancel_hook(completed), on_cancel_timeout=0.0)
    async def cancelling_actor(payload: _Payload) -> _Result:
        return _Result()

    backend = InMemoryBackend(clock=FakeClock(_NOW))
    client = JobsClient(backend)

    backend.register_stub(cancelling_actor, _self_cancelling_stub, on_cancel_timeout=3.0)

    handle = await client.enqueue(cancelling_actor, _Payload())
    with structlog.testing.capture_logs() as captured:
        await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "cancelled"
    assert completed == ["completed"]
    timeouts = [e for e in captured if e.get("event") == "on-cancel-hook-timeout"]
    assert timeouts == []


# ── Persisted terminal row contract ─────────────────────────────────────


async def test_on_cancel_receives_persisted_terminal_row_after_durable_cancel() -> None:
    """After ``mark_cancelled`` confirms the cancel durably, ``on_cancel``
    receives the persisted terminal ``JobRow`` (``cancelled``, finished time,
    cancel origin, cancel request timestamp, released lock) rather than the
    dispatch-time ``running`` snapshot."""
    clock = FakeClock(_NOW)
    backend = InMemoryBackend(clock=clock)
    backend.register_actor_config(actor="terminal_cancel_row_actor")
    args = EnqueueArgs(
        id=new_job_id(),
        actor="terminal_cancel_row_actor",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_NOW,
    )
    await backend.enqueue(args)
    dispatched = await backend.dispatch_batch(
        _WORKER_ID, ["default"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert len(dispatched) == 1
    job = dispatched[0]

    assert await backend.write_cancel_request(job.id, "operator stop") is True
    finished_at = _NOW + timedelta(seconds=5)
    clock.advance(timedelta(seconds=5))

    calls: list[JobRow] = []

    def hook(job_row: JobRow) -> None:
        calls.append(job_row)

    async def cancelling_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    cfg = StubActorConfig(
        retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0),
        on_cancel=hook,
    )
    obs_mod.set_otel_enabled(False)

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            backend,
            job,
            _WORKER_ID,
            run_actor=cancelling_actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clock,
        )

    assert len(calls) == 1
    hook_row = calls[0]
    assert hook_row.status == "cancelled"
    assert hook_row.finished_at == finished_at
    assert hook_row.error_class == CANCEL_ORIGIN_COOPERATIVE
    assert hook_row.cancel_requested_at == _NOW
    assert hook_row.locked_by_worker is None
    assert hook_row.lock_expires_at is None


class _OperatorRetryAfterCancelBackend(InMemoryBackend):
    """Replays the job through the real public ``retry_job`` the moment the
    cancel write lands, before the consumer can touch the row again.

    If the cancel site ever re-derived the hook row from a post-write
    read, this double makes it read the re-pended row the replay left.
    """

    def __init__(self, *, clock: FakeClock) -> None:
        super().__init__(clock=clock)
        self.retry_landed: bool | None = None

    async def mark_cancelled(
        self,
        job_id: JobId,
        worker_id: UUID,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        row = await super().mark_cancelled(
            job_id,
            worker_id,
            progress_seq,
            progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )
        if row is not None:
            self.retry_landed = await self.retry_job(job_id)
        return row


async def test_on_cancel_keeps_terminal_row_when_operator_retries_after_cancel_write() -> None:
    """An operator replay can commit between the cancel write and the
    hook-row delivery; the attempt's hook must still see its own cancelled
    row, not the re-pended row the next run owns."""
    clock = FakeClock(_NOW)
    backend = _OperatorRetryAfterCancelBackend(clock=clock)
    backend.register_actor_config(actor="replay_cancel_row_actor")
    args = EnqueueArgs(
        id=new_job_id(),
        actor="replay_cancel_row_actor",
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_NOW,
    )
    await backend.enqueue(args)
    dispatched = await backend.dispatch_batch(
        _WORKER_ID, ["default"], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert len(dispatched) == 1
    job = dispatched[0]

    assert await backend.write_cancel_request(job.id, "operator stop") is True
    clock.advance(timedelta(seconds=5))

    calls: list[JobRow] = []

    def hook(job_row: JobRow) -> None:
        calls.append(job_row)

    async def cancelling_actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError

    cfg = StubActorConfig(
        retry=RetryPolicy(kind="transient", max_attempts=3, jitter=0.0),
        on_cancel=hook,
    )
    obs_mod.set_otel_enabled(False)

    with pytest.raises(asyncio.CancelledError):
        await consume_one_job(
            backend,
            job,
            _WORKER_ID,
            run_actor=cancelling_actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clock,
        )

    assert backend.retry_landed is True, "the operator replay must win the read-back race"
    assert len(calls) == 1
    hook_row = calls[0]
    assert hook_row.status == "cancelled"
    assert hook_row.finished_at is not None
    assert hook_row.error_class == CANCEL_ORIGIN_COOPERATIVE
    assert hook_row.cancel_requested_at == _NOW
    assert hook_row.locked_by_worker is None
    assert hook_row.lock_expires_at is None
