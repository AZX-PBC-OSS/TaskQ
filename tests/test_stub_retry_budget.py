"""The job row's retry budget and the stub's backoff curve are separate knobs.

The twin's retry-exhaustion check reads the ROW: ``mark_failed_or_retry``
fails the job once ``row.attempt >= row.max_attempts``, and every row
carries the budget its enqueuing call stamped from the ActorRef. A stub
registration never moves that budget, whatever order it lands in, so a
job fails on the attempt ceiling the enqueue declared.

``register_stub(retry=...)`` configures the failure classifier's curve
scalars instead (``backoff``, ``base``, ``cap``, ``jitter``,
``time_budget``). Omitted, the stub inherits the ActorRef's declared
curve; explicit, the policy replaces it. The row's ``max_attempts`` and
``retry_kind`` stay authoritative either way, so a stub's ``retry=``
cannot raise or lower the attempt ceiling.
"""

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel

from taskq._ids import new_job_id
from taskq.actor import actor
from taskq.backend._protocol import EnqueueArgs, JobId
from taskq.client import JobsClient
from taskq.retry import RetryPolicy
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_START = datetime(2025, 1, 1, tzinfo=UTC)


class BudgetPayload(BaseModel):
    value: int = 0


@actor(retry=RetryPolicy(max_attempts=5, jitter=0.0))
async def budget_actor(payload: BudgetPayload) -> BudgetPayload:
    return payload


@actor(
    retry=RetryPolicy(
        max_attempts=4,
        backoff="fixed",
        base=timedelta(seconds=7),
        jitter=0.0,
    )
)
async def fixed_curve_actor(payload: BudgetPayload) -> BudgetPayload:
    return payload


def _failing_stub(calls: list[int]) -> "object":
    """Build a stub that records each attempt's number and always fails."""

    async def failing(payload: object, ctx: object) -> object:
        calls.append(ctx.attempt)  # type: ignore[attr-defined]  # Why: stub ctx is duck-typed; the attempt counter is the pin.
        raise RuntimeError("always fails")

    return failing


async def _attempt_start_times(backend: InMemoryBackend, job_id: JobId) -> list[datetime]:
    """The clock time each attempt started, one entry per attempt."""
    attempts = await backend.get_attempts(job_id)
    return [attempt.started_at for attempt in attempts]


async def test_row_budget_is_the_enqueue_declaration_the_stub_never_moves() -> None:
    """The row's budget is stamped by the enqueue (the client stamps it
    from the ActorRef), and the stub's registration never moves it,
    before or after: a stub whose retry= says 2 under a ref declaring 5
    runs the ref's 5, exactly as production would (the row's budget is
    the enqueuing side's declaration)."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []

    backend.register_stub(
        budget_actor,
        _failing_stub(calls),
        retry=RetryPolicy(max_attempts=2, jitter=0.0),
    )

    handle = await client.enqueue(budget_actor, BudgetPayload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.max_attempts == 5, (
        f"the ref's declared budget stamps the row; got {row.max_attempts}"
    )

    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "failed", f"got status={row.status} error={row.error_class}"
    assert row.max_attempts == 5
    assert len(calls) == 5, f"the enqueue declaration governs; got {len(calls)} attempts"


async def test_stub_registered_after_enqueue_never_moves_the_row_budget() -> None:
    """The row's budget is a bound: a stub registered after the enqueue
    cannot move it. The row carries the ref's enqueue-time stamp (5) and
    runs to it, however late the stub lands."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []

    handle = await client.enqueue(budget_actor, BudgetPayload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.max_attempts == 5, "the enqueue-time stamp is the ref's declared budget"

    backend.register_stub(
        budget_actor,
        _failing_stub(calls),
        retry=RetryPolicy(max_attempts=2, jitter=0.0),
    )

    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "failed", f"got status={row.status} error={row.error_class}"
    assert row.max_attempts == 5, "a late registration must not move the row's budget"
    assert len(calls) == 5, f"the row's enqueue-time budget governs; got {len(calls)} attempts"


async def test_stub_without_retry_keeps_the_ref_declared_budget() -> None:
    """Stubbed without ``retry=``: the ref's declared 5 stands. The
    historical stub default (``RetryPolicy(jitter=0.0)``, max_attempts=3)
    must not restamp the row down to 3."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []

    backend.register_stub(budget_actor, _failing_stub(calls))

    handle = await client.enqueue(budget_actor, BudgetPayload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.max_attempts == 5, (
        "the ref's declared budget must stand when the stub declares no "
        f"retry= of its own; got {row.max_attempts}"
    )

    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "failed", f"got status={row.status} error={row.error_class}"
    assert row.max_attempts == 5
    assert len(calls) == 5, (
        "the job must run the actor's declared 5 attempts, not the stub "
        f"default's 3; got {len(calls)}"
    )


async def test_bare_name_stub_with_retry_does_not_move_the_row_budget() -> None:
    """A stub registered by bare name (no ref) with an explicit
    ``retry=`` does not move a row the enqueue already stamped: the
    enqueue's declaration is the budget, whatever the registration says.
    To test exhaustion at N attempts, declare N at the enqueue."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    calls: list[int] = []

    args = EnqueueArgs(
        id=new_job_id(),
        actor="budget_actor",
        queue="default",
        payload={},
        max_attempts=5,
        retry_kind="transient",
        scheduled_at=_START,
    )
    await backend.enqueue(args)

    backend.register_stub(
        "budget_actor",
        _failing_stub(calls),
        retry=RetryPolicy(max_attempts=2, jitter=0.0),
    )

    await backend.run_until_drained()

    row = await backend.get(args.id)
    assert row is not None
    assert row.status == "failed", f"got status={row.status} error={row.error_class}"
    assert row.max_attempts == 5, "the enqueue's declaration is the budget"
    assert len(calls) == 5, f"got {len(calls)} attempts"


async def test_omitted_retry_inherits_the_ref_backoff_curve() -> None:
    """Without ``retry=`` the stub runs the actor's declared curve: a
    fixed 7s backoff between attempts, under the row's 4-attempt budget."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []

    backend.register_stub(fixed_curve_actor, _failing_stub(calls))

    handle = await client.enqueue(fixed_curve_actor, BudgetPayload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.max_attempts == 4, "the ref stamps the row's budget at enqueue"

    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "failed", f"got status={row.status} error={row.error_class}"
    assert len(calls) == 4
    assert await _attempt_start_times(backend, handle.job_id) == [
        _START,
        _START + timedelta(seconds=7),
        _START + timedelta(seconds=14),
        _START + timedelta(seconds=21),
    ], "the stub inherits the ref's fixed 7s curve"


async def test_explicit_retry_none_still_inherits_the_ref_backoff_curve() -> None:
    """``retry=None`` means omitted, not "use the stub default": the ref's
    declared curve still governs the observed backoff."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []

    backend.register_stub(fixed_curve_actor, _failing_stub(calls), retry=None)

    handle = await client.enqueue(fixed_curve_actor, BudgetPayload())
    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "failed", f"got status={row.status} error={row.error_class}"
    assert len(calls) == 4
    assert await _attempt_start_times(backend, handle.job_id) == [
        _START,
        _START + timedelta(seconds=7),
        _START + timedelta(seconds=14),
        _START + timedelta(seconds=21),
    ], "retry=None inherits the ref's fixed 7s curve"


async def test_explicit_retry_replaces_the_curve_and_leaves_the_row_budget() -> None:
    """An explicit ``retry=`` replaces the curve scalars the classifier
    reads (11s fixed instead of the ref's 7s) while the row's enqueue-time
    budget still governs how many attempts run."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []

    backend.register_stub(
        fixed_curve_actor,
        _failing_stub(calls),
        retry=RetryPolicy(
            max_attempts=1,
            backoff="fixed",
            base=timedelta(seconds=11),
            jitter=0.0,
        ),
    )

    handle = await client.enqueue(fixed_curve_actor, BudgetPayload())
    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.max_attempts == 4, "an explicit stub retry= never moves the row's budget"

    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "failed", f"got status={row.status} error={row.error_class}"
    assert row.max_attempts == 4
    assert len(calls) == 4, f"the row's 4-attempt budget governs; got {len(calls)} attempts"
    assert await _attempt_start_times(backend, handle.job_id) == [
        _START,
        _START + timedelta(seconds=11),
        _START + timedelta(seconds=22),
        _START + timedelta(seconds=33),
    ], "the explicit policy supplies the curve"


async def test_explicit_retry_kind_does_not_replace_the_row_retry_kind() -> None:
    """The row's retry kind is authoritative like its attempt budget.

    An indefinite row still retries after an explicit stub policy says
    transient with one attempt; the explicit policy supplies only the curve.
    """

    @actor(
        retry=RetryPolicy(
            kind="indefinite",
            time_budget=timedelta(hours=2),
            backoff="fixed",
            base=timedelta(seconds=7),
            jitter=0.0,
        )
    )
    async def indefinite_row_actor(payload: BudgetPayload) -> BudgetPayload:
        return payload

    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []

    def fail_once(payload: object, ctx: object) -> object:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("the indefinite row must retry this")
        return {"ok": True}

    backend.register_stub(
        indefinite_row_actor,
        fail_once,
        retry=RetryPolicy(
            kind="transient",
            max_attempts=1,
            backoff="fixed",
            base=timedelta(seconds=7),
            jitter=0.0,
        ),
    )

    handle = await client.enqueue(indefinite_row_actor, BudgetPayload())
    await backend.run_until_drained()

    row = await backend.get(handle.job_id)
    assert row is not None
    assert row.status == "succeeded"
    assert row.retry_kind == "indefinite"
    assert len(calls) == 2
    assert await _attempt_start_times(backend, handle.job_id) == [
        _START,
        _START + timedelta(seconds=7),
    ]


async def test_omitted_retry_inherits_ref_cap_and_jitter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The inherited curve includes its cap and jitter, not just its base.

    A lower-bound draw makes the expected delays deterministic: 8s raw
    becomes 4s, then the 16s raw value caps at 9s and draws 4.5s.
    """

    class LowerBoundDraw:
        def random(self) -> float:
            return 0.0

    monkeypatch.setattr("taskq.retry._production_rng", LowerBoundDraw())

    @actor(
        retry=RetryPolicy(
            max_attempts=3,
            backoff="exponential",
            base=timedelta(seconds=8),
            cap=timedelta(seconds=9),
            jitter=0.5,
        )
    )
    async def capped_jitter_actor(payload: BudgetPayload) -> BudgetPayload:
        return payload

    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    calls: list[int] = []
    backend.register_stub(capped_jitter_actor, _failing_stub(calls))

    handle = await client.enqueue(capped_jitter_actor, BudgetPayload())
    await backend.run_until_drained()

    assert len(calls) == 3
    assert await _attempt_start_times(backend, handle.job_id) == [
        _START,
        _START + timedelta(seconds=4),
        _START + timedelta(seconds=8.5),
    ]
