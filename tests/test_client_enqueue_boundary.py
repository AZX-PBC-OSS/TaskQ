"""Client enqueue-boundary contracts.

Four behavioural contracts live here:

- ``schedule_to_close``'s DeprecationWarning must blame the USER's call
  line, not taskq internals.  A static stacklevel cannot serve both public
  entries - the user's line is 3 frames above ``build_enqueue_args`` via
  ``JobsClient.enqueue`` and 4 via the ``TaskQ.enqueue`` facade - so the
  warning walks to the first frame outside the taskq package.
- Temporal/duration input validation: naive datetimes must be rejected
  for ``scheduled_at`` / ``schedule_to_close`` (docs already claim "naive
  datetimes are not accepted at the backend boundary"), and negative
  ``result_ttl`` / ``schedule_to_close_interval`` must be rejected -
  mirroring ``start_to_close``'s boundary checks.
- Transactional ``connection=`` routing: a caller-supplied connection
  carries the job INSERT through ``enqueue_with_conn`` (the write lands on
  that connection, not the backend pool), the no-connection call stays on
  the backend pool, and the in-memory backend mirrors the PostgreSQL
  routing. The one-connection-per-unit-of-work concurrency refusal
  (``ConcurrentConnectionError``) is owned by
  ``tests/test_backend_enqueue_with_conn.py``.
- ``TaskQ.enqueue`` facade forwarding: the facade forwards every enqueue
  argument to ``JobsClient.enqueue`` and preserves the returned handle's
  typing, so the two public entries speak one contract.
- Actor-default resolution on the scalar arm: the ``@actor(priority=...,
  tags=...)`` declaration applies under the default
  ``TASKQ_ACTOR_DEFAULTS=literal``, the stored ``actor_config`` columns win
  under ``"stored"`` (``0`` and ``()`` included) while falling back to the
  declaration on SQL ``NULL``/a missing row, an explicit per-call
  ``priority`` always wins, and the two tag groups are unioned in
  first-occurrence order.
"""

import asyncio
import math
import sys
import time
import warnings
from datetime import UTC, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
import structlog
from pydantic import BaseModel, TypeAdapter

from taskq.actor import ActorRef, actor
from taskq.backend._protocol import (
    DEFAULT_UNIQUE_STATES,
    ActorSnapshot,
    EnqueueArgs,
    JobFilter,
    JobRow,
    JobStatus,
)
from taskq.backend.clock import SystemClock
from taskq.batch import EnqueueItem
from taskq.client._jobs import JobsClient
from taskq.exceptions import IdempotencyKeyActorMismatchError, UnknownQueueError
from taskq.retry import RetryPolicy
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from tests._actor_defaults import stored_defaults_client

_START = datetime(2025, 1, 1, tzinfo=UTC)
_FUTURE_DEADLINE = _START + timedelta(minutes=10)


class _Payload(BaseModel):
    value: int = 0


@actor(name="client_boundary_actor")
async def _boundary_actor(_payload: _Payload) -> None:
    pass


@actor(name="client_boundary_neg_result_ttl_actor", result_ttl=timedelta(seconds=-1))
async def _neg_result_ttl_actor(_payload: _Payload) -> None:
    pass


@actor(
    name="client_boundary_neg_budget_actor",
    retry=RetryPolicy(kind="indefinite", time_budget=timedelta(seconds=-1)),
)
async def _neg_budget_actor(_payload: _Payload) -> None:
    pass


def _make_client() -> JobsClient:
    return JobsClient(backend=InMemoryBackend(FakeClock(_START)), clock=SystemClock())


def _dedup_ref(
    *,
    name: str = "client_boundary_dedup_actor",
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
) -> ActorRef[_Payload, _Payload]:
    """Build a ref directly so enqueue-time resolution is tested independently
    of declaration-time validation."""

    async def _handler(payload: _Payload) -> _Payload:
        return payload

    return ActorRef(
        name=name,
        queue="default",
        fn=_handler,
        wants_ctx=False,
        dependencies={},
        payload_type=_Payload,
        result_adapter=TypeAdapter(_Payload),
        retry=RetryPolicy(),
        result_ttl=None,
        unique_for=unique_for,
        unique_states=unique_states,
    )


def _stored_defaults_client(backend: InMemoryBackend) -> JobsClient:
    return stored_defaults_client(backend, SystemClock())


def _next_line() -> int:
    """Line number of the statement immediately after the call to this
    helper minus one - i.e. the line the caller places directly below it,
    which each test pins as the user's enqueue call line."""
    return sys._getframe(1).f_lineno + 1


# ── Deprecation warning blames the caller's enqueue line ────────────────


async def test_schedule_to_close_warning_blames_jobs_client_caller() -> None:
    """Via the JobsClient.enqueue public entry (user → JobsClient.enqueue →
    build_enqueue_args → warn), the warning's reported location must be the
    USER's enqueue line - 3 frames up - not taskq/client/_jobs.py."""
    client = _make_client()
    with pytest.warns(
        DeprecationWarning, match=r"schedule_to_close \(absolute datetime\) is deprecated"
    ) as record:
        expected_line = _next_line()  # the enqueue call below is the blamed frame
        await client.enqueue(_boundary_actor, _Payload(), schedule_to_close=_FUTURE_DEADLINE)
    assert len(record) == 1
    warning = record[0]
    assert warning.filename == __file__, (
        f"warning blamed {warning.filename!r} (taskq internals), not the user's module"
    )
    assert warning.lineno == expected_line, (
        f"warning blamed line {warning.lineno}, not the user's enqueue call line"
    )


async def test_schedule_to_close_warning_blames_taskq_facade_caller() -> None:
    """Via the TaskQ.enqueue facade (user → TaskQ.enqueue →
    JobsClient.enqueue → build_enqueue_args → warn) - one delegation frame
    deeper, 4 frames up - the warning must still blame the USER's line."""
    from taskq.client._taskq import TaskQ

    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = _make_client()  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    with pytest.warns(
        DeprecationWarning, match=r"schedule_to_close \(absolute datetime\) is deprecated"
    ) as record:
        expected_line = _next_line()  # the enqueue call below is the blamed frame
        await tq.enqueue(_boundary_actor, _Payload(), schedule_to_close=_FUTURE_DEADLINE)
    assert len(record) == 1
    warning = record[0]
    assert warning.filename == __file__, (
        f"warning blamed {warning.filename!r} (taskq internals), not the user's module"
    )
    assert warning.lineno == expected_line, (
        f"warning blamed line {warning.lineno}, not the user's enqueue call line"
    )


# ── Naive datetimes and negative intervals are rejected ─────────────────


async def test_naive_scheduled_at_rejected() -> None:
    """A naive (tz-unaware) scheduled_at raises ValueError at the client
    boundary - docs already claim naive datetimes are not accepted."""
    client = _make_client()
    with pytest.raises(ValueError, match=r"scheduled_at.*timezone-aware"):
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=datetime(2025, 1, 2),  # noqa: DTZ001  # Why: the naive input IS the boundary contract under test.
        )


async def test_naive_schedule_to_close_rejected() -> None:
    """A naive (tz-unaware) schedule_to_close raises ValueError at the
    client boundary (and is not merely warned about)."""
    client = _make_client()
    with (
        pytest.raises(ValueError, match=r"schedule_to_close.*timezone-aware"),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("error")  # Why: a naive value must be rejected, not warned.
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            schedule_to_close=datetime(2025, 1, 2),  # noqa: DTZ001  # Why: the naive input IS the boundary contract under test.
        )


async def test_negative_result_ttl_rejected() -> None:
    """An actor declaring a negative result_ttl is rejected at the enqueue
    boundary - validation existed only in actor-config ops before."""
    client = _make_client()
    with pytest.raises(ValueError, match=r"result_ttl.*non-negative"):
        await client.enqueue(_neg_result_ttl_actor, _Payload())


async def test_negative_schedule_to_close_interval_rejected() -> None:
    """An indefinite-tier actor with a negative retry.time_budget (the
    schedule_to_close_interval source) is rejected at the enqueue
    boundary."""
    client = _make_client()
    with pytest.raises(ValueError, match=r"schedule_to_close_interval.*non-negative"):
        await client.enqueue(_neg_budget_actor, _Payload())


# ── schedule_to_close must be strictly later than scheduled_at ──────────


def _recording_client() -> tuple[JobsClient, list[bool]]:
    """A client whose backend raises the moment enqueue is reached, and the
    ``reached`` flag it flips - the refusal-before-write witness."""
    backend = InMemoryBackend(FakeClock(_START))
    reached: list[bool] = [False]

    async def raise_immediately(_args: EnqueueArgs):
        reached[0] = True
        raise RuntimeError("backend should not be reached")

    object.__setattr__(backend, "enqueue", raise_immediately)
    return JobsClient(backend, clock=SystemClock()), reached


@pytest.mark.parametrize(
    ("scheduled_at", "schedule_to_close"),
    [
        (_START, _START - timedelta(minutes=1)),
        (_START, _START),
    ],
    ids=["before", "equal"],
)
async def test_inverted_deadline_window_rejected_before_backend_write(
    scheduled_at: datetime, schedule_to_close: datetime
) -> None:
    """Dispatch requires ``scheduled_at <= now < schedule_to_close``, so a
    window that ends at or before the schedule time is a job that can never
    execute. The client boundary refuses it, naming both fields, before any
    backend write."""
    client, reached = _recording_client()
    with pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"):
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=scheduled_at,
            schedule_to_close=schedule_to_close,
        )
    assert not reached[0], "backend was reached before validation fired"


async def test_inverted_deadline_refused_across_timezones_at_the_same_instant() -> None:
    """Aware datetimes compare by instant regardless of offset: a window
    equal to the schedule time in a different zone (00:00Z == 05:00+05:00)
    is the same dead-on-arrival job and is refused."""
    client, _ = _recording_client()
    same_instant_other_zone = datetime(2025, 1, 1, 5, 0, tzinfo=timezone(timedelta(hours=5)))
    with pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"):
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=_START,
            schedule_to_close=same_instant_other_zone,  # Why: the fixed offset IS the cross-timezone contract under test.
        )


async def test_inverted_deadline_refused_across_timezones_at_an_earlier_instant() -> None:
    """A window ending before the schedule time in another zone
    (23:00+05:00 == 18:00Z the day before, earlier than 00:00Z) is refused
    too."""
    client, _ = _recording_client()
    earlier_instant_other_zone = datetime(2024, 12, 31, 23, 0, tzinfo=timezone(timedelta(hours=5)))
    with pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"):
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=_START,
            schedule_to_close=earlier_instant_other_zone,  # Why: the fixed offset IS the cross-timezone contract under test.
        )


@pytest.mark.parametrize(
    "boundary",
    [
        datetime.min.replace(tzinfo=timezone(timedelta(hours=1))),
        datetime.max.replace(tzinfo=timezone(timedelta(hours=-1))),
    ],
    ids=["minimum-with-positive-offset", "maximum-with-negative-offset"],
)
async def test_equal_deadline_instants_are_refused_at_datetime_bounds(boundary: datetime) -> None:
    """UTC normalization must not turn an equal-instant refusal into an
    overflow at the edges of the datetime domain."""
    client, reached = _recording_client()

    with pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"):
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=boundary,
            schedule_to_close=boundary,
        )

    assert not reached[0]


async def test_valid_later_deadline_is_accepted_and_still_warns() -> None:
    """A window strictly after the schedule time (in another zone, past the
    instant check) enqueues with the existing DeprecationWarning intact."""
    client = _make_client()
    later_instant_other_zone = datetime(2025, 1, 1, 17, 30, tzinfo=timezone(timedelta(hours=5)))
    with pytest.warns(DeprecationWarning, match=r"schedule_to_close \(absolute datetime\)"):
        handle = await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=_START,
            schedule_to_close=later_instant_other_zone,  # Why: the fixed offset IS the cross-timezone contract under test.
        )
    assert handle.job_id is not None


async def test_deadline_window_compares_dst_fold_instants_not_wall_times() -> None:
    """A later wall-clock reading in the first DST fold can be the earlier
    instant; ordering by wall time would admit a job whose deadline has
    already passed relative to its schedule time."""
    zone = ZoneInfo("America/New_York")
    scheduled_at = datetime(2024, 11, 3, 1, 30, tzinfo=zone, fold=1)
    schedule_to_close = datetime(2024, 11, 3, 1, 45, tzinfo=zone, fold=0)
    assert schedule_to_close.astimezone(UTC) < scheduled_at.astimezone(UTC)
    client, reached = _recording_client()

    with pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"):
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=scheduled_at,
            schedule_to_close=schedule_to_close,
        )

    assert not reached[0]


async def test_later_deadline_in_second_dst_fold_is_accepted() -> None:
    """An earlier wall-clock reading in the second DST fold can be the later
    instant and must not be refused as an inverted window."""
    zone = ZoneInfo("America/New_York")
    scheduled_at = datetime(2024, 11, 3, 1, 30, tzinfo=zone, fold=0)
    schedule_to_close = datetime(2024, 11, 3, 1, 15, tzinfo=zone, fold=1)
    assert schedule_to_close.astimezone(UTC) > scheduled_at.astimezone(UTC)
    client = _make_client()

    with pytest.warns(DeprecationWarning, match=r"schedule_to_close \(absolute datetime\)"):
        handle = await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=scheduled_at,
            schedule_to_close=schedule_to_close,
        )

    assert handle.job_id is not None


async def test_inverted_deadline_refused_across_spring_forward_gap() -> None:
    """Ordinary ``datetime + timedelta`` arithmetic across the spring-forward
    transition can yield ``scheduled_at=02:30-05:00`` (07:30Z) and
    ``schedule_to_close=03:15-04:00`` (07:15Z): same ZoneInfo, both fold=0,
    but an instant 15 minutes earlier. Comparison must use instants, refuse
    before the deprecation warning, and never reach the backend."""
    zone = ZoneInfo("America/New_York")
    scheduled_at = datetime(2024, 3, 10, 1, 30, tzinfo=zone) + timedelta(hours=1)
    schedule_to_close = scheduled_at + timedelta(minutes=45)
    assert schedule_to_close.astimezone(UTC) < scheduled_at.astimezone(UTC)
    client, reached = _recording_client()

    with (
        pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("error")  # Why: refusal must precede any DeprecationWarning.
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=scheduled_at,
            schedule_to_close=schedule_to_close,
        )

    assert not reached[0], "backend was reached before validation fired"


async def test_later_deadline_in_spring_forward_gap_is_accepted() -> None:
    """A deadline whose wall reading falls in the spring-forward gap can still
    be the strictly later instant (``02:40-05:00`` == 07:40Z is later than
    ``03:20-04:00`` == 07:20Z). It must be accepted, with the deprecation
    warning contract intact."""
    zone = ZoneInfo("America/New_York")
    scheduled_at = datetime(2024, 3, 10, 3, 20, tzinfo=zone, fold=0)
    schedule_to_close = datetime(2024, 3, 10, 2, 40, tzinfo=zone, fold=0)
    assert schedule_to_close.astimezone(UTC) > scheduled_at.astimezone(UTC)
    client = _make_client()

    with pytest.warns(DeprecationWarning, match=r"schedule_to_close \(absolute datetime\)"):
        handle = await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=scheduled_at,
            schedule_to_close=schedule_to_close,
        )

    assert handle.job_id is not None


async def test_inverted_deadline_refusal_emits_no_deprecation_warning() -> None:
    """The ordering refusal fires before the deprecation warning, so an
    invalid call is refused without also blaming the caller for the
    deprecated absolute form they are about to fix anyway."""
    client, _ = _recording_client()
    with (
        pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter(
            "error"
        )  # Why: any DeprecationWarning would raise and mask the refusal.
        await client.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=_START,
            schedule_to_close=_START,
        )


async def test_facade_refuses_inverted_deadline_window() -> None:
    """The TaskQ facade forwards to JobsClient.enqueue, so it inherits the
    same ordering refusal."""
    from taskq.client._taskq import TaskQ

    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = _make_client()  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    with pytest.raises(ValueError, match=r"schedule_to_close.*scheduled_at"):
        await tq.enqueue(
            _boundary_actor,
            _Payload(),
            scheduled_at=_START,
            schedule_to_close=_START,
        )


# ── Transactional connection routing and facade forwarding ───────────────


class _Result(BaseModel):
    doubled: int


@actor(name="client_boundary_typed_actor")
async def _typed_actor(payload: _Payload) -> _Result:
    return _Result(doubled=payload.value * 2)


@actor(name="client_boundary_other_actor")
async def _other_actor(_payload: _Payload) -> None:
    pass


@actor(name="client_boundary_unique_actor", unique_for=timedelta(minutes=5))
async def _unique_actor(_payload: _Payload) -> None:
    pass


class _IntLike(int):
    """An int subclass that is still not a legitimate ``durable`` bool."""


class _RecordingBackend(InMemoryBackend):
    """InMemoryBackend subclass that records autonomous vs connection-bound enqueues."""

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        self.enqueue_calls: list[EnqueueArgs] = []
        self.enqueue_with_conn_calls: list[tuple[object, EnqueueArgs]] = []
        self.acquire_timeouts: list[float | None] = []
        self.snapshot_calls = 0

    async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
        self.snapshot_calls += 1
        return await super().get_actor_snapshots()

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        self.enqueue_calls.append(args)
        self.acquire_timeouts.append(acquire_timeout)
        return await super().enqueue(args, acquire_timeout=acquire_timeout)

    async def enqueue_with_conn(self, conn: object, args: EnqueueArgs) -> JobRow:
        self.enqueue_with_conn_calls.append((conn, args))
        return await super().enqueue_with_conn(conn, args)


# ── Dedup term validation at the client boundary ─────────────────────────


@pytest.mark.parametrize(
    ("ref_kwargs", "match"),
    [
        ({"unique_for": timedelta(0)}, "unique_for"),
        ({"unique_for": timedelta(seconds=-1)}, "unique_for"),
        ({"unique_for": 15.0}, "unique_for"),
        ({"unique_states": ()}, "unique_states"),
        ({"unique_states": "pending"}, "unique_states"),
        ({"unique_states": ["pending"]}, "unique_states"),
        ({"unique_states": ("bogus",)}, "unique_states"),
    ],
    ids=[
        "zero-window",
        "negative-window",
        "non-timedelta-window",
        "empty-states",
        "bare-string-states",
        "list-states",
        "unknown-state",
    ],
)
async def test_jobs_client_and_taskq_refuse_invalid_resolved_dedup_terms_before_write(
    ref_kwargs: dict[str, object], match: str
) -> None:
    from taskq.client._taskq import TaskQ

    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = client  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.
    ref = _dedup_ref(**ref_kwargs)  # type: ignore[arg-type]  # Why: the invalid runtime value is the boundary contract under test.

    with pytest.raises(ValueError, match=match):
        await client.enqueue(ref, _Payload())

    with pytest.raises(ValueError, match=match):
        await tq.enqueue(ref, _Payload())

    assert backend.enqueue_calls == []
    assert backend.enqueue_with_conn_calls == []
    assert await backend.list_jobs(JobFilter(limit=50)) == []


async def test_batch_enqueue_refuses_invalid_resolved_dedup_terms_before_any_write() -> None:
    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())
    valid_ref = _dedup_ref(
        name="client_boundary_valid_dedup_actor", unique_for=timedelta(minutes=1)
    )
    invalid_ref = _dedup_ref(name="client_boundary_invalid_dedup_actor", unique_states=())

    with pytest.raises(ValueError, match="unique_states"):
        await client.enqueue_batch(
            [
                EnqueueItem(actor_ref=valid_ref, payload=_Payload(value=1)),
                EnqueueItem(actor_ref=invalid_ref, payload=_Payload(value=2)),
            ]
        )

    assert backend.enqueue_calls == []
    assert backend.enqueue_with_conn_calls == []
    assert await backend.list_jobs(JobFilter(limit=50)) == []


async def test_jobs_client_enqueue_with_connection_routes_to_enqueue_with_conn() -> None:
    """Passing connection= to JobsClient.enqueue dispatches through
    Backend.enqueue_with_conn (never Backend.enqueue) and preserves
    JobHandle typing and was_existing semantics."""
    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())
    sentinel_conn = object()

    first = await client.enqueue(
        _typed_actor,
        _Payload(value=7),
        idempotency_key="conn-routing-key",
        connection=sentinel_conn,  # type: ignore[arg-type]  # Why: unit boundary sentinel verifies pass-through without a live asyncpg connection.
    )
    second = await client.enqueue(
        _typed_actor,
        _Payload(value=7),
        idempotency_key="conn-routing-key",
        connection=sentinel_conn,  # type: ignore[arg-type]  # Why: unit boundary sentinel verifies pass-through without a live asyncpg connection.
    )

    assert backend.enqueue_calls == []
    assert len(backend.enqueue_with_conn_calls) == 2
    assert backend.enqueue_with_conn_calls[0][0] is sentinel_conn
    assert backend.enqueue_with_conn_calls[1][0] is sentinel_conn
    assert first.was_existing is False
    assert second.was_existing is True
    assert second.job_id == first.job_id
    assert first.row.actor == _typed_actor.name


async def test_jobs_client_enqueue_without_connection_routes_to_enqueue() -> None:
    """Omitting connection= (or passing None) dispatches through Backend.enqueue."""
    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())

    handle = await client.enqueue(_typed_actor, _Payload(value=3), connection=None)

    assert len(backend.enqueue_calls) == 1
    assert backend.enqueue_with_conn_calls == []
    assert handle.was_existing is False


@pytest.mark.parametrize(
    "acquire_timeout",
    [0, 0.0, -1.0, math.inf, -math.inf, math.nan, True, False],
    ids=["zero-int", "zero-float", "negative", "inf", "neg-inf", "nan", "true", "false"],
)
async def test_invalid_acquire_timeout_rejected_before_any_backend_call(
    acquire_timeout: object,
) -> None:
    """``TaskQ.enqueue`` and ``JobsClient.enqueue`` reject invalid checkout
    bounds with ``ValueError`` before the capacity read or backend enqueue."""
    from taskq.client._taskq import TaskQ

    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = client  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    with pytest.raises(ValueError, match="acquire_timeout"):
        await client.enqueue(
            _typed_actor,
            _Payload(),
            acquire_timeout=acquire_timeout,  # type: ignore[arg-type]  # Why: invalid runtime inputs are the boundary contract under test.
        )
    with pytest.raises(ValueError, match="acquire_timeout"):
        await tq.enqueue(
            _typed_actor,
            _Payload(),
            acquire_timeout=acquire_timeout,  # type: ignore[arg-type]  # Why: invalid runtime inputs are the boundary contract under test.
        )

    assert backend.snapshot_calls == 0
    assert backend.enqueue_calls == []
    assert backend.enqueue_with_conn_calls == []


async def test_connection_and_acquire_timeout_are_mutually_exclusive() -> None:
    """Supplying both a caller-owned connection and a pool checkout bound is
    refused before any backend work: the connection path has no pool acquire."""
    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())

    with pytest.raises(ValueError, match="mutually exclusive"):
        await client.enqueue(
            _typed_actor,
            _Payload(),
            connection=object(),  # type: ignore[arg-type]  # Why: unit boundary sentinel; validation refuses before backend use.
            acquire_timeout=1.0,
        )

    assert backend.snapshot_calls == 0
    assert backend.enqueue_calls == []
    assert backend.enqueue_with_conn_calls == []


async def test_jobs_client_and_taskq_forward_acquire_timeout() -> None:
    """A valid checkout bound reaches ``Backend.enqueue``; omitting it keeps
    the call keyword-free so custom v3 backends without the parameter work."""
    from taskq.client._taskq import TaskQ

    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = client  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    await client.enqueue(_typed_actor, _Payload(), acquire_timeout=0.75)
    await client.enqueue(_typed_actor, _Payload())
    await tq.enqueue(_typed_actor, _Payload(), acquire_timeout=0.25)

    assert backend.acquire_timeouts == [0.75, None, 0.25]
    assert len(backend.enqueue_calls) == 3
    assert backend.enqueue_with_conn_calls == []


@pytest.mark.parametrize("slow_read", ["capacity", "queue"], ids=["capacity-read", "queue-read"])
async def test_acquire_timeout_bounds_legacy_capacity_and_queue_refreshes(
    slow_read: str,
) -> None:
    """A caller-bound refresh stays bounded when either legacy read blocks."""

    class _SlowLegacyBackend(InMemoryBackend):
        enqueue_calls = 0

        async def get_actor_max_pending(self) -> dict[str, int | None]:
            if slow_read == "capacity":
                await asyncio.Event().wait()
            return {}

        async def get_actor_queues(self) -> dict[str, str]:
            if slow_read == "queue":
                await asyncio.Event().wait()
            return {}

        async def enqueue(
            self, args: EnqueueArgs, *, acquire_timeout: float | None = None
        ) -> JobRow:
            self.enqueue_calls += 1
            return await super().enqueue(args, acquire_timeout=acquire_timeout)

    backend = _SlowLegacyBackend(FakeClock(_START))
    object.__setattr__(backend, "get_actor_snapshots", None)
    client = JobsClient(backend=backend, clock=SystemClock())

    started = time.monotonic()
    with pytest.raises(TimeoutError):
        await client.enqueue(_typed_actor, _Payload(), acquire_timeout=0.05)
    elapsed = time.monotonic() - started

    assert elapsed < 0.75
    assert backend.enqueue_calls == 0


class _LegacyV3EnqueueBackend(InMemoryBackend):
    """A custom v3 double whose ``enqueue(self, args)`` has no timeout parameter."""

    async def enqueue(  # pyright: ignore[reportIncompatibleMethodOverride]  # Why: deliberately models a custom v3 Backend double whose enqueue predates acquire_timeout.
        self, args: EnqueueArgs
    ) -> JobRow:
        return await super().enqueue(args)


async def test_custom_v3_backend_without_acquire_timeout_accepts_none() -> None:
    """``acquire_timeout=None`` must not pass the keyword to ``Backend.enqueue``:
    existing custom v3 doubles declare ``enqueue(self, args)`` only."""
    backend = _LegacyV3EnqueueBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())

    handle = await client.enqueue(_typed_actor, _Payload(value=4), acquire_timeout=None)

    assert handle.was_existing is False
    assert handle.row.actor == _typed_actor.name


async def test_taskq_enqueue_forwards_connection_and_allow_unregistered() -> None:
    """TaskQ.enqueue forwards both connection= and allow_unregistered= to JobsClient.enqueue."""
    from taskq.client._taskq import TaskQ

    backend = _RecordingBackend(FakeClock(_START))
    backend.register_actor_config(actor="served_actor", queue="served_queue")
    strict_settings = TaskQSettings.load_from_dict({"TASKQ_QUEUES_STRICT": "true"})
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = JobsClient(backend=backend, clock=SystemClock(), settings=strict_settings)  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.
    sentinel_conn = object()

    with pytest.raises(UnknownQueueError):
        await tq.enqueue(
            _typed_actor,
            _Payload(value=1),
            queue="dynamic_unregistered_queue",
            connection=sentinel_conn,  # type: ignore[arg-type]  # Why: unit boundary sentinel verifies pass-through without a live asyncpg connection.
        )
    assert backend.enqueue_with_conn_calls == []

    handle = await tq.enqueue(
        _typed_actor,
        _Payload(value=1),
        queue="dynamic_unregistered_queue",
        allow_unregistered=True,
        connection=sentinel_conn,  # type: ignore[arg-type]  # Why: unit boundary sentinel verifies pass-through without a live asyncpg connection.
    )

    assert backend.enqueue_calls == []
    assert len(backend.enqueue_with_conn_calls) == 1
    assert backend.enqueue_with_conn_calls[0][0] is sentinel_conn
    assert handle.was_existing is False
    assert handle.row.queue == "dynamic_unregistered_queue"


@pytest.mark.parametrize(
    "durable",
    [1, 0, "true", "false", None, 1.0, _IntLike(1)],
    ids=["int-one", "int-zero", "truthy-string", "falsy-string", "none", "float", "int-subclass"],
)
async def test_durable_rejects_non_bool_before_backend_io(durable: object) -> None:
    """``durable`` is a strict bool at the client boundary on both entries."""
    from taskq.client._taskq import TaskQ

    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = client  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    with pytest.raises(TypeError, match="durable must be a bool"):
        await client.enqueue(
            _typed_actor,
            _Payload(),
            queue="gpu",
            durable=durable,  # type: ignore[arg-type]  # Why: invalid runtime values are the boundary contract under test.
        )
    with pytest.raises(TypeError, match="durable must be a bool"):
        await tq.enqueue(
            _typed_actor,
            _Payload(),
            queue="gpu",
            durable=durable,  # type: ignore[arg-type]  # Why: invalid runtime values are the boundary contract under test.
        )

    assert backend.snapshot_calls == 0
    assert backend.enqueue_calls == []
    assert backend.enqueue_with_conn_calls == []


async def test_jobs_client_and_taskq_forward_durable_queue_override() -> None:
    """The facade and client encode the same durable override on EnqueueArgs."""
    from taskq.client._taskq import TaskQ

    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = client  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    await client.enqueue(_typed_actor, _Payload(), queue="gpu")
    await client.enqueue(_typed_actor, _Payload(), queue="gpu", durable=False)
    await tq.enqueue(_typed_actor, _Payload(), queue="gpu", durable=True)
    await tq.enqueue(_typed_actor, _Payload(), durable=False)

    assert [(args.queue, args.queue_override) for args in backend.enqueue_calls] == [
        ("gpu", "gpu"),
        ("gpu", None),
        ("gpu", "gpu"),
        (_typed_actor.queue, None),
    ]


@pytest.mark.parametrize("durable", [True, False], ids=["durable", "first-placement-only"])
async def test_scalar_durable_override_still_applies_strict_and_name_validation(
    durable: bool,
) -> None:
    """Both durable spellings hit the same queue-name and strict-queue funnels."""
    backend = _RecordingBackend(FakeClock(_START))
    backend.register_actor_config(actor=_typed_actor.name, queue="served_queue")
    strict_client = JobsClient(
        backend=backend,
        clock=SystemClock(),
        settings=TaskQSettings.load_from_dict({"TASKQ_QUEUES_STRICT": "true"}),
    )
    plain_client = JobsClient(backend=backend, clock=SystemClock())

    with pytest.raises(UnknownQueueError):
        await strict_client.enqueue(
            _typed_actor, _Payload(), queue="unregistered_queue", durable=durable
        )
    for bad_queue in ("bad:queue", "bad\x00queue"):
        with pytest.raises(ValueError, match="invalid queue name"):
            await plain_client.enqueue(_typed_actor, _Payload(), queue=bad_queue, durable=durable)

    assert backend.enqueue_calls == []
    assert backend.enqueue_with_conn_calls == []
    assert await backend.list_jobs(JobFilter(limit=50)) == []


async def test_in_memory_enqueue_with_connection_parity() -> None:
    """InMemoryBackend preserves idempotency dedup, cross-actor mismatch refusal,
    and unique_for dedup through JobsClient.enqueue(..., connection=...)."""
    client = _make_client()
    sentinel_conn = object()

    # Same-actor idempotency dedup
    first = await client.enqueue(
        _boundary_actor,
        _Payload(value=1),
        idempotency_key="parity-idem-key",
        connection=sentinel_conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts any connection stand-in.
    )
    dup = await client.enqueue(
        _boundary_actor,
        _Payload(value=1),
        idempotency_key="parity-idem-key",
        connection=sentinel_conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts any connection stand-in.
    )
    assert first.was_existing is False
    assert dup.was_existing is True
    assert dup.job_id == first.job_id

    # Cross-actor idempotency mismatch raises without inserting a new row
    with pytest.raises(IdempotencyKeyActorMismatchError) as exc_info:
        await client.enqueue(
            _other_actor,
            _Payload(value=2),
            idempotency_key="parity-idem-key",
            connection=sentinel_conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts any connection stand-in.
        )
    assert exc_info.value.actor == _other_actor.name
    assert exc_info.value.existing_actor == _boundary_actor.name
    assert exc_info.value.existing_job_id == first.job_id

    # unique_for dedup
    unique_first = await client.enqueue(
        _unique_actor,
        _Payload(value=10),
        identity_key="entity-42",
        connection=sentinel_conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts any connection stand-in.
    )
    unique_dup = await client.enqueue(
        _unique_actor,
        _Payload(value=10),
        identity_key="entity-42",
        connection=sentinel_conn,  # type: ignore[arg-type]  # Why: InMemoryBackend accepts any connection stand-in.
    )
    assert unique_first.was_existing is False
    assert unique_dup.was_existing is True
    assert unique_dup.job_id == unique_first.job_id


# ── Actor-default resolution on the scalar arm ─────────────────────────


@actor(
    name="client_boundary_defaults_actor",
    priority=7,
    tags=["declared", "shared"],
)
async def _defaults_actor(_payload: _Payload) -> None:
    pass


async def test_literal_mode_applies_declared_priority_and_unions_tags() -> None:
    """The default ``literal`` mode honours the declaration: the declared
    priority applies when the call passes none, and the declared tags union
    with the per-call tags in first-occurrence order."""
    backend = InMemoryBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())

    handle = await client.enqueue(_defaults_actor, _Payload(), tags=["shared", "call"])

    assert handle.row.priority == 7
    assert handle.row.tags == ("declared", "shared", "call")


async def test_literal_mode_empty_call_tags_are_the_union_identity() -> None:
    """``tags=[]`` adds nothing rather than suppressing the declaration's
    default tags; suppression has no per-call spelling."""
    backend = InMemoryBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())

    handle = await client.enqueue(_defaults_actor, _Payload(), tags=[])

    assert handle.row.tags == ("declared", "shared")


async def test_explicit_call_priority_wins_including_zero() -> None:
    """An explicit per-call priority always wins, ``0`` included: the caller's
    admission decision must not be replaced by an actor default."""
    backend = InMemoryBackend(FakeClock(_START))
    client = JobsClient(backend=backend, clock=SystemClock())

    handle = await client.enqueue(_defaults_actor, _Payload(), priority=0)

    assert handle.row.priority == 0


async def test_stored_mode_prefers_stored_defaults_over_the_declaration() -> None:
    """Under ``stored`` the non-NULL stored columns are authoritative: the
    stored priority ``0`` replaces the declared ``7``, and the stored tags
    replace the declared tags rather than merging behind them."""
    backend = InMemoryBackend(FakeClock(_START))
    backend.register_actor_config(
        actor=_defaults_actor.name,
        default_priority=0,
        actor_tags=("stored",),
    )
    client = _stored_defaults_client(backend)

    handle = await client.enqueue(_defaults_actor, _Payload(), tags=["shared", "call"])

    assert handle.row.priority == 0
    # "shared" survives only as the caller's own tag, not as a declared one.
    assert handle.row.tags == ("stored", "shared", "call")


async def test_stored_mode_empty_stored_tags_replace_declared_tags() -> None:
    """Stored ``()`` is authoritative and clears the declaration's tags;
    a NULL stored priority still falls back to the declared ``7``."""
    backend = InMemoryBackend(FakeClock(_START))
    backend.register_actor_config(actor=_defaults_actor.name, actor_tags=())
    client = _stored_defaults_client(backend)

    handle = await client.enqueue(_defaults_actor, _Payload())

    assert handle.row.tags == ()
    assert handle.row.priority == 7


async def test_stored_mode_falls_back_to_the_declaration_on_null_columns() -> None:
    """A stored row with both columns SQL ``NULL`` means "unsynced", not
    "empty": the declaration supplies both values."""
    backend = InMemoryBackend(FakeClock(_START))
    backend.register_actor_config(actor=_defaults_actor.name)
    client = _stored_defaults_client(backend)

    handle = await client.enqueue(_defaults_actor, _Payload())

    assert handle.row.priority == 7
    assert handle.row.tags == ("declared", "shared")


async def test_stored_mode_missing_row_falls_back_to_the_declaration() -> None:
    """``stored`` mode must not require a registered row: an actor that has
    never booted resolves to its declaration."""
    backend = InMemoryBackend(FakeClock(_START))
    client = _stored_defaults_client(backend)

    handle = await client.enqueue(_defaults_actor, _Payload())

    assert handle.row.priority == 7
    assert handle.row.tags == ("declared", "shared")


async def test_stored_mode_explicit_call_priority_wins_over_the_stored_default() -> None:
    """Call > stored > declaration: an explicit priority beats the operator's
    stored default, which itself beats the declaration."""
    backend = InMemoryBackend(FakeClock(_START))
    backend.register_actor_config(actor=_defaults_actor.name, default_priority=0)
    client = _stored_defaults_client(backend)

    handle = await client.enqueue(_defaults_actor, _Payload(), priority=3)

    assert handle.row.priority == 3


async def test_literal_mode_ignores_stored_defaults() -> None:
    """``literal`` mode (the default) never reads the stored columns, so a
    row synced under ``stored`` cannot change what a literal client enqueues."""
    backend = InMemoryBackend(FakeClock(_START))
    backend.register_actor_config(
        actor=_defaults_actor.name,
        default_priority=0,
        actor_tags=("stored",),
    )
    client = JobsClient(backend=backend, clock=SystemClock())

    handle = await client.enqueue(_defaults_actor, _Payload())

    assert handle.row.priority == 7
    assert handle.row.tags == ("declared", "shared")


async def test_stored_mode_fails_open_to_the_declaration_on_a_cold_read_failure() -> None:
    """A ``stored`` client whose snapshot read fails falls open to the
    declaration rather than failing the enqueue, and the warning names the
    configured mode so an operator can see why stored defaults were skipped."""

    class _UnreadableSnapshots(InMemoryBackend):
        async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
            raise RuntimeError("backend down")

    backend = _UnreadableSnapshots(clock=FakeClock(_START))
    client = _stored_defaults_client(backend)

    with structlog.testing.capture_logs() as logs:
        handle = await client.enqueue(_defaults_actor, _Payload())

    assert handle.row.priority == 7
    assert handle.row.tags == ("declared", "shared")
    assert any(
        entry.get("event") == "actor-capacity-cache-refresh-failed"
        and entry.get("actor_defaults") == "stored"
        for entry in logs
    ), "the cold-read failure must be visible with the configured mode"


async def test_taskq_facade_applies_stored_defaults() -> None:
    """The facade is one of the wired enqueue paths: a ``TaskQ`` holding a
    stored-mode client resolves the same way as the client it delegates to."""
    from taskq.client._taskq import TaskQ

    backend = InMemoryBackend(FakeClock(_START))
    backend.register_actor_config(
        actor=_defaults_actor.name,
        default_priority=1,
        actor_tags=("stored",),
    )
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = _stored_defaults_client(backend)  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    handle = await tq.enqueue(_defaults_actor, _Payload())

    assert handle.row.priority == 1
    assert handle.row.tags == ("stored",)
