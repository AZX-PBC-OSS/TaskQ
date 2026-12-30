"""The ``tr_notify_job_insert`` trigger is the sole wake source for inserts.

No enqueue path follows its INSERT with its own
``SELECT pg_notify(wake_channel, '')``: the trigger already wakes the row's
queue for every claimable pending row. The removed app-side broadcast was
redundant on the pool path, woke listeners twice on a caller's bare
connection, and woke the fleet even for a future-dated enqueue. Every insert
path decides ``status`` server-side, so the trigger's WHEN clause keeps
future rows silent.

Each assertion counts deliveries over a settling window rather than
waiting for the first: the property under test is the exact number.

The trigger also filters to rows a worker can claim on arrival. A workflow
graph create is the shape that exposes it: the run's ``__flow__`` root and
its dependency-blocked steps wake nobody, while every ready step wakes its
own queue.
"""

import asyncio
from collections import Counter
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta

import asyncpg
import pytest

from taskq.constants import wake_channel
from taskq.queue_capacity import QueueWakeSignal
from taskq.testing.assertions import wait_for
from taskq.testing.fixtures import JobsApp
from taskq.testing.jobs import make_enqueue_args
from taskq.worker.notify import _make_callback

pytestmark = pytest.mark.integration

#: The positive cases deliver in milliseconds; a spurious second delivery
#: would too, so this window is decisive for the counts below.
_SETTLE = 0.5


class _Listener:
    def __init__(self, dsn: str, channel: str) -> None:
        self._dsn = dsn
        self._channel = channel
        self.payloads: list[str] = []

    @property
    def deliveries(self) -> int:
        return len(self.payloads)

    async def __aenter__(self) -> "_Listener":
        self._conn = await asyncpg.connect(self._dsn)
        await self._conn.add_listener(self._channel, self._on_notify)  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type.
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self._conn.close()

    def _on_notify(self, _conn: object, _pid: int, _ch: str, payload: str) -> None:
        self.payloads.append(payload)

    async def settled(self) -> int:
        await asyncio.sleep(_SETTLE)
        return self.deliveries


def _listener(app: JobsApp) -> _Listener:
    return _Listener(str(app.deps.settings.pg_dsn), wake_channel(app.deps.settings.schema_name))


@asynccontextmanager
async def _wake_subscriber(app: JobsApp, queues: list[str]) -> AsyncGenerator[QueueWakeSignal]:
    """Listen through the production callback and expose its queue-scoped wake.

    ``notify_listener_loop`` wires exactly this pair: a dedicated connection
    with ``_make_callback`` over the backend's registries, feeding the
    subscriber ``subscribe_wake`` registers. A payload assertion here is
    what a worker's dispatch loop observes, not just what PG delivered.
    """
    schema = app.deps.settings.schema_name
    conn = await asyncpg.connect(str(app.deps.settings.pg_dsn))
    try:
        await conn.add_listener(wake_channel(schema), _make_callback(app.backend))  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type.
        async with app.backend.subscribe_wake(queues=queues) as signal:
            assert isinstance(signal, QueueWakeSignal)
            yield signal
    finally:
        await conn.close()


async def test_a_pool_enqueue_wakes_listeners_exactly_once(clean_jobs_app: JobsApp) -> None:
    async with _listener(clean_jobs_app) as listener:
        await clean_jobs_app.backend.enqueue(make_enqueue_args())
        assert await listener.settled() == 1


async def test_an_enqueue_on_a_bare_caller_connection_wakes_exactly_once(
    clean_jobs_app: JobsApp,
) -> None:
    """No transaction to coalesce into: only the trigger's delivery is sent."""
    async with _listener(clean_jobs_app) as listener:
        pool = clean_jobs_app.backend._worker_pool  # pyright: ignore[reportPrivateUsage]  # Why: the bare-connection path is reached only through a caller-supplied conn.
        async with pool.acquire() as conn:  # pyright: ignore[reportUnknownVariableType]  # Why: asyncpg stubs yield PoolConnectionProxy | Unknown
            assert not conn.is_in_transaction()
            await clean_jobs_app.backend.enqueue_with_conn(conn, make_enqueue_args())
        assert await listener.settled() == 1


async def test_a_future_dated_enqueue_wakes_nobody(clean_jobs_app: JobsApp) -> None:
    """A row that lands as ``scheduled`` is not dispatchable; waking every
    worker for it is the thundering herd the trigger's WHEN clause exists
    to prevent."""
    async with _listener(clean_jobs_app) as listener:
        later = clean_jobs_app.backend._clock.now() + timedelta(hours=1)  # pyright: ignore[reportPrivateUsage]  # Why: the backend's own clock keeps the stamp in the store's domain.
        row = await clean_jobs_app.backend.enqueue(make_enqueue_args(scheduled_at=later))
        assert row.status == "scheduled"
        assert await listener.settled() == 0


async def test_a_batch_enqueue_wakes_listeners_exactly_once(clean_jobs_app: JobsApp) -> None:
    async with _listener(clean_jobs_app) as listener:
        await clean_jobs_app.backend.enqueue_batch([make_enqueue_args() for _ in range(5)])
        assert await listener.settled() == 1


async def test_a_copy_enqueue_wakes_listeners_exactly_once(clean_jobs_app: JobsApp) -> None:
    async with _listener(clean_jobs_app) as listener:
        await clean_jobs_app.backend.enqueue_batch_fast([make_enqueue_args() for _ in range(5)])
        assert await listener.settled() == 1


async def test_a_future_dated_copy_batch_wakes_nobody(clean_jobs_app: JobsApp) -> None:
    """The COPY tier decides status in its fixup UPDATE, after the rows
    are in: every row lands ``scheduled`` so the INSERT trigger stays
    silent, and the fixup wakes only the queues of rows it flipped to
    ``pending``. An all-future batch flipped none, so it wakes nobody - the
    herd the trigger's gate exists to prevent would otherwise come from the
    fixup."""
    async with _listener(clean_jobs_app) as listener:
        later = clean_jobs_app.backend._clock.now() + timedelta(hours=1)  # pyright: ignore[reportPrivateUsage]  # Why: the backend's own clock keeps the stamp in the store's domain.
        await clean_jobs_app.backend.enqueue_batch_fast(
            [make_enqueue_args(scheduled_at=later) for _ in range(5)]
        )
        assert await listener.settled() == 0


async def test_a_mixed_copy_batch_wakes_listeners_exactly_once(clean_jobs_app: JobsApp) -> None:
    async with _listener(clean_jobs_app) as listener:
        later = clean_jobs_app.backend._clock.now() + timedelta(hours=1)  # pyright: ignore[reportPrivateUsage]  # Why: the backend's own clock keeps the stamp in the store's domain.
        await clean_jobs_app.backend.enqueue_batch_fast(
            [make_enqueue_args(scheduled_at=later) for _ in range(3)]
            + [make_enqueue_args() for _ in range(2)]
        )
        assert await listener.settled() == 1


async def test_a_copy_batch_on_a_bare_caller_connection_wakes_exactly_once(
    clean_jobs_app: JobsApp,
) -> None:
    async with _listener(clean_jobs_app) as listener:
        pool = clean_jobs_app.backend._worker_pool  # pyright: ignore[reportPrivateUsage]  # Why: the bare-connection path is reached only through a caller-supplied conn.
        async with pool.acquire() as conn:  # pyright: ignore[reportUnknownVariableType]  # Why: asyncpg stubs yield PoolConnectionProxy | Unknown
            assert not conn.is_in_transaction()
            await clean_jobs_app.backend.enqueue_batch_fast(
                [make_enqueue_args() for _ in range(5)], connection=conn
            )
        assert await listener.settled() == 1


async def test_a_multi_queue_copy_batch_notifies_each_pending_queue_once(
    clean_jobs_app: JobsApp,
) -> None:
    """A batch spanning queues wakes each queue that received runnable work
    once, and the queue of a future-dated row not at all."""
    async with _listener(clean_jobs_app) as listener:
        later = clean_jobs_app.backend._clock.now() + timedelta(hours=1)  # pyright: ignore[reportPrivateUsage]  # Why: the backend's own clock keeps the stamp in the store's domain.
        await clean_jobs_app.backend.enqueue_batch_fast(
            [make_enqueue_args(queue="queue_a") for _ in range(3)]
            + [make_enqueue_args(queue="queue_b") for _ in range(2)]
            + [make_enqueue_args(queue="queue_future", scheduled_at=later) for _ in range(2)]
        )
        await listener.settled()
        assert Counter(listener.payloads) == Counter({"queue_a": 1, "queue_b": 1}), (
            f"one wake per distinct pending queue; got {listener.payloads!r}"
        )


@pytest.mark.parametrize("enqueue_kind", ["scalar", "batch"])
async def test_an_insert_with_mismatched_override_wakes_the_override_queue(
    clean_jobs_app: JobsApp, enqueue_kind: str
) -> None:
    """Scalar and unnest inserts wake the durable target, not the placement label."""
    async with _listener(clean_jobs_app) as listener:
        args = make_enqueue_args(queue="origin_q", queue_override="override_q")
        if enqueue_kind == "scalar":
            await clean_jobs_app.backend.enqueue(args)
        else:
            await clean_jobs_app.backend.enqueue_batch([args])
        await listener.settled()
        assert Counter(listener.payloads) == Counter({"override_q": 1}), (
            f"{enqueue_kind} insert woke the wrong route: {listener.payloads!r}"
        )


async def test_a_copy_batch_with_mismatched_override_wakes_the_override_queue(
    clean_jobs_app: JobsApp,
) -> None:
    """A COPY batch row carrying a queue_override different from its placement
    queue must wake listeners on the effective routing queue (queue_override)."""
    async with _listener(clean_jobs_app) as listener:
        await clean_jobs_app.backend.enqueue_batch_fast(
            [make_enqueue_args(queue="origin_q", queue_override="override_q")]
        )
        await listener.settled()
        assert Counter(listener.payloads) == Counter({"override_q": 1}), (
            f"expected wake on effective route 'override_q'; got {listener.payloads!r}"
        )


async def test_a_copy_batch_wakes_only_the_subscriber_serving_its_queue(
    clean_jobs_app: JobsApp,
) -> None:
    """Queue A's COPY batch must not wake a queue-B-only subscriber.

    The fixup used to publish an empty payload, which the wake filter reads
    as "wake everyone": a single-queue import then cost every worker in the
    fleet a claim round.
    """
    async with (
        _wake_subscriber(clean_jobs_app, ["queue_a"]) as queue_a,
        _wake_subscriber(clean_jobs_app, ["queue_b"]) as queue_b,
    ):
        await clean_jobs_app.backend.enqueue_batch_fast(
            [make_enqueue_args(queue="queue_a") for _ in range(5)]
        )
        await wait_for(queue_a, description="queue_a subscriber's wake")
        assert queue_a.consume() == (False, frozenset({"queue_a"}))
        # A queue_b delivery would land inside the settle window.
        await asyncio.sleep(_SETTLE)
        assert not queue_b.is_set(), "queue B was woken by queue A's COPY batch"


async def test_creating_a_workflow_wakes_only_the_queues_of_ready_steps(
    clean_jobs_app: JobsApp, wf_pool: asyncpg.Pool
) -> None:
    """A graph create wakes the queues of the steps claimable on arrival.

    The run's ``__flow__`` root (queue ``default``) is a state container, and
    the join (queue ``blocked_only``) is born with ``deps_pending = 2``; no
    worker can claim either on insert. Only the two dependency-free steps may
    wake, once per distinct queue.
    """
    from taskq.workflows import FlowRunner, Promise, StepContext, WorkflowApp, build, step

    app = WorkflowApp()

    async def body(ctx: StepContext, value: str) -> str:
        return value

    async def join(ctx: StepContext, left: str, right: str) -> str:
        return left + right

    @app.workflow("notify_filter_flow")
    def notify_filter_flow() -> Promise[object]:
        ready_a = step(body, "a", key="ready_a", queue="ready_a")
        ready_b = step(body, "b", key="ready_b", queue="ready_b")
        return build(step(join, ready_a, ready_b, key="blocked", queue="blocked_only"))

    async with _listener(clean_jobs_app) as listener:
        runner = FlowRunner(
            app.get("notify_filter_flow"),
            wf_pool,
            clean_jobs_app.deps.settings.schema_name,
        )
        await runner.create_flow()
        await listener.settled()
        assert Counter(listener.payloads) == Counter({"ready_a": 1, "ready_b": 1}), (
            "only queues with a step claimable on arrival may wake: the __flow__ "
            f"root (queue 'default') and the blocked join (queue 'blocked_only') "
            f"are not claimable; got {listener.payloads!r}"
        )
