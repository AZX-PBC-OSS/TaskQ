"""Assembled root-tree progress streaming over real PostgreSQL and Redis.

Every individual slice of root-tree streaming has its own suite: enqueue
lineage stamping, the single-pipeline tree publisher, the indexed descendant
liveness read, the Python client transport, and the FastAPI SSE bridge. This
module pins the seam *between* them. One migrated schema, one real ``TaskQ``
client enqueueing through the public API, one real ``WorkerDeps`` claim and
consumer path executing real actors, and real Redis pub/sub carrying the
events back out through the three production entry points.

What that buys: a tree is only observable end to end if the worker stamps the
same lineage the stream filters on, publishes to the channel the stream
subscribes to, writes the status the liveness read looks for, and terminates
on that read rather than on the root's own terminal event. A break at any
link still leaves every slice's unit tests green, so the failure this module
exists for is exactly the one a self-assembled graph cannot see.

The actors fan out through ``ctx.jobs`` (the real sub-job enqueuer), the
worker is driven through ``Backend.dispatch_batch`` plus ``consume_one_job``
(the production claim and consumer bodies), and every order-sensitive step is
released by an ``asyncio.Event`` the test sets from an observed stream frame,
row, or subscriber registration - never a wall-clock sleep.

Test plan
---------
Root fans out to a child that fans out to a leaf. Both Python entry points
        (``JobHandle.progress_stream`` and ``TaskQ.progress_stream``) stay
        subscribed while the root finishes first, deliver progress and
        terminal events for all three levels, and end only once the leaf is
        terminal.
The same tree over ``GET .../progress/stream?include_children=true`` through
        ``httpx.AsyncClient`` delivers every level and closes with ``done``
        after the descendants, never at root completion.
Two root trees run concurrently on one worker/PostgreSQL/Redis; each stream
        sees only its own tree, and a caller-forged ``metadata["root_job_id"]``
        pointing at the other root is stripped before the row is written.
The SSE route's ``authorize_job`` gate refuses a stream at connect time and
        ends a live stream when authorization is revoked while a descendant is
        still producing events.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import httpx
import pytest
import pytest_asyncio

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

from fastapi import FastAPI, Request
from pydantic import BaseModel

from taskq._ids import canonical_job_id
from taskq.actor import ActorRef, actor
from taskq.backend._protocol import JobRow
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.client import JobHandle, TaskQ
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.constants import ROOT_JOB_ID_METADATA_KEY, progress_channel, progress_root_channel
from taskq.context import JobContext
from taskq.progress import ProgressEvent
from taskq.testing.assertions import wait_for, wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import seed_actors
from taskq.testing.settings import make_integration_settings
from taskq.web.progress import create_router
from taskq.worker._consumer import consume_one_job
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.run import register_worker
from tests._sse_asgi import parse_sse_frames, settled_sse_shutdown_watcher

pytestmark = [pytest.mark.integration, pytest.mark.redis, pytest.mark.fastapi]

_QUEUE = "default"
_LOCK_LEASE = timedelta(seconds=30)
#: Every bounded wait below is a failure bound for a wedged dependency, not a
#: synchronisation delay: the steps themselves are released by events.
_ACTOR_HOLD_TIMEOUT_SECS = 60.0
_CLAIM_TIMEOUT_SECS = 30.0
_SUBSCRIBE_TIMEOUT_SECS = 15.0
_OBSERVATION_TIMEOUT_SECS = 30.0
_STREAM_TIMEOUT_SECS = 60.0

_ROOT_ACTOR = "assembled_progress_root"
_CHILD_ACTOR = "assembled_progress_child"
_LEAF_ACTOR = "assembled_progress_leaf"
_REVOCABLE_CHILD_ACTOR = "assembled_progress_revocable_child"


class _TreePayload(BaseModel):
    """Payload carrying a fan-out level's marker and the gates it waits on."""

    marker: str
    release: str | None = None
    child_release: str | None = None
    grandchild: bool = False
    grandchild_release: str | None = None
    revocable_child: bool = False


@dataclass
class _TreeSignals:
    """Coordination between the test body and the actor bodies it drives.

    The consumers run in this process, so the actors hold at named gates the
    test sets after observing the event it needs, and record the lineage the
    production context handed them. Both sides are plain ``asyncio`` objects;
    nothing here is used by production code.
    """

    gates: dict[str, asyncio.Event] = field(default_factory=dict)
    jobs: dict[str, UUID] = field(default_factory=dict)
    parents: dict[str, UUID | None] = field(default_factory=dict)
    roots: dict[str, UUID | None] = field(default_factory=dict)

    def gate(self, name: str) -> asyncio.Event:
        return self.gates.setdefault(name, asyncio.Event())

    async def hold(self, name: str | None) -> None:
        if name is None:
            return
        async with asyncio.timeout(_ACTOR_HOLD_TIMEOUT_SECS):
            await self.gate(name).wait()

    def record(self, level: str, ctx: JobContext[Any]) -> None:
        self.jobs[level] = ctx.job_id
        self.parents[level] = ctx.parent_id
        self.roots[level] = ctx.root_job_id


_signals = _TreeSignals()


@pytest.fixture(autouse=True)
def _fresh_signals() -> None:
    """Give every test its own gates and recorded lineage."""
    global _signals
    _signals = _TreeSignals()


def _level(role: str, payload: _TreePayload) -> str:
    return f"{role}:{payload.marker}"


@actor(name=_ROOT_ACTOR, queue=_QUEUE)
async def fan_out_root(payload: _TreePayload, ctx: JobContext[_TreePayload]) -> None:
    """Report progress, optionally hold, then enqueue exactly one child."""
    _signals.record(_level("root", payload), ctx)
    await ctx.progress(step=1, detail=f"{payload.marker}:root")
    await _signals.hold(payload.release)
    if payload.revocable_child:
        await ctx.jobs.enqueue(report_through_revocation, payload)
        return
    await ctx.jobs.enqueue(
        fan_out_child,
        _TreePayload(
            marker=payload.marker,
            release=payload.child_release,
            grandchild=payload.grandchild,
            grandchild_release=payload.grandchild_release,
        ),
    )


@actor(name=_CHILD_ACTOR, queue=_QUEUE)
async def fan_out_child(payload: _TreePayload, ctx: JobContext[_TreePayload]) -> None:
    """Report progress, optionally hold, then enqueue a leaf when asked."""
    _signals.record(_level("child", payload), ctx)
    await ctx.progress(step=1, detail=f"{payload.marker}:child")
    await _signals.hold(payload.release)
    if payload.grandchild:
        await ctx.jobs.enqueue(
            fan_out_leaf,
            _TreePayload(marker=payload.marker, release=payload.grandchild_release),
        )


@actor(name=_LEAF_ACTOR, queue=_QUEUE)
async def fan_out_leaf(payload: _TreePayload, ctx: JobContext[_TreePayload]) -> None:
    """The deepest level: report progress and finish."""
    _signals.record(_level("leaf", payload), ctx)
    await ctx.progress(step=1, detail=f"{payload.marker}:leaf")
    await _signals.hold(payload.release)


@actor(name=_REVOCABLE_CHILD_ACTOR, queue=_QUEUE)
async def report_through_revocation(payload: _TreePayload, ctx: JobContext[_TreePayload]) -> None:
    """Keep producing across a stream revocation, then report again.

    The second progress call happens only after the test has observed the
    stream close, so a delivered ``after-revocation`` frame would mean the
    revoked stream kept serving.
    """
    _signals.record(_level("child", payload), ctx)
    await ctx.progress(step=1, detail=f"{payload.marker}:child")
    _signals.gate("child-published").set()
    await _signals.hold("stream-closed")
    await ctx.progress(step=2, detail=f"{payload.marker}:after-revocation")


_ACTOR_REFS: dict[str, ActorRef[Any, Any]] = {
    ref.name: ref for ref in (fan_out_root, fan_out_child, fan_out_leaf, report_through_revocation)
}
_TREE_ACTORS = tuple(_ACTOR_REFS)


@dataclass
class _TreeRuntime:
    """The real worker, backend, and client one test drives."""

    deps: WorkerDeps
    backend: PostgresBackend
    client: TaskQ
    schema: str

    @property
    def redis(self) -> Any:
        """The client's live Redis connection (the suite's broker client)."""
        return self.client.redis_client


@pytest_asyncio.fixture
async def tree_runtime(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    private_redis_url: str,
) -> AsyncIterator[_TreeRuntime]:
    """One Redis-connected worker composition and client on the module schema.

    ``clean_pg_conn`` supplies this test's blank slate (``reset_schema``): a
    test that leaves a job pending must not hand the next test's dispatcher an
    unclaimed row from a different tree.
    """
    settings = make_integration_settings(
        module_pg_schema.pg_dsn,
        schema_name=module_pg_schema.schema_name,
        redis_url=private_redis_url,
        progress_coalesce_interval="0.1",
    )
    stack = AsyncExitStack()
    deps = await stack.enter_async_context(open_worker_deps(settings))
    backend = PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=0.5),
        cleanup_grace_period=timedelta(seconds=0.5),
    )
    client = TaskQ(
        dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
        redis_url=private_redis_url,
    )
    try:
        await client.open()
        await seed_actors(clean_pg_conn, module_pg_schema.schema_name, actors=_TREE_ACTORS)
        yield _TreeRuntime(
            deps=deps,
            backend=backend,
            client=client,
            schema=module_pg_schema.schema_name,
        )
    finally:
        await client.close()
        await stack.aclose()


async def _subscriber_count(redis_client: Any, channel: str) -> int:
    result = await redis_client.execute_command("PUBSUB", "NUMSUB", channel)
    return int(result[1]) if isinstance(result, (list, tuple)) else int(result)


async def _wait_for_subscribers(
    redis_client: Any,
    channels: tuple[str, ...],
    expected: int,
    *,
    description: str,
) -> None:
    """Wait until every channel has at least *expected* pub/sub subscribers.

    The subscription is established inside each consumer's generator, which
    exposes no event for it; Redis itself is the registration observable, so
    the drivers below cannot start before the stream is listening.
    """

    async def _all_listening() -> bool:
        counts = await asyncio.gather(
            *(_subscriber_count(redis_client, channel) for channel in channels)
        )
        return all(count >= expected for count in counts)

    await wait_for_condition(
        _all_listening,
        description=description,
        timeout=_SUBSCRIBE_TIMEOUT_SECS,
        poll_interval=0.02,
    )


async def _claim_next_job(backend: PostgresBackend, worker_id: UUID) -> JobRow:
    """Claim the next pending job through the production dispatch statement."""
    rows: list[JobRow] = []
    async with asyncio.timeout(_CLAIM_TIMEOUT_SECS):
        while not rows:
            rows = await backend.dispatch_batch(worker_id, [_QUEUE], 1, _LOCK_LEASE)
            if not rows:
                # The production dispatch loop polls an empty queue too; here
                # the row is normally already committed by the parent's
                # sub-enqueue, so this only covers claim/visibility timing.
                await asyncio.sleep(0.01)
    return rows[0]


async def _consume_one(runtime: _TreeRuntime, job: JobRow, worker_id: UUID) -> None:
    """Execute one claimed job through the production consumer path."""
    ref = _ACTOR_REFS[job.actor]
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=runtime.deps.worker_pool,
        backend=runtime.backend,
    )

    async def _run(_row: JobRow, ctx: JobContext[BaseModel]) -> object:
        return await ref(ctx.payload, ctx)

    outcome = await consume_one_job(
        runtime.backend,
        job,
        worker_id,
        deps=runtime.deps,
        run_actor=_run,
        actor_config=ref.config,
        payload_type=ref.payload_type,
        clock=SystemClock(),
        enqueuer=enqueuer,
    )
    assert outcome == "succeeded", f"{job.actor} ({job.id}) ended {outcome!r}"


async def _drive_jobs(runtime: _TreeRuntime, worker_id: UUID, expected: int) -> None:
    """Claim and execute exactly *expected* jobs, as a worker slot would."""
    for _ in range(expected):
        job = await _claim_next_job(runtime.backend, worker_id)
        await _consume_one(runtime, job, worker_id)


async def _collect_stream(
    stream: AsyncIterator[ProgressEvent],
    sink: list[ProgressEvent],
) -> None:
    """Drain one progress stream to its own termination, recording every event."""
    async with asyncio.timeout(_STREAM_TIMEOUT_SECS), contextlib.aclosing(stream) as feed:
        async for event in feed:
            sink.append(event)


def _saw(events: list[ProgressEvent], predicate: Callable[[ProgressEvent], bool]) -> bool:
    return any(predicate(event) for event in events)


async def _await_on_both_streams(
    first: list[ProgressEvent],
    second: list[ProgressEvent],
    predicate: Callable[[ProgressEvent], bool],
    *,
    description: str,
) -> None:
    await wait_for_condition(
        lambda: _saw(first, predicate) and _saw(second, predicate),
        description=f"{description} on both progress streams",
        timeout=_OBSERVATION_TIMEOUT_SECS,
        poll_interval=0.01,
    )


async def _await_recorded(level: str, *, description: str) -> UUID:
    """Wait until the actor for *level* has recorded the job it is running."""
    await wait_for_condition(
        lambda: level in _signals.jobs,
        description=description,
        timeout=_OBSERVATION_TIMEOUT_SECS,
    )
    return _signals.jobs[level]


def _terminal_job_ids(events: list[ProgressEvent]) -> set[UUID]:
    return {event.job_id for event in events if event.terminal}


def _events_from(events: list[ProgressEvent], job_id: UUID) -> list[ProgressEvent]:
    return [event for event in events if event.job_id == job_id]


async def _enqueue_root(
    runtime: _TreeRuntime, payload: _TreePayload, **enqueue_kwargs: Any
) -> JobHandle[None]:
    return await runtime.client.enqueue(fan_out_root, payload, **enqueue_kwargs)


async def _root_is_terminal(runtime: _TreeRuntime, root_id: UUID) -> bool:
    row = await runtime.backend.get(root_id)
    return row is not None and row.status in TERMINAL_STATUSES


# ── Python client entry points ────────────────────────────────────────────


async def test_python_client_tree_streams_every_level_past_root_completion(
    tree_runtime: _TreeRuntime,
) -> None:
    """Handle and facade streams span the tree and end only when it rests.

    The root finishes before its child or grandchild starts: the child is
    only released once both streams have already delivered the root's
    terminal frame, and the assertions confirm neither stream had ended at
    that point. Both streams then carry progress and terminal events for all
    three levels, with the root, child and leaf terminals in fan-out order.
    """
    root = await _enqueue_root(
        tree_runtime,
        _TreePayload(
            marker="alpha",
            release="root-progress-observed",
            child_release="child-progress-observed",
            grandchild=True,
            grandchild_release="leaf-progress-observed",
        ),
    )
    root_id: UUID = root.job_id
    channels = (
        progress_channel(tree_runtime.schema, root_id),
        progress_root_channel(tree_runtime.schema, root_id),
    )
    worker_id = await register_worker(tree_runtime.deps.dispatcher_pool, tree_runtime.deps.settings)
    handle_events: list[ProgressEvent] = []
    facade_events: list[ProgressEvent] = []

    async with asyncio.TaskGroup() as group:
        handle_stream = group.create_task(
            _collect_stream(root.progress_stream(include_children=True), handle_events)
        )
        facade_stream = group.create_task(
            _collect_stream(
                tree_runtime.client.progress_stream(root_id, include_children=True),
                facade_events,
            )
        )
        await _wait_for_subscribers(
            tree_runtime.redis,
            channels,
            2,
            description="both Python tree streams subscribed to both channels",
        )
        driver = group.create_task(_drive_jobs(tree_runtime, worker_id, expected=3))

        await _await_on_both_streams(
            handle_events,
            facade_events,
            lambda event: event.job_id == root_id and event.kind == "progress",
            description="root progress",
        )
        _signals.gate("root-progress-observed").set()

        await _await_on_both_streams(
            handle_events,
            facade_events,
            lambda event: event.job_id == root_id and event.terminal,
            description="root terminal transition",
        )
        # The root has finished; the tree has not. Both streams must still be
        # open here, or the descendants' frames below are unreachable.
        assert not handle_stream.done(), "handle stream closed at root completion"
        assert not facade_stream.done(), "facade stream closed at root completion"

        child_id = await _await_recorded("child:alpha", description="child job started")
        await _await_on_both_streams(
            handle_events,
            facade_events,
            lambda event: event.job_id == child_id and event.kind == "progress",
            description="child progress",
        )
        _signals.gate("child-progress-observed").set()

        leaf_id = await _await_recorded("leaf:alpha", description="leaf job started")
        await _await_on_both_streams(
            handle_events,
            facade_events,
            lambda event: event.job_id == leaf_id and event.kind == "progress",
            description="leaf progress",
        )
        _signals.gate("leaf-progress-observed").set()

        await driver

    for events, name in ((handle_events, "handle"), (facade_events, "facade")):
        assert _terminal_job_ids(events) >= {root_id, child_id, leaf_id}, (
            f"{name} stream missed a level's terminal event: {sorted(map(str, _terminal_job_ids(events)))}"
        )
        terminal_order = [event.job_id for event in events if event.terminal]
        assert all(event.kind == "state_change" for event in events if event.terminal), (
            f"{name} stream labelled a terminal event as progress"
        )
        assert (
            terminal_order.index(root_id)
            < terminal_order.index(child_id)
            < terminal_order.index(leaf_id)
        ), f"{name} stream delivered terminals out of fan-out order: {terminal_order}"
        # A delivered terminal event for a descendant that the liveness read
        # reports at rest is the transport's own end condition.
        assert events[-1].job_id == leaf_id and events[-1].terminal, (
            f"{name} stream did not end on the leaf's terminal event"
        )

    # The lineage the producer context carried is the lineage the streams
    # filter on: roots have no ancestor, descendants name the root and parent.
    assert _signals.roots["root:alpha"] is None
    assert _signals.parents["child:alpha"] == root_id
    assert _signals.roots["child:alpha"] == root_id
    assert _signals.parents["leaf:alpha"] == child_id
    assert _signals.roots["leaf:alpha"] == root_id
    for events in (handle_events, facade_events):
        for descendant in (child_id, leaf_id):
            assert all(
                event.root_job_id == root_id for event in _events_from(events, descendant)
            ), "a descendant event lost its root lineage on the wire"


# ── HTTP SSE entry point ──────────────────────────────────────────────────


def _make_app(
    runtime: _TreeRuntime,
    *,
    authorize_job: Any | None = None,
    sse_heartbeat_interval: timedelta = timedelta(seconds=0.1),
) -> FastAPI:
    """Mount the production progress router at its canonical prefix."""
    router = create_router(
        runtime.deps.worker_pool,
        runtime.redis,
        schema=runtime.schema,
        auth_dependency=_authenticate_request,
        session_verifier=_session_is_active,
        authorize_job=authorize_job,
        sse_heartbeat_interval=sse_heartbeat_interval,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")
    return app


async def _authenticate_request(request: Request) -> None:
    """A host auth dependency: the request is authenticated by the transport."""
    return None


async def _session_is_active(request: Request) -> bool:
    """A host session re-check: this suite's sessions never expire."""
    return True


async def _fetch_sse(app: FastAPI, path: str, *, overall_timeout: float = 60.0) -> httpx.Response:
    """Drive one SSE request through httpx over ASGI.

    ``ASGITransport`` buffers the response, so the call returns when the
    stream itself ends; the body then carries every frame the subscriber
    received before its end condition. The sse-starlette shutdown watcher the
    drive mints is settled under its public application-exit contract.
    """
    async with (
        asyncio.timeout(overall_timeout),
        settled_sse_shutdown_watcher(),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        return await client.get(path)


def _frame_job_id(frame: dict[str, str]) -> str | None:
    data = frame.get("data")
    if not data:
        return None
    payload = json.loads(data)
    return payload.get("job_id") if isinstance(payload, dict) else None


async def test_http_tree_stream_delivers_every_level_and_closes_with_done(
    tree_runtime: _TreeRuntime,
) -> None:
    """The SSE bridge carries the tree and closes only after the descendants.

    The root is held terminal before the child is released, so the stream is
    proven open across root completion: the in-flight request is still running
    at that point, and the body carries the descendants' own progress and
    terminal frames before ``done``. The root's terminal can reach this stream
    as a live ``ProgressEvent`` or as the authoritative root-row snapshot
    (opening or reconciliation) whose payload is ``progress_state`` and which
    therefore has no ``job_id``; both represent the root. Tree-mode frames
    carry no ``id:``, so a browser reconnect never presents a resume cursor the
    route refuses.
    """
    root = await _enqueue_root(
        tree_runtime,
        _TreePayload(marker="sse", grandchild=True, child_release="root-terminal"),
    )
    root_id: UUID = root.job_id
    app = _make_app(tree_runtime)
    worker_id = await register_worker(tree_runtime.deps.dispatcher_pool, tree_runtime.deps.settings)
    channels = (
        progress_channel(tree_runtime.schema, root_id),
        progress_root_channel(tree_runtime.schema, root_id),
    )

    async with asyncio.TaskGroup() as group:
        request = group.create_task(
            _fetch_sse(app, f"/jobs/api/job/{root_id}/progress/stream?include_children=true")
        )
        await _wait_for_subscribers(
            tree_runtime.redis, channels, 1, description="the SSE tree stream subscribed"
        )
        driver = group.create_task(_drive_jobs(tree_runtime, worker_id, expected=3))
        await wait_for_condition(
            lambda: _root_is_terminal(tree_runtime, root_id),
            description="the root row reached a terminal state",
            timeout=_OBSERVATION_TIMEOUT_SECS,
        )
        assert not request.done(), "the SSE stream closed at root completion"
        _signals.gate("root-terminal").set()
        await driver
        response = await request

    assert response.status_code == 200, response.text
    frames = parse_sse_frames(response.text.splitlines())
    events = [frame for frame in frames if "event" in frame]
    assert events, "the stream emitted no event frames"
    assert all("id" not in frame for frame in events), (
        f"tree-mode frames must carry no resume id: {events}"
    )
    kinds = [frame["event"] for frame in events]
    assert kinds[-1] == "done", f"stream did not close with done: {kinds}"
    # The opening frame is the root row's durable progress_state snapshot, not a
    # published ProgressEvent: it is the shape the poll-state endpoint returns.
    opening = json.loads(events[0]["data"])
    assert isinstance(opening, dict) and "kind" not in opening, (
        f"the opening frame must be the progress_state snapshot: {opening}"
    )

    child_id = _signals.jobs["child:sse"]
    leaf_id = _signals.jobs["leaf:sse"]
    delivered_ids = {
        job_id
        for frame in events
        if frame["event"] in ("progress", "terminal") and (job_id := _frame_job_id(frame))
    }
    # The root-row snapshot (opening or reconciliation) carries progress_state,
    # not a ProgressEvent, so a terminal one represents the root without a
    # job_id.
    if any(frame["event"] == "terminal" and _frame_job_id(frame) is None for frame in events):
        delivered_ids.add(str(root_id))
    assert {str(root_id), str(child_id), str(leaf_id)} <= delivered_ids, (
        f"a level never reached the SSE subscriber: {delivered_ids}"
    )
    terminal_positions: dict[str, int] = {}
    for position, frame in enumerate(events):
        if frame["event"] != "terminal":
            continue
        frame_job = _frame_job_id(frame)
        terminal_positions.setdefault(str(root_id) if frame_job is None else frame_job, position)
    assert {str(root_id), str(child_id), str(leaf_id)} <= set(terminal_positions), (
        f"a level never delivered a terminal frame: {terminal_positions}"
    )
    assert terminal_positions[str(child_id)] < terminal_positions[str(leaf_id)], (
        f"child terminal did not precede the leaf terminal: {terminal_positions}"
    )
    for descendant in (child_id, leaf_id):
        assert any(
            frame["event"] == "progress" and _frame_job_id(frame) == str(descendant)
            for frame in events
        ), f"descendant {descendant} delivered no progress frame"


# ── Concurrent roots and forged lineage ───────────────────────────────────


async def test_concurrent_trees_stay_isolated_and_forged_root_metadata_is_stripped(
    tree_runtime: _TreeRuntime,
) -> None:
    """Two live trees on one broker never cross streams, and forgery is refused.

    Both roots run at the same time: each records that it started and then
    holds on one shared gate, which the test only sets once both have arrived.
    The second root is enqueued with ``metadata={"root_job_id": <first root>}``
    by an untrusted caller; the enqueue boundary strips it, so the stored row
    carries no lineage and the victim stream never sees a foreign job. Each
    child's own real stamp is the contrast that proves the strip is what
    protected the tree, not a missing marker everywhere.
    """
    alpha_root = await _enqueue_root(
        tree_runtime,
        _TreePayload(marker="alpha", release="both-roots-running"),
    )
    alpha_id: UUID = alpha_root.job_id
    beta_root = await _enqueue_root(
        tree_runtime,
        _TreePayload(marker="beta", release="both-roots-running"),
        metadata={ROOT_JOB_ID_METADATA_KEY: str(alpha_id)},
    )
    beta_id: UUID = beta_root.job_id
    assert beta_id != alpha_id

    alpha_events: list[ProgressEvent] = []
    beta_events: list[ProgressEvent] = []
    alpha_worker = await register_worker(
        tree_runtime.deps.dispatcher_pool, tree_runtime.deps.settings
    )
    beta_worker = await register_worker(
        tree_runtime.deps.dispatcher_pool, tree_runtime.deps.settings
    )
    alpha_channels = (
        progress_channel(tree_runtime.schema, alpha_id),
        progress_root_channel(tree_runtime.schema, alpha_id),
    )
    beta_channels = (
        progress_channel(tree_runtime.schema, beta_id),
        progress_root_channel(tree_runtime.schema, beta_id),
    )

    async with asyncio.TaskGroup() as group:
        group.create_task(
            _collect_stream(
                tree_runtime.client.progress_stream(alpha_id, include_children=True),
                alpha_events,
            )
        )
        group.create_task(
            _collect_stream(
                tree_runtime.client.progress_stream(beta_id, include_children=True),
                beta_events,
            )
        )
        await _wait_for_subscribers(
            tree_runtime.redis, alpha_channels, 1, description="alpha tree stream subscribed"
        )
        await _wait_for_subscribers(
            tree_runtime.redis, beta_channels, 1, description="beta tree stream subscribed"
        )
        alpha_driver = group.create_task(_drive_jobs(tree_runtime, alpha_worker, expected=2))
        beta_driver = group.create_task(_drive_jobs(tree_runtime, beta_worker, expected=2))
        await wait_for_condition(
            lambda: "root:alpha" in _signals.jobs and "root:beta" in _signals.jobs,
            description="both roots executing concurrently",
            timeout=_OBSERVATION_TIMEOUT_SECS,
        )
        _signals.gate("both-roots-running").set()
        await alpha_driver
        await beta_driver

    alpha_child = _signals.jobs["child:alpha"]
    beta_child = _signals.jobs["child:beta"]

    # Producer side: the forged marker never reached storage; the library's
    # own stamp on each child did.
    stored_beta_root = await tree_runtime.backend.get(beta_id)
    assert stored_beta_root is not None
    assert ROOT_JOB_ID_METADATA_KEY not in stored_beta_root.metadata
    for root_id, child_id in ((alpha_id, alpha_child), (beta_id, beta_child)):
        stored_child = await tree_runtime.backend.get(child_id)
        assert stored_child is not None
        assert stored_child.metadata[ROOT_JOB_ID_METADATA_KEY] == str(root_id)
    assert _signals.roots["root:beta"] is None, "a forged root marker reached the running context"

    # Consumer side: each subscriber saw exactly its own tree's jobs.
    for events, root_id, child_id, other_root, other_child in (
        (alpha_events, alpha_id, alpha_child, beta_id, beta_child),
        (beta_events, beta_id, beta_child, alpha_id, alpha_child),
    ):
        seen = {event.job_id for event in events}
        assert {root_id, child_id} <= seen, f"own tree incomplete: {seen}"
        assert other_root not in seen and other_child not in seen, (
            f"cross-root events leaked into a tree stream: {seen}"
        )
        assert _terminal_job_ids(events) >= {root_id, child_id}
        assert all(event.root_job_id == root_id for event in _events_from(events, child_id)), (
            "a child event did not name its own root"
        )


# ── HTTP authorization gate ───────────────────────────────────────────────


@dataclass
class _RootTreeAuthorizer:
    """Authorize a tree by the ROOT its row belongs to.

    The stream is opened on the root, so the route only ever asks about that
    job; resolving its root and checking the principal's grant is the
    "authorizing the root transitively authorizes its descendants" contract.
    """

    backend: PostgresBackend
    granted_roots: set[UUID] = field(default_factory=set)
    revoked: asyncio.Event = field(default_factory=asyncio.Event)
    calls: list[UUID] = field(default_factory=list)
    denials: int = 0

    async def __call__(self, request: Request, job_id: UUID) -> bool:
        self.calls.append(job_id)
        if self.revoked.is_set():
            self.denials += 1
            return False
        row = await self.backend.get(job_id)
        root_id = (
            job_id
            if row is None
            else (canonical_job_id(row.metadata.get(ROOT_JOB_ID_METADATA_KEY)) or job_id)
        )
        if root_id not in self.granted_roots:
            self.denials += 1
            return False
        return True


async def test_http_tree_stream_refuses_at_connect_when_authorization_denies(
    tree_runtime: _TreeRuntime,
) -> None:
    """A denied caller gets no stream, no subscription, and no frames."""
    root = await _enqueue_root(tree_runtime, _TreePayload(marker="denied"))
    root_id: UUID = root.job_id
    authorizer = _RootTreeAuthorizer(backend=tree_runtime.backend)
    app = _make_app(tree_runtime, authorize_job=authorizer)

    response = await _fetch_sse(
        app, f"/jobs/api/job/{root_id}/progress/stream?include_children=true"
    )

    assert response.status_code == 403, response.text
    assert authorizer.calls == [root_id], "the route must authorize the root path job"
    assert authorizer.denials == 1
    assert "event:" not in response.text, "a denied stream must not emit SSE frames"
    for channel in (
        progress_channel(tree_runtime.schema, root_id),
        progress_root_channel(tree_runtime.schema, root_id),
    ):
        assert await _subscriber_count(tree_runtime.redis, channel) == 0


async def test_http_tree_stream_ends_when_authorization_is_revoked_mid_tree(
    tree_runtime: _TreeRuntime,
) -> None:
    """Revocation closes a live tree stream while a descendant is producing.

    The child reports progress and then holds; the test revokes the root
    grant after that real descendant traffic, and the next heartbeat re-check
    ends the stream without ``done``. The child is still running when the
    response completes, and the progress it publishes afterwards never
    reaches the revoked subscriber.
    """
    root = await _enqueue_root(
        tree_runtime,
        _TreePayload(marker="revoked", revocable_child=True),
    )
    root_id: UUID = root.job_id
    authorizer = _RootTreeAuthorizer(backend=tree_runtime.backend)
    authorizer.granted_roots.add(root_id)
    app = _make_app(tree_runtime, authorize_job=authorizer)
    worker_id = await register_worker(tree_runtime.deps.dispatcher_pool, tree_runtime.deps.settings)

    async with asyncio.TaskGroup() as group:
        request = group.create_task(
            _fetch_sse(app, f"/jobs/api/job/{root_id}/progress/stream?include_children=true")
        )
        await _wait_for_subscribers(
            tree_runtime.redis,
            (
                progress_channel(tree_runtime.schema, root_id),
                progress_root_channel(tree_runtime.schema, root_id),
            ),
            1,
            description="the SSE tree stream subscribed before the tree starts",
        )
        driver = group.create_task(_drive_jobs(tree_runtime, worker_id, expected=2))
        await wait_for(
            _signals.gate("child-published"),
            description="descendant progress published before revocation",
            timeout=_OBSERVATION_TIMEOUT_SECS,
        )
        authorizer.revoked.set()
        response = await request

        child = await tree_runtime.backend.get(_signals.jobs["child:revoked"])
        assert child is not None
        assert child.status == "running", (
            f"the stream ended after the descendant finished, not mid-tree: {child.status}"
        )

        _signals.gate("stream-closed").set()
        await driver

    assert response.status_code == 200, response.text
    frames = parse_sse_frames(response.text.splitlines())
    events = [frame for frame in frames if "event" in frame]
    kinds = [frame["event"] for frame in events]
    assert "done" not in kinds, f"a revoked stream must not signal a complete tree: {kinds}"
    assert any(
        frame["event"] == "terminal" and _frame_job_id(frame) in (str(root_id), None)
        for frame in events
    ), f"the stream ended before observing the root terminal frame: {kinds}"
    assert all("after-revocation" not in (frame.get("data") or "") for frame in events), (
        "the revoked stream delivered a frame published after it closed"
    )
    assert authorizer.denials >= 1
    assert len(authorizer.calls) >= 2, "no mid-stream authorization re-check ran"
    assert set(authorizer.calls) == {root_id}, (
        f"the route authorized a descendant directly instead of the root: {authorizer.calls}"
    )
