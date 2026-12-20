"""Behavioural tests for the opt-in root-tree SSE progress stream.

No containers: the production route and generator run unmodified against a
stub PostgreSQL pool (the root row plus the authoritative descendant-liveness
statement) and a scripted Redis pub/sub. Assertions are on what a client
observes - the SSE frames received, the published bytes forwarded verbatim, the
shared admission rules, and the broker/slot hand-back on every exit.
"""

import asyncio
import contextlib
import functools
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

import structlog.testing
from fastapi import APIRouter, FastAPI, HTTPException
from fastapi.routing import APIRoute
from sse_starlette.event import ServerSentEvent
from starlette.requests import Request

import taskq.web._stream_broker as broker_mod
import taskq.web.progress as progress_mod
from taskq.constants import progress_channel, progress_root_channel
from taskq.progress._events import ProgressEvent
from taskq.progress._tree import MAX_DRAINED_TREE_FRAMES, MAX_TRACKED_TREE_JOBS
from taskq.web._sse_limit import ManagedEventSourceResponse
from taskq.web.progress import AdminPoolUnavailableError, create_router
from tests._sse_asgi import parse_sse_frames, settled_sse_shutdown_watcher
from tests.web_progress.conftest import (
    ClientDouble,
    LiveResource,
    ScriptedGenerations,
    asgi_client,
    redis_connection_error,
)

pytestmark = [pytest.mark.fastapi]

_STREAM_SCHEMA = "taskq"
_HEARTBEAT = timedelta(milliseconds=10)
_ROOT = UUID("11111111-1111-1111-1111-111111111111")
_CHILD = UUID("22222222-2222-2222-2222-222222222222")
_GRANDCHILD = UUID("33333333-3333-3333-3333-333333333333")
_OTHER_ROOT = UUID("99999999-9999-9999-9999-999999999999")
_FOREIGN_JOB = UUID("88888888-8888-8888-8888-888888888888")


# ── Stub PostgreSQL ───────────────────────────────────────────────────────


class _NullTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *exc: object) -> None:
        return None


class _TreeCheckout:
    def __init__(self, pool: "_TreePool") -> None:
        self._pool = pool

    async def __aenter__(self) -> "_TreeConn":
        return _TreeConn(self._pool)

    async def __aexit__(self, *exc: object) -> None:
        return None


class _TreeConn:
    def __init__(self, pool: "_TreePool") -> None:
        self._pool = pool

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        self._pool.log.append(("fetchrow", args[0] if args else None))
        if self._pool.on_fetchrow is not None:
            self._pool.on_fetchrow()
        if self._pool.snapshot_gate is not None:
            await self._pool.snapshot_gate.wait()
        job_id = args[0]
        return self._pool.rows.get(job_id) if isinstance(job_id, UUID) else None

    def transaction(self, *, readonly: bool = False) -> _NullTransaction:
        assert readonly is True, "the descendant-liveness read must run READ ONLY"
        return _NullTransaction()

    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"

    async def fetchval(self, query: str, *args: object) -> int | None:
        self._pool.log.append(("fetchval", args[0] if args else None))
        self._pool.liveness_reads += 1
        if self._pool.liveness_error is not None:
            raise self._pool.liveness_error
        answers = self._pool.active_descendants
        active = answers.pop(0) if answers else False
        return 1 if active else None


class _TreePool:
    """A stub asyncpg pool for the root row and the liveness statement.

    ``active_descendants`` is the queue of answers successive
    ``has_active_descendants`` reads receive (default: no live descendant).
    ``acquire_error`` makes the next checkout fail - the shape an unreachable
    primary takes during a reconciliation tick. ``on_fetchrow`` runs inside
    every root read, the seam a rotation test uses to retire the pool between
    the root read and the liveness read that follows it.
    """

    def __init__(
        self,
        rows: dict[UUID, dict[str, Any]],
        *,
        log: list[tuple[str, object]] | None = None,
    ) -> None:
        self.rows = rows
        self.active_descendants: list[bool] = []
        self.acquire_error: Exception | None = None
        self.liveness_error: Exception | None = None
        self.log: list[tuple[str, object]] = [] if log is None else log
        self.liveness_reads = 0
        self.snapshot_gate: asyncio.Event | None = None
        self.on_fetchrow: Callable[[], None] | None = None

    def acquire(self, *, timeout: float | None = None) -> _TreeCheckout:
        if self.acquire_error is not None:
            raise self.acquire_error
        return _TreeCheckout(self)


# ── Stub Redis ────────────────────────────────────────────────────────────


class _ScriptedPubSub:
    """Scripted pub/sub: each read returns the next item, or ``None`` (a tick).

    An item may be a callable, which runs first - the seam tests use to mutate
    the database between reads without sleeping.
    """

    def __init__(
        self,
        messages: list[Any],
        *,
        log: list[tuple[str, object]] | None = None,
    ) -> None:
        self._messages = list(messages)
        self._pos = 0
        self._log = log
        self.subscribed: list[str] = []
        self.unsubscribed: list[str] = []
        self.closed = False
        self.blocking_reads = 0
        self.drain_reads = 0

    async def subscribe(self, *channels: str) -> None:
        if self._log is not None:
            self._log.append(("subscribe", channels))
        self.subscribed.extend(channels)

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message's signature.
    ) -> Any:
        if timeout > 0:
            self.blocking_reads += 1
        else:
            self.drain_reads += 1
        if self._pos >= len(self._messages):
            return None
        item = self._messages[self._pos]
        self._pos += 1
        return item() if callable(item) else item

    async def unsubscribe(self, *channels: str) -> None:
        self.unsubscribed.extend(channels)

    async def aclose(self) -> None:
        self.closed = True


class _StubRedis:
    def __init__(self, pubsub: _ScriptedPubSub) -> None:
        self._pubsub = pubsub
        self.pubsubs: list[_ScriptedPubSub] = []

    def pubsub(self) -> _ScriptedPubSub:
        self.pubsubs.append(self._pubsub)
        return self._pubsub


class _FreshPubSubRedis:
    """A Redis stub minting a fresh pub/sub per stream, for repeated-open tests."""

    def __init__(self) -> None:
        self.created: list[_ScriptedPubSub] = []

    def pubsub(self) -> _ScriptedPubSub:
        pubsub = _ScriptedPubSub([])
        self.created.append(pubsub)
        return pubsub


# ── Wire and row fixtures ─────────────────────────────────────────────────


def _row(
    *,
    status: str = "running",
    seq: int = 0,
    progress_state: dict[str, Any] | None = None,
    parent_id: UUID | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "status": status,
        "progress_seq": seq,
        "progress_state": {"step": 1} if progress_state is None else progress_state,
        "parent_id": parent_id,
        "metadata": {} if metadata is None else metadata,
    }


def _published(
    *,
    job_id: UUID,
    seq: int,
    status: str = "running",
    terminal: bool = False,
    root_job_id: UUID | None = None,
) -> dict[str, Any]:
    """One message exactly as the publisher puts it on the wire."""
    event = ProgressEvent(
        v=1,
        kind="state_change" if terminal else "progress",
        job_id=job_id,
        root_job_id=root_job_id,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=seq,
        status=status,
        terminal=terminal,
    )
    return {"type": "message", "data": event.model_dump_json(exclude_none=True).encode()}


def _root_topic() -> str:
    return progress_channel(_STREAM_SCHEMA, _ROOT)


def _tree_topic() -> str:
    return progress_root_channel(_STREAM_SCHEMA, _ROOT)


def _request(*, headers: dict[str, str] | None = None) -> Request:
    raw = [
        (name.lower().encode("latin-1"), value.encode("latin-1"))
        for name, value in (headers or {}).items()
    ]
    return Request({"type": "http", "method": "GET", "path": "/", "headers": raw})


# ── Driving the production route ──────────────────────────────────────────


def _router(
    pool: _TreePool,
    redis_client: Any,
    *,
    max_sse_connections: int = 5,
    authorize_job: Any | None = None,
    session_verifier: Any | None = None,
    pool_readiness: Any | None = None,
    heartbeat: timedelta = _HEARTBEAT,
) -> APIRouter:
    return create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub satisfies the asyncpg.Pool surface the route reads.
        redis_client,
        schema=_STREAM_SCHEMA,
        authorize_job=authorize_job,
        session_verifier=session_verifier,
        pool_readiness=pool_readiness,
        sse_heartbeat_interval=heartbeat,
        max_sse_connections=max_sse_connections,
    )


def _endpoint(
    pool: _TreePool,
    pubsub: _ScriptedPubSub,
    *,
    authorize_job: Any | None = None,
    session_verifier: Any | None = None,
    pool_readiness: Any | None = None,
) -> Callable[..., Any]:
    """The raw ``progress_stream`` endpoint, with its dependencies bound."""
    redis = _StubRedis(pubsub)
    router = _router(
        pool,
        redis,
        authorize_job=authorize_job,
        session_verifier=session_verifier,
        pool_readiness=pool_readiness,
    )
    for route in router.routes:
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream"):
            return functools.partial(
                route.endpoint, pg_pool=pool, redis_client=redis, schema=_STREAM_SCHEMA
            )
    raise AssertionError("progress stream route not found")


def _app(
    pool: _TreePool,
    redis_client: Any,
    *,
    max_sse_connections: int = 1,
    authorize_job: Any | None = None,
) -> FastAPI:
    app = FastAPI()
    app.include_router(
        _router(
            pool,
            redis_client,
            max_sse_connections=max_sse_connections,
            authorize_job=authorize_job,
        ),
        prefix="/jobs",
    )
    return app


def _client_router(client: Any) -> APIRouter:
    """The production router wired from a held ``TaskQ`` client."""
    return create_router(
        client=client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double stands in for the held client.
        sse_heartbeat_interval=_HEARTBEAT,
        max_sse_connections=5,
    )


def _client_app(client: Any) -> FastAPI:
    """The production router mounted on a held ``TaskQ`` client, as a host does."""
    app = FastAPI()
    app.include_router(_client_router(client), prefix="/jobs")
    return app


def _client_endpoint(client: Any) -> Callable[..., Any]:
    """The production stream route wired from *client*, for frame-by-frame driving."""
    for route in _client_router(client).routes:
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream"):
            return functools.partial(
                route.endpoint,
                pg_pool=client.pool,
                redis_client=None,
                schema=_STREAM_SCHEMA,
            )
    raise AssertionError("progress stream route not found")


async def _open_tree(endpoint: Callable[..., Any], *, job_id: UUID = _ROOT) -> Any:
    return await endpoint(
        job_id=job_id,
        request=_request(),
        last_event_id=None,
        include_children=True,
    )


def _live_endpoint(
    pool: Any,
    resolve_redis: Callable[[], Any],
    *,
    resolve_pg_pool: Callable[[], Any] | None = None,
    max_sse_connections: int = 5,
    heartbeat: timedelta = _HEARTBEAT,
) -> Callable[..., Any]:
    """The production stream route with live Redis (and optional live PostgreSQL) resolvers."""
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub satisfies the pool surface the route reads.
        None,
        schema=_STREAM_SCHEMA,
        resolve_redis_client=resolve_redis,
        resolve_pg_pool=resolve_pg_pool,
        sse_heartbeat_interval=heartbeat,
        max_sse_connections=max_sse_connections,
    )
    for route in router.routes:
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream"):
            # The Redis dependency's entry value is None: the route re-resolves
            # the live client before it allocates anything.
            return functools.partial(
                route.endpoint, pg_pool=pool, redis_client=None, schema=_STREAM_SCHEMA
            )
    raise AssertionError("progress stream route not found")


async def _frames(
    response: ManagedEventSourceResponse, *, limit: int = 20
) -> list[ServerSentEvent]:
    """Read up to *limit* frames, then close the body deterministically."""
    frames: list[ServerSentEvent] = []
    async with contextlib.aclosing(response.body_iterator) as body:
        async for frame in body:
            frames.append(frame)
            if len(frames) >= limit:
                break
    return frames


def _assert_no_resume_ids(frames: list[ServerSentEvent]) -> None:
    """Tree frames must never carry an ``id:`` (no cursor, no reconnect loop)."""
    assert [frame for frame in frames if frame.id is not None] == []
    encoded = "".join(frame.encode().decode("utf-8") for frame in frames)
    assert "id:" not in encoded


def _events_in(sse_text: str) -> list[str]:
    """The ``event`` names of one SSE body, in delivery order.

    Comment frames are excluded. The route configures sse-starlette's own ping
    as a fallback at twice the effective heartbeat, and that ping is a comment,
    so a loaded runner can interleave one between the stream's events without
    any change to what the stream emitted.
    """
    return [frame["event"] for frame in parse_sse_frames(sse_text.splitlines()) if "event" in frame]


# ── Subscription and snapshot behaviour ───────────────────────────────────


@pytest.mark.asyncio
async def test_tree_stream_subscribes_both_channels_before_reading_the_root_row() -> None:
    """One pubsub connection, both channels, subscribed before the snapshot read."""
    log: list[tuple[str, object]] = []
    pool = _TreePool({_ROOT: _row(status="running", seq=2)}, log=log)
    pubsub = _ScriptedPubSub([], log=log)

    response = await _open_tree(_endpoint(pool, pubsub))
    frames = await _frames(response, limit=1)

    assert pubsub.subscribed == [_root_topic(), _tree_topic()]
    assert [entry[0] for entry in log[:2]] == ["subscribe", "fetchrow"]
    assert log[0][1] == (_root_topic(), _tree_topic())

    assert [(frame.event, json.loads(frame.data)) for frame in frames] == [
        ("progress", {"step": 1})
    ]
    assert frames[0].id is None

    # Closing the body hands back both channels and the single pubsub.
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_delivers_root_and_descendant_frames_without_ids() -> None:
    """Root, child and grandchild frames stream on one connection, none carrying ``id:``."""
    pool = _TreePool({_ROOT: _row(status="running", seq=2)})
    child = _published(job_id=_CHILD, seq=1, root_job_id=_ROOT)
    grandchild = _published(
        job_id=_GRANDCHILD, seq=1, status="succeeded", terminal=True, root_job_id=_ROOT
    )
    pubsub = _ScriptedPubSub([child, grandchild, None])

    response = await _open_tree(_endpoint(pool, pubsub))
    frames = await _frames(response, limit=4)

    assert [(frame.event, json.loads(frame.data) if frame.data else None) for frame in frames] == [
        ("progress", {"step": 1}),
        ("progress", json.loads(child["data"])),
        ("terminal", json.loads(grandchild["data"])),
        (None, None),  # keepalive tick
    ]
    _assert_no_resume_ids(frames)
    # A terminal *descendant* does not end the tree while the root is live, and
    # a live root costs no liveness query.
    assert pool.liveness_reads == 0


# ── Admission rules shared with the client transport ──────────────────────


@pytest.mark.asyncio
async def test_tree_stream_delivers_a_same_seq_terminal_transition() -> None:
    """A terminal write that did not advance ``seq`` is a transition, not a duplicate."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    running = _published(job_id=_CHILD, seq=5, root_job_id=_ROOT)
    finished = _published(
        job_id=_CHILD, seq=5, status="succeeded", terminal=True, root_job_id=_ROOT
    )
    pubsub = _ScriptedPubSub([running, finished])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=3)

    assert [(frame.event, frame.data) for frame in frames[1:]] == [
        ("progress", running["data"].decode()),
        ("terminal", finished["data"].decode()),
    ]


@pytest.mark.asyncio
async def test_tree_stream_suppresses_repeats_and_stale_events_per_job() -> None:
    """Equal ``(seq, status)`` and lower-``seq`` envelopes for one job are dropped."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    first = _published(job_id=_CHILD, seq=5, root_job_id=_ROOT)
    repeat = _published(job_id=_CHILD, seq=5, root_job_id=_ROOT)
    stale = _published(job_id=_CHILD, seq=4, root_job_id=_ROOT)
    newer = _published(job_id=_CHILD, seq=6, root_job_id=_ROOT)
    pubsub = _ScriptedPubSub([first, repeat, stale, newer])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=3)

    assert [frame.data for frame in frames[1:]] == [
        first["data"].decode(),
        newer["data"].decode(),
    ]


@pytest.mark.asyncio
async def test_tree_stream_drops_foreign_and_malformed_envelopes_and_counts_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cross-root and malformed envelopes are dropped with the malformed counter."""
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    from taskq.testing.otel import counter_value, setup_tracer

    setup_tracer(monkeypatch)
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    counter = provider.get_meter("taskq").create_counter("taskq.sse.malformed_messages", unit="1")
    monkeypatch.setattr(progress_mod, "_sse_malformed_counter", counter)

    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    foreign = _published(job_id=_FOREIGN_JOB, seq=1, root_job_id=_OTHER_ROOT)
    good = _published(job_id=_CHILD, seq=1, root_job_id=_ROOT)
    pubsub = _ScriptedPubSub(
        [foreign, {"type": "message", "data": b"not a progress envelope"}, good]
    )

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=2)

    assert [frame.data for frame in frames[1:]] == [good["data"].decode()]
    assert counter_value(reader, "taskq.sse.malformed_messages") == 2


@pytest.mark.asyncio
async def test_tree_stream_drops_non_canonical_wire_id_envelopes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-canonical UUID renderings (uppercase, hyphenless) are refused on SSE
    just as on the Python client transport, counted on malformed_messages."""
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    from taskq.testing.otel import counter_value, setup_tracer

    setup_tracer(monkeypatch)
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    counter = provider.get_meter("taskq").create_counter("taskq.sse.malformed_messages", unit="1")
    monkeypatch.setattr(progress_mod, "_sse_malformed_counter", counter)

    def _raw_envelope(*, job_id: str, seq: int, root_job_id: str | None = None) -> dict[str, Any]:
        payload: dict[str, object] = {
            "v": 1,
            "kind": "progress",
            "job_id": job_id,
            "actor": "test_actor",
            "ts": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
            "seq": seq,
            "status": "running",
            "terminal": False,
        }
        if root_job_id is not None:
            payload["root_job_id"] = root_job_id
        return {"type": "message", "data": json.dumps(payload).encode()}

    hex_root = UUID("11111111-aaaa-1111-bbbb-111111111111")
    hex_child = UUID("22222222-aaaa-2222-bbbb-222222222222")
    pool = _TreePool({hex_root: _row(status="running", seq=1)})
    good = _published(job_id=hex_child, seq=1, root_job_id=hex_root)
    pubsub = _ScriptedPubSub(
        [
            _raw_envelope(job_id=str(hex_child), seq=1, root_job_id=str(hex_root).upper()),
            _raw_envelope(job_id=str(hex_child), seq=2, root_job_id=hex_root.hex),
            _raw_envelope(job_id=str(hex_child).upper(), seq=3, root_job_id=str(hex_root)),
            _raw_envelope(job_id=str(hex_root).upper(), seq=2),
            good,
        ]
    )

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub), job_id=hex_root), limit=2)

    assert [frame.data for frame in frames[1:]] == [good["data"].decode()]
    assert counter_value(reader, "taskq.sse.malformed_messages") == 4


@pytest.mark.asyncio
async def test_tree_stream_fails_closed_past_the_tracked_job_bound() -> None:
    """A tree wider than the bound emits ``tree_too_large`` and closes - never truncating."""
    pool = _TreePool({_ROOT: _row(status="running", seq=0)})
    flood = [
        _published(job_id=UUID(int=index + 1), seq=1, root_job_id=_ROOT)
        for index in range(MAX_TRACKED_TREE_JOBS + 1)
    ]
    pubsub = _ScriptedPubSub(flood)

    response = await _open_tree(_endpoint(pool, pubsub))
    frames = await _frames(response, limit=MAX_TRACKED_TREE_JOBS + 2)

    assert len(frames) == MAX_TRACKED_TREE_JOBS + 1
    error = frames[-1]
    assert error.event == "error"
    assert error.id is None
    assert json.loads(error.data) == {
        "error": "tree_too_large",
        "limit": MAX_TRACKED_TREE_JOBS,
    }
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


# ── Authoritative termination ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_tree_stream_root_terminal_transition_checks_for_rest_immediately() -> None:
    """A root terminal event closes an already-drained tree without another blocking wait."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    finished = _published(job_id=_ROOT, seq=1, status="succeeded", terminal=True)
    pubsub = _ScriptedPubSub([finished])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert frames[1].data == finished["data"].decode()
    assert pool.liveness_reads == 1
    assert pubsub.blocking_reads == 1
    assert pubsub.drain_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_delivers_a_queued_descendant_terminal_before_done() -> None:
    """A terminal root must not close ahead of a descendant's queued terminal.

    The descendant has already committed, so the authoritative liveness read
    answers False even though its published frame is still behind the root's.
    """
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    finished_root = _published(job_id=_ROOT, seq=1, status="succeeded", terminal=True)
    finished_child = _published(
        job_id=_CHILD, seq=2, status="succeeded", terminal=True, root_job_id=_ROOT
    )
    pubsub = _ScriptedPubSub([finished_root, finished_child])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["progress", "terminal", "terminal", "done"]
    assert json.loads(frames[2].data)["job_id"] == str(_CHILD)


@pytest.mark.asyncio
async def test_tree_stream_delivers_a_queued_descendant_frame_when_drained_at_connect() -> None:
    """An already-drained tree drains frames queued between subscribe and the snapshot.

    Subscribe confirmations ahead of the queued publish are stepped past, a
    repeat of the root's snapshot is deduplicated, and the descendant's terminal
    frame arrives before ``done`` with zero blocking broker reads.
    """
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.active_descendants = [False]
    duplicate_root = _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True)
    finished_child = _published(
        job_id=_CHILD, seq=3, status="succeeded", terminal=True, root_job_id=_ROOT
    )
    pubsub = _ScriptedPubSub(
        [
            {"type": "subscribe", "channel": _root_topic(), "data": 1},
            {"type": "subscribe", "channel": _tree_topic(), "data": 2},
            duplicate_root,
            finished_child,
        ]
    )

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["terminal", "terminal", "done"]
    assert json.loads(frames[1].data)["job_id"] == str(_CHILD)
    _assert_no_resume_ids(frames)
    assert pubsub.blocking_reads == 0
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_skips_subscribe_acks_without_spurious_reconcile() -> None:
    """Subscribe control acks in the live loop do not trigger a reconciliation read or keepalive."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    root_done = _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True)
    pubsub = _ScriptedPubSub(
        [
            {"type": "subscribe", "channel": _root_topic(), "data": 1},
            {"type": "subscribe", "channel": _tree_topic(), "data": 2},
            root_done,
        ]
    )

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert json.loads(frames[1].data)["job_id"] == str(_ROOT)
    assert [entry[0] for entry in pool.log].count("fetchrow") == 1, (
        "subscribe acks must not trigger a premature PG reconcile"
    )
    assert pool.liveness_reads == 1
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_delivers_a_queued_descendant_frame_when_reconciliation_drains() -> None:
    """Reconciliation proving rest still drains already-queued descendant frames."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=3)})
    pool.active_descendants = [True, False]
    finished_child = _published(
        job_id=_CHILD, seq=2, status="succeeded", terminal=True, root_job_id=_ROOT
    )
    pubsub = _ScriptedPubSub([None, finished_child])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["terminal", "terminal", "done"]
    assert json.loads(frames[1].data)["job_id"] == str(_CHILD)
    assert pool.liveness_reads == 2
    assert pubsub.blocking_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_bounds_close_drain_against_a_continuously_speaking_channel() -> None:
    """A channel that never goes quiet cannot prevent ``done`` on a drained tree."""

    class _AlwaysSpeakingPubSub(_ScriptedPubSub):
        def __init__(self) -> None:
            super().__init__([])
            self._seq = 0

        async def get_message(
            self,
            *,
            ignore_subscribe_messages: bool = True,
            timeout: float = 0,  # noqa: ASYNC109
        ) -> Any:
            if timeout > 0:
                self.blocking_reads += 1
            else:
                self.drain_reads += 1
            self._seq += 1
            return _published(job_id=_CHILD, seq=self._seq, root_job_id=_ROOT)

    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.active_descendants = [False]
    pubsub = _AlwaysSpeakingPubSub()
    endpoint = _endpoint(pool, pubsub)

    with structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            frames = await _frames(
                await _open_tree(endpoint),
                limit=MAX_DRAINED_TREE_FRAMES + 5,
            )

    assert len(frames) == 1 + MAX_DRAINED_TREE_FRAMES + 1
    assert frames[0].event == "terminal"
    assert frames[-1].event == "done"
    assert pubsub.blocking_reads == 0
    assert pubsub.drain_reads == MAX_DRAINED_TREE_FRAMES
    warnings = [
        entry for entry in logs if entry.get("event") == "sse-tree-close-drain-limit-reached"
    ]
    assert len(warnings) == 1
    assert warnings[0]["drain_limit"] == MAX_DRAINED_TREE_FRAMES
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_ends_without_done_when_authorizer_revokes_during_close_drain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Authorization revocation during close drain fails closed without frame or ``done``."""
    clock = _ManualClock(1000.0)
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    authorizations: list[UUID] = []

    async def _authorize(request: Any, job_id: UUID) -> bool:
        authorizations.append(job_id)
        return len(authorizations) == 1

    finished_root = _published(job_id=_ROOT, seq=1, status="succeeded", terminal=True)

    def _revoke_before_queued_child() -> dict[str, Any]:
        clock.advance(10.0)
        return _published(
            job_id=_CHILD, seq=2, status="succeeded", terminal=True, root_job_id=_ROOT
        )

    pubsub = _ScriptedPubSub([finished_root, _revoke_before_queued_child])

    frames = await _frames(
        await _open_tree(_endpoint(pool, pubsub, authorize_job=_authorize)), limit=10
    )

    assert [frame.event for frame in frames] == ["progress", "terminal"]
    assert len(authorizations) == 2
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_rechecks_authorization_when_close_drain_is_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty final read still re-checks authorization before emitting ``done``."""
    clock = _ManualClock(1000.0)
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    authorizations: list[UUID] = []

    async def _authorize(request: Any, job_id: UUID) -> bool:
        authorizations.append(job_id)
        return len(authorizations) == 1

    finished_root = _published(job_id=_ROOT, seq=1, status="succeeded", terminal=True)

    def _revoke_before_empty_drain() -> None:
        clock.advance(10.0)
        return None

    pubsub = _ScriptedPubSub([finished_root, _revoke_before_empty_drain])

    frames = await _frames(
        await _open_tree(_endpoint(pool, pubsub, authorize_job=_authorize)), limit=10
    )

    assert [frame.event for frame in frames] == ["progress", "terminal"]
    assert len(authorizations) == 2
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_fails_closed_when_close_drain_exceeds_tracked_job_bound() -> None:
    """Close-time drain enforces the 4096-job fail-closed cap and omits ``done``."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.active_descendants = [False]
    flood = [
        _published(job_id=UUID(int=index + 1), seq=1, root_job_id=_ROOT)
        for index in range(MAX_TRACKED_TREE_JOBS)
    ]
    pubsub = _ScriptedPubSub(flood)

    frames = await _frames(
        await _open_tree(_endpoint(pool, pubsub)),
        limit=MAX_TRACKED_TREE_JOBS + 5,
    )

    assert len(frames) == MAX_TRACKED_TREE_JOBS + 1
    assert frames[-1].event == "error"
    assert frames[-1].id is None
    assert json.loads(frames[-1].data) == {
        "error": "tree_too_large",
        "limit": MAX_TRACKED_TREE_JOBS,
    }
    assert all(frame.event != "done" for frame in frames)
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_terminal_root_waits_for_live_descendants() -> None:
    """A root already terminal at connect stays open while descendants are live."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=3)})
    pool.active_descendants = [True, False]  # at connect, then after the last child
    child = _published(job_id=_CHILD, seq=2, status="succeeded", terminal=True, root_job_id=_ROOT)
    pubsub = _ScriptedPubSub([child])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["terminal", "terminal", "done"]
    _assert_no_resume_ids(frames)
    assert pool.liveness_reads == 2
    # The close follows the descendant terminal transition itself, not a later
    # reconciliation tick: no second blocking wait happened before ``done``.
    assert pubsub.blocking_reads == 1
    assert pubsub.drain_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_already_at_rest_closes_with_done_after_the_snapshot() -> None:
    """A root terminal with no live descendant at connect closes without a blocking wait."""
    pool = _TreePool({_ROOT: _row(status="failed", seq=4)})
    pool.active_descendants = [False]
    pubsub = _ScriptedPubSub([])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["terminal", "done"]
    assert pool.liveness_reads == 1
    assert pubsub.blocking_reads == 0
    assert pubsub.drain_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_closes_on_a_tick_when_the_last_descendant_message_is_dropped() -> None:
    """Root terminal at connect, descendants live: a later tick still proves rest."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=3)})
    pool.active_descendants = [True, False]  # live at connect, at rest on the tick
    pubsub = _ScriptedPubSub([None])  # the descendant's terminal message never arrives

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["terminal", "done"]
    assert pool.liveness_reads == 2
    assert pubsub.blocking_reads == 1
    assert pubsub.drain_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_reconciliation_catches_a_dropped_root_terminal_message() -> None:
    """A root terminal whose pub/sub message was dropped still ends the stream."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]

    def _root_finishes() -> None:
        pool.rows[_ROOT] = _row(status="succeeded", seq=2)
        return None

    pubsub = _ScriptedPubSub([None, _root_finishes])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["progress", None, "terminal", "done"]
    assert json.loads(frames[2].data) == {"step": 1}


@pytest.mark.asyncio
async def test_tree_stream_reconciliation_projects_without_metadata_or_parent_id() -> None:
    """Quiet-path reconciliation reads only status/progress_seq/progress_state,
    never requesting or reading metadata or parent_id."""
    projected_rows: list[dict[str, Any]] = []

    class _ProjectingConn(_TreeConn):
        async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
            full_row = await super().fetchrow(query, *args)
            if full_row is None:
                return None
            # Simulate PostgreSQL returning only the SELECT list columns.
            head = query.split("FROM", 1)[0]
            select_list = head.removeprefix("SELECT").strip()
            cols = [col.strip() for col in select_list.split(",")]
            projected = {col: full_row[col] for col in cols}
            projected_rows.append(projected)
            return projected

    class _ProjectingCheckout(_TreeCheckout):
        async def __aenter__(self) -> _TreeConn:
            return _ProjectingConn(self._pool)

    class _ProjectingPool(_TreePool):
        def acquire(self, *, timeout: float | None = None) -> _TreeCheckout:
            if self.acquire_error is not None:
                raise self.acquire_error
            return _ProjectingCheckout(self)

    pool = _ProjectingPool({_ROOT: _row(status="running", seq=1, metadata={"big": "x" * 1024})})
    pool.active_descendants = [False]

    def _root_finishes() -> None:
        # Reconciliation row deliberately lacks metadata and parent_id keys.
        pool.rows[_ROOT] = {
            "status": "succeeded",
            "progress_seq": 2,
            "progress_state": {"step": 2},
        }
        return None

    pubsub = _ScriptedPubSub([_root_finishes])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert json.loads(frames[1].data) == {"step": 2}
    assert len(projected_rows) == 2
    assert {"parent_id", "metadata"} <= projected_rows[0].keys()
    assert set(projected_rows[1].keys()) == {"progress_state", "progress_seq", "status"}


@pytest.mark.asyncio
async def test_tree_stream_ends_when_reconciliation_cannot_reach_postgres() -> None:
    """A tick whose PostgreSQL read fails ends the stream without ``event: done``."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})

    def _primary_goes_away() -> None:
        pool.acquire_error = OSError("primary unreachable")
        return None

    pubsub = _ScriptedPubSub([_primary_goes_away])

    with structlog.testing.capture_logs() as logs:
        frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["progress"]
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True
    failures = [entry for entry in logs if entry.get("event") == "sse-tree-reconcile-unavailable"]
    assert len(failures) == 1
    assert failures[0]["error_type"] == "OSError"


@pytest.mark.asyncio
async def test_tree_stream_bounds_unsubscribe_before_closing_the_pubsub(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dead broker cannot park cleanup in unsubscribe before the bounded close."""

    class _BlockedUnsubscribePubSub(_ScriptedPubSub):
        def __init__(self) -> None:
            super().__init__([])
            self.unsubscribe_attempts: list[tuple[str, ...]] = []
            self.allow_unsubscribe = asyncio.Event()
            self.close_finished = asyncio.Event()

        async def unsubscribe(self, *channels: str) -> None:
            self.unsubscribe_attempts.append(channels)
            await self.allow_unsubscribe.wait()

        async def aclose(self) -> None:
            await super().aclose()
            self.close_finished.set()

    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pubsub = _BlockedUnsubscribePubSub()
    endpoint = _endpoint(pool, pubsub)

    try:
        with structlog.testing.capture_logs() as logs:
            async with asyncio.timeout(5.0):
                frames = await _frames(await _open_tree(endpoint))
    finally:
        # Always settle cleanup, including when the guard above trips.
        pubsub.allow_unsubscribe.set()
        await asyncio.wait_for(pubsub.close_finished.wait(), timeout=5.0)

    assert [frame.event for frame in frames] == ["terminal", "done"]
    assert pubsub.unsubscribe_attempts == [(_root_topic(), _tree_topic())]
    assert pubsub.closed is True
    timeouts = [entry for entry in logs if entry.get("event") == "sse-redis-unsubscribe-timeout"]
    assert len(timeouts) == 1


# ── Gates and request-entry refusal ───────────────────────────────────────


@pytest.mark.asyncio
async def test_tree_stream_bounds_subscribe_before_reading_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged broker cannot pin admission before the snapshot or cleanup owns it."""

    class _BlockedSubscribePubSub(_ScriptedPubSub):
        def __init__(self) -> None:
            super().__init__([])
            self.allow_subscribe = asyncio.Event()

        async def subscribe(self, *channels: str) -> None:
            self.subscribed.extend(channels)
            await self.allow_subscribe.wait()

    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pubsub = _BlockedSubscribePubSub()
    endpoint = _endpoint(pool, pubsub)

    try:
        async with asyncio.timeout(5.0):
            response = await _open_tree(endpoint)
    finally:
        # Always release the double, including when admission lacks its own bound.
        pubsub.allow_subscribe.set()

    assert response.status_code == 503
    assert response.body == b'{"error":"redis_not_configured"}'
    assert response.headers["retry-after"] == "2"
    assert pool.log == [], "a timed-out subscribe must not reach the snapshot read"
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_bounds_the_initial_snapshot_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged snapshot read returns 503 and hands back the subscription."""
    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.02)
    monkeypatch.setattr(broker_mod, "BROKER_READ_GRACE_SECS", 0.01)
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.snapshot_gate = asyncio.Event()
    pubsub = _ScriptedPubSub([])
    endpoint = _endpoint(pool, pubsub)

    try:
        async with asyncio.timeout(5.0):
            with pytest.raises(HTTPException) as exc_info:
                await _open_tree(endpoint)
    finally:
        pool.snapshot_gate.set()

    assert exc_info.value.status_code == 503
    assert exc_info.value.detail == "postgres_unavailable"
    assert exc_info.value.headers == {"Retry-After": "2"}
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tree_stream_authorizes_before_the_no_redis_refusal() -> None:
    """Tree mode never falls back to PG, and denial still precedes the Redis 503."""
    pool = _TreePool({_ROOT: _row()})
    allowed = False
    authorized: list[UUID] = []

    async def _authorize(request: Any, job_id: UUID) -> bool:
        authorized.append(job_id)
        return allowed

    app = _app(pool, None, authorize_job=_authorize)
    path = f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true"
    async with asgi_client(app) as client:
        denied = await client.get(path)
        assert denied.status_code == 403

        allowed = True
        unavailable = await client.get(path)
        assert unavailable.status_code == 503
        assert unavailable.json() == {"error": "redis_not_configured"}
        assert unavailable.headers["retry-after"] == "2"

    assert authorized == [_ROOT, _ROOT]
    assert pool.log == []


@pytest.mark.asyncio
async def test_tree_stream_rejects_a_resume_cursor_without_allocating_anything() -> None:
    """``Last-Event-ID`` / ``last_event_id`` are HTTP 400 in tree mode; nothing is taken."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=4)})
    redis = _FreshPubSubRedis()
    app = _app(pool, redis, max_sse_connections=1)
    path = f"/jobs/api/job/{_ROOT}/progress/stream"

    async with settled_sse_shutdown_watcher(), asgi_client(app) as client:
        for url, headers in (
            (f"{path}?include_children=true", {"Last-Event-ID": "3"}),
            (f"{path}?include_children=true&last_event_id=3", None),
            (f"{path}?include_children=true&last_event_id=not-a-number", None),
        ):
            response = await client.get(url, headers=headers)
            assert response.status_code == 400, response.text
            assert "include_children" in response.json()["detail"]

        assert redis.created == [], "a rejected cursor must not allocate a pubsub"
        # The SSE slot was not consumed either: a normal stream still fits the cap.
        single = await client.get(path)
        assert single.status_code == 200, single.text


@pytest.mark.asyncio
async def test_tree_stream_initial_liveness_outage_returns_503_and_releases_resources() -> None:
    """An unanswerable connect-time liveness read is a clean 503, not an open stream."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.liveness_error = OSError("primary unreachable")
    redis = _FreshPubSubRedis()
    app = _app(pool, redis, max_sse_connections=1)
    path = f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true"

    async with settled_sse_shutdown_watcher(), asgi_client(app) as client:
        response = await client.get(path)
        assert response.status_code == 503
        assert response.json() == {"detail": "postgres_unavailable"}
        assert response.headers["retry-after"] == "2"

        assert redis.created[0].unsubscribed == [_root_topic(), _tree_topic()]
        assert redis.created[0].closed is True

        pool.liveness_error = None
        follow_up = await client.get(path)
        assert follow_up.status_code == 200, follow_up.text


@pytest.mark.asyncio
async def test_tree_stream_refuses_a_descendant_job_and_gives_back_its_subscription() -> None:
    """Tree mode on a sub-job is HTTP 400 naming its root; the subscription is released."""
    pool = _TreePool({_CHILD: _row(status="succeeded", metadata={"root_job_id": str(_ROOT)})})
    redis = _FreshPubSubRedis()
    app = _app(pool, redis, max_sse_connections=1)

    async with settled_sse_shutdown_watcher(), asgi_client(app) as client:
        response = await client.get(f"/jobs/api/job/{_CHILD}/progress/stream?include_children=true")
        assert response.status_code == 400, response.text
        assert str(_ROOT) in response.json()["detail"]

    assert len(redis.created) == 1
    assert redis.created[0].unsubscribed == [
        progress_channel(_STREAM_SCHEMA, _CHILD),
        progress_root_channel(_STREAM_SCHEMA, _CHILD),
    ]
    assert redis.created[0].closed is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "metadata",
    [{}, {"root_job_id": str(UUID("11111111-aaaa-1111-bbbb-111111111111")).upper()}],
    ids=["no-marker", "non-canonical-marker"],
)
async def test_tree_stream_refuses_a_parent_linked_row_without_a_canonical_root_marker(
    metadata: dict[str, Any],
) -> None:
    """A parent-linked legacy child has an unknowable root: HTTP 400 and clean release."""
    pool = _TreePool({_CHILD: _row(status="running", parent_id=_ROOT, metadata=metadata)})
    redis = _FreshPubSubRedis()
    app = _app(pool, redis, max_sse_connections=1)

    async with settled_sse_shutdown_watcher(), asgi_client(app) as client:
        response = await client.get(f"/jobs/api/job/{_CHILD}/progress/stream?include_children=true")
        assert response.status_code == 400, response.text
        assert "root cannot be determined" in response.json()["detail"]

        # Slot was released cleanly: another request still fits the cap of 1.
        pool.rows[_ROOT] = _row(status="succeeded", seq=2, parent_id=None, metadata={})
        follow_up = await client.get(f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true")
        assert follow_up.status_code == 200, follow_up.text

    assert redis.created[0].unsubscribed == [
        progress_channel(_STREAM_SCHEMA, _CHILD),
        progress_root_channel(_STREAM_SCHEMA, _CHILD),
    ]
    assert redis.created[0].closed is True


@pytest.mark.asyncio
async def test_tree_stream_allows_a_parentless_legacy_root_without_a_root_marker() -> None:
    """A parentless legacy row (parent_id=None, no root marker) remains accepted as root."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2, parent_id=None, metadata={})})
    pool.active_descendants = [False]
    pubsub = _ScriptedPubSub([])

    frames = await _frames(await _open_tree(_endpoint(pool, pubsub)), limit=10)

    assert [frame.event for frame in frames] == ["terminal", "done"]


@pytest.mark.asyncio
async def test_tree_stream_ends_when_the_heartbeat_bounded_authorizer_revokes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A mid-stream authorization revocation ends the tree stream without a frame."""
    clock = _ManualClock(1000.0)
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)
    pool = _TreePool({_ROOT: _row(status="running", seq=0)})
    authorizations: list[UUID] = []

    async def _authorize(request: Any, job_id: UUID) -> bool:
        authorizations.append(job_id)
        return len(authorizations) == 1

    def _revoke_then_publish() -> dict[str, Any]:
        clock.advance(10.0)
        return _published(job_id=_CHILD, seq=1, root_job_id=_ROOT)

    pubsub = _ScriptedPubSub([_revoke_then_publish])

    frames = await _frames(
        await _open_tree(_endpoint(pool, pubsub, authorize_job=_authorize)), limit=5
    )

    assert [frame.event for frame in frames] == ["progress"]
    assert len(authorizations) == 2
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["revoked", "verifier-error"])
async def test_tree_stream_ends_when_the_session_check_fails_mid_stream(
    failure: str,
) -> None:
    """A failed session check after the snapshot ends the tree before its next frame."""
    pool = _TreePool({_ROOT: _row(status="running", seq=0)})
    checks: list[str] = []

    async def _verify(request: Any) -> bool:
        checks.append("checked")
        if len(checks) > 1 and failure == "verifier-error":
            raise RuntimeError("the session store is unreachable")
        return len(checks) == 1

    pubsub = _ScriptedPubSub([_published(job_id=_CHILD, seq=1, root_job_id=_ROOT)])

    with structlog.testing.capture_logs() as logs:
        frames = await _frames(
            await _open_tree(_endpoint(pool, pubsub, session_verifier=_verify)), limit=5
        )

    assert [frame.event for frame in frames] == ["progress"]
    assert len(checks) == 2
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True
    expected_event = (
        "sse-session-verifier-error" if failure == "verifier-error" else "sse-session-revoked"
    )
    denials = [
        entry
        for entry in logs
        if entry["event"]
        in ("sse-session-verifier-error", "sse-session-revoked", "sse-session-recheck-timeout")
    ]
    assert [(entry["event"], entry["stream_phase"]) for entry in denials] == [
        (expected_event, "streaming")
    ]


@pytest.mark.asyncio
async def test_tree_stream_reports_a_raising_session_verifier_once_as_a_verifier_error() -> None:
    """A tree watcher whose verifier raises fails closed before any frame and
    names the crash on the tree surface: one ``sse-session-verifier-error``
    carrying the root id, the channels, the phase and the cause, with no
    revocation warning beside it, and both subscriptions released."""
    pool = _TreePool({_ROOT: _row(status="running", seq=0)})

    async def _broken(request: Any) -> bool:
        raise RuntimeError("the session store is unreachable")

    pubsub = _ScriptedPubSub([])
    with structlog.testing.capture_logs() as logs:
        frames = await _frames(
            await _open_tree(_endpoint(pool, pubsub, session_verifier=_broken)), limit=5
        )

    assert frames == [], f"a verifier crash must deliver no frame, got {frames!r}"
    assert pubsub.unsubscribed == [_root_topic(), _tree_topic()]
    assert pubsub.closed is True
    denials = [
        entry
        for entry in logs
        if entry["event"]
        in ("sse-session-verifier-error", "sse-session-revoked", "sse-session-recheck-timeout")
    ]
    assert [entry["event"] for entry in denials] == ["sse-session-verifier-error"], (
        f"a verifier crash is one incident, not a crash plus a revocation: {denials!r}"
    )
    assert denials[0]["stream_phase"] == "initial"
    assert denials[0]["error_type"] == "RuntimeError"
    assert denials[0]["root_job_id"] == str(_ROOT)
    assert denials[0]["channels"] == [_root_topic(), _tree_topic()]


@pytest.mark.asyncio
async def test_tree_stream_head_and_follow_up_release_both_channels_and_the_slot() -> None:
    """HEAD short-circuits the body; the subscription and slot are still given back."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.active_descendants = [False, False]
    redis = _FreshPubSubRedis()
    app = _app(pool, redis, max_sse_connections=1)
    path = f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true"

    async with settled_sse_shutdown_watcher(), asgi_client(app) as client:
        head = await client.head(path)
        assert head.status_code == 200
        assert len(redis.created) == 1
        assert redis.created[0].unsubscribed == [_root_topic(), _tree_topic()]
        assert redis.created[0].closed is True

        # A follow-up GET is admitted (the slot was returned, not leaked).
        follow_up = await client.get(path)
        assert follow_up.status_code == 200, follow_up.text


@pytest.mark.asyncio
async def test_tree_stream_pre_first_chunk_abort_releases_both_channels_and_the_slot() -> None:
    """A disconnect before the first chunk still hands back pubsub and the slot."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.active_descendants = [False, False]
    redis = _FreshPubSubRedis()
    app = _app(pool, redis, max_sse_connections=1)
    path = f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true"

    request_delivered = False

    async def _receive() -> dict[str, Any]:
        # One request message, then a disconnect: the response's own disconnect
        # watcher must not wait on a body that never arrives.
        nonlocal request_delivered
        if not request_delivered:
            request_delivered = True
            return {"type": "http.request", "body": b"", "more_body": False}
        return {"type": "http.disconnect"}

    async def _send(message: dict[str, Any]) -> None:
        raise OSError("client disconnected")

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": f"/jobs/api/job/{_ROOT}/progress/stream",
        "raw_path": f"/jobs/api/job/{_ROOT}/progress/stream".encode("ascii"),
        "query_string": b"include_children=true",
        "root_path": "",
        "headers": [(b"host", b"test")],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }

    async with settled_sse_shutdown_watcher():
        with pytest.raises(OSError):
            await app(scope, _receive, _send)

    assert len(redis.created) == 1
    assert redis.created[0].unsubscribed == [_root_topic(), _tree_topic()]
    assert redis.created[0].closed is True

    # The slot came back: a real stream is still admitted under the cap.
    async with settled_sse_shutdown_watcher(), asgi_client(app) as client:
        follow_up = await client.get(path)
        assert follow_up.status_code == 200, follow_up.text


# ── Live rotation of Redis and PostgreSQL ────────────────────────────────
#
# A credential rotation replaces a tree stream's Redis client and PostgreSQL
# pool while the stream is open. Redis rotations are followed by the stream's
# broker (retiring the old subscription without UNSUBSCRIBE); reconciliation
# and terminal liveness reads resolve the pool on every read, so the stream
# keeps proving the tree at rest through the live database instead of a pool
# its owner has closed.


def _generations(*generations: Any) -> ScriptedGenerations:
    """A scripted Redis client double minting one pub/sub per generation."""
    return ScriptedGenerations(_ScriptedPubSub, *generations)


@pytest.mark.asyncio
async def test_tree_stream_follows_a_redis_rotation_and_drains_the_replacement() -> None:
    """A tree stream follows a rotation, proves rest on the live pool, and drains
    the replacement's queued frames before ``done``."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    rotated_pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    rotated_pool.active_descendants = [False]
    live_pool = LiveResource(pool)

    gen2 = _generations(
        [
            _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True),
            # Queued behind the root's terminal: only the close-time drain
            # reads it, and only from the replacement generation.
            _published(job_id=_CHILD, seq=3, status="succeeded", terminal=True, root_job_id=_ROOT),
        ]
    )
    live_redis = LiveResource(None)

    def _rotate_both() -> dict[str, Any]:
        live_redis.client = gen2
        live_pool.client = rotated_pool
        return _published(job_id=_CHILD, seq=2, root_job_id=_ROOT)

    gen1 = _generations([_rotate_both])
    live_redis.client = gen1

    frames = await _frames(
        await _open_tree(_live_endpoint(pool, live_redis, resolve_pg_pool=live_pool)),
        limit=10,
    )

    assert [frame.event for frame in frames] == [
        "progress",
        "progress",
        "terminal",
        "terminal",
        "done",
    ]
    _assert_no_resume_ids(frames)
    first, replacement = gen1.pubsubs[0], gen2.pubsubs[0]
    assert first.subscribed == [_root_topic(), _tree_topic()]
    assert first.unsubscribed == [], (
        "a retired generation is closed without UNSUBSCRIBE: redis-py's unsubscribe re-dials it"
    )
    assert first.closed is True
    assert replacement.subscribed == [_root_topic(), _tree_topic()]
    assert replacement.unsubscribed == [_root_topic(), _tree_topic()]
    assert replacement.closed is True
    assert pool.liveness_reads == 0
    assert rotated_pool.liveness_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_reads_a_rotated_pool_through_the_client() -> None:
    """A tree stream wired to a held client follows the client's pool rotation.

    The keepalive tick's root read and the liveness read that ends the stream
    both come from the pool the client holds then, which is what makes
    ``TaskQ.reload_credentials()`` transparent to an open tree stream.
    """
    opening = _TreePool({_ROOT: _row(status="running", seq=1)})
    rotated = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    rotated.active_descendants = [False]
    client = ClientDouble(pool=opening, opened=True)

    def _rotate_the_clients_pool() -> None:
        client.pool = rotated
        return None

    client.redis = _StubRedis(_ScriptedPubSub([_rotate_the_clients_pool]))
    path = f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true"

    async with settled_sse_shutdown_watcher(), asgi_client(_client_app(client)) as http:
        response = await http.get(path)

    assert response.status_code == 200, response.text
    assert _events_in(response.text) == [
        "progress",
        "terminal",
        "done",
    ]
    # The root row the tick reads is the replacement's: the opening pool still
    # reports the job as running.
    assert opening.log == [("fetchrow", _ROOT)]
    assert rotated.log == [("fetchrow", _ROOT), ("fetchval", str(_ROOT))]


@pytest.mark.asyncio
async def test_tree_client_close_during_reconciliation_suppresses_the_frame() -> None:
    """A root row read before the close is not emitted after reconciliation resumes."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    client = ClientDouble(pool=pool, redis_client=_StubRedis(_ScriptedPubSub([None])), opened=True)
    root_reads = 0

    def _close_during_the_tick() -> None:
        nonlocal root_reads
        root_reads += 1
        if root_reads == 2:
            pool.rows[_ROOT] = _row(status="succeeded", seq=2)
            client.opened = False

    pool.on_fetchrow = _close_during_the_tick
    path = f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true"

    async with settled_sse_shutdown_watcher(), asgi_client(_client_app(client)) as http:
        response = await http.get(path)

    assert response.status_code == 200, response.text
    assert _events_in(response.text) == ["progress"]


@pytest.mark.asyncio
async def test_tree_stream_rechecks_session_after_reconciliation_before_its_frame() -> None:
    """Revocation during the PostgreSQL read suppresses the frame it produced."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    reconcile_started = asyncio.Event()
    session_valid = True
    checks = 0
    root_reads = 0

    def _pause_reconciliation() -> None:
        nonlocal root_reads
        root_reads += 1
        if root_reads == 2:
            pool.rows[_ROOT] = _row(status="running", seq=2)
            pool.snapshot_gate = asyncio.Event()
            reconcile_started.set()

    async def _verify_session(request: Any) -> bool:
        nonlocal checks
        checks += 1
        return session_valid

    pool.on_fetchrow = _pause_reconciliation
    response = await _open_tree(
        _endpoint(pool, _ScriptedPubSub([None]), session_verifier=_verify_session)
    )
    events: list[str] = []
    async with contextlib.aclosing(response.body_iterator) as body:
        events.append((await anext(body)).event)
        next_frame = asyncio.create_task(anext(body))
        try:
            await asyncio.wait_for(reconcile_started.wait(), timeout=2.0)
            session_valid = False
            assert pool.snapshot_gate is not None
            pool.snapshot_gate.set()
            async with asyncio.timeout(2.0):
                try:
                    events.append((await next_frame).event)
                    while True:
                        events.append((await anext(body)).event)
                except StopAsyncIteration:
                    pass
        finally:
            if pool.snapshot_gate is not None:
                pool.snapshot_gate.set()
            if not next_frame.done():
                next_frame.cancel()
            await asyncio.gather(next_frame, return_exceptions=True)

    assert events == ["progress"]
    assert checks == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "drain_error",
    [False, pytest.param(True, marks=pytest.mark.redis)],
    ids=["empty-read", "driver-error"],
)
async def test_tree_client_close_during_final_drain_suppresses_done(
    drain_error: bool,
) -> None:
    """Owner loss during the last non-blocking read must not be followed by ``done``.

    A caller-owned Redis handle can still answer after its client closes. Its
    driver error is owner loss too, not a live-broker outage to propagate.
    """
    redis_conn_err = redis_connection_error() if drain_error else RuntimeError
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    client = ClientDouble(pool=pool, opened=True)
    client.serve_redis_while_closed = True

    def _close_during_the_drain() -> None:
        client.opened = False
        if drain_error:
            raise redis_conn_err("the caller-owned broker closed with the client")
        return None

    pubsub = _ScriptedPubSub(
        [
            _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True),
            _close_during_the_drain,
        ]
    )
    client.redis = _StubRedis(pubsub)
    path = f"/jobs/api/job/{_ROOT}/progress/stream?include_children=true"

    async with settled_sse_shutdown_watcher(), asgi_client(_client_app(client)) as http:
        response = await http.get(path)

    assert response.status_code == 200, response.text
    assert _events_in(response.text) == [
        "progress",
        "terminal",
    ]
    assert pubsub.closed is True
    assert pubsub.unsubscribed == []


@pytest.mark.asyncio
@pytest.mark.redis
@pytest.mark.parametrize("owner_ready", [False, True], ids=["owner-closed", "owner-ready"])
async def test_tree_static_redis_driver_error_during_final_drain_follows_owner_readiness(
    owner_ready: bool,
) -> None:
    """A static caller-owned handle obeys the same final-drain lifecycle rule.

    Owner closure ends cleanly without ``done`` or a retired re-dial. A driver
    error with a ready owner remains a real outage and propagates unchanged.
    """
    redis_conn_err = redis_connection_error()
    ready = True
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]

    def _fail_drain() -> None:
        nonlocal ready
        ready = owner_ready
        raise redis_conn_err("the caller-owned broker read failed")

    pubsub = _ScriptedPubSub(
        [
            _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True),
            _fail_drain,
        ]
    )
    response = await _open_tree(_endpoint(pool, pubsub, pool_readiness=lambda request: ready))

    if owner_ready:
        with pytest.raises(redis_conn_err, match="caller-owned broker read failed"):
            await _frames(response)
    else:
        frames = await _frames(response)
        assert [frame.event for frame in frames] == ["progress", "terminal"]

    assert pubsub.closed is True
    assert pubsub.unsubscribed == ([_root_topic(), _tree_topic()] if owner_ready else [])


@pytest.mark.asyncio
async def test_tree_client_close_after_the_drain_limit_withholds_done(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The drain limit is the one exit that reaches the completion with no broker
    read in between, so only the check at the completion itself can see the close.

    The cap is patched down so the boundary costs two frames rather than the full
    buffer bound; the generator reads the constant at call time.
    """
    monkeypatch.setattr(progress_mod, "MAX_DRAINED_TREE_FRAMES", 2)
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=1)})
    pool.active_descendants = [False]
    client = ClientDouble(pool=pool, opened=True)
    client.redis = _StubRedis(
        _ScriptedPubSub(
            [
                _published(job_id=_CHILD, seq=2, root_job_id=_ROOT),
                _published(job_id=_CHILD, seq=3, root_job_id=_ROOT),
            ]
        )
    )

    async with settled_sse_shutdown_watcher():
        response = await _open_tree(_client_endpoint(client))
        events: list[str] = []
        async with contextlib.aclosing(response.body_iterator) as body:
            async for frame in body:
                events.append(frame.event)
                if len(events) == 3:  # the opening snapshot and both drained frames
                    client.opened = False

    assert events == ["terminal", "progress", "progress"]


@pytest.mark.asyncio
@pytest.mark.parametrize("async_resolver", [False, True], ids=["sync-resolver", "async-resolver"])
async def test_tree_stream_reconciles_and_proves_rest_through_a_rotated_pool(
    async_resolver: bool,
) -> None:
    """A tick after a pool rotation reads the root and the liveness answer
    from the live pool, not the one the stream opened with."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.active_descendants = [True]  # at connect the tree is still live
    rotated = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    rotated.active_descendants = [False]
    live_pool = LiveResource(pool)

    def _rotate_the_pool() -> None:
        live_pool.client = rotated
        return None

    gen = _generations([_rotate_the_pool])

    async def _resolve_pool_async() -> Any:
        return live_pool()

    pool_resolver = _resolve_pool_async if async_resolver else live_pool
    frames = await _frames(
        await _open_tree(_live_endpoint(pool, LiveResource(gen), resolve_pg_pool=pool_resolver)),
        limit=10,
    )

    assert [frame.event for frame in frames] == ["terminal", "done"]
    assert pool.log == [("fetchrow", _ROOT), ("fetchval", str(_ROOT))]
    assert rotated.log == [("fetchrow", _ROOT), ("fetchval", str(_ROOT))]
    assert pool.liveness_reads == 1
    assert rotated.liveness_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_liveness_follows_a_rotation_landing_after_the_root_read() -> None:
    """A pool retired between the root read and the liveness read is followed.

    Reusing the pool from the start of the tick would query a closed pool and
    end a tree stream that PostgreSQL could still answer for.
    """
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    pool.active_descendants = [True]
    rotated = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    rotated.active_descendants = [False]
    live_pool = LiveResource(pool)
    root_reads = 0

    def _retire_after_the_tick_read() -> None:
        nonlocal root_reads
        root_reads += 1
        if root_reads == 2:  # the opening snapshot, then the tick's root read
            live_pool.client = rotated

    pool.on_fetchrow = _retire_after_the_tick_read
    gen = _generations([lambda: None])

    frames = await _frames(
        await _open_tree(_live_endpoint(pool, LiveResource(gen), resolve_pg_pool=live_pool)),
        limit=10,
    )

    assert [frame.event for frame in frames] == ["terminal", "done"]
    assert pool.liveness_reads == 1, "only the opening liveness read uses the retired pool"
    assert rotated.liveness_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_terminal_message_proves_rest_through_the_live_pool() -> None:
    """The liveness check a terminal message triggers reads the live pool."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    rotated = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    rotated.active_descendants = [False]
    live_pool = LiveResource(pool)

    def _root_terminates() -> dict[str, Any]:
        live_pool.client = rotated
        return _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True)

    gen = _generations([_root_terminates])

    frames = await _frames(
        await _open_tree(_live_endpoint(pool, LiveResource(gen), resolve_pg_pool=live_pool)),
        limit=10,
    )

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert pool.liveness_reads == 0
    assert rotated.liveness_reads == 1


@pytest.mark.asyncio
async def test_tree_stream_close_drain_skips_a_rotation_landing_after_rest() -> None:
    """A rotation after the tree is at rest closes on ``done`` without opening
    a subscription nothing would read."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    gen2 = _generations([])  # must never be minted
    live_redis = LiveResource(None)

    def _rest_then_rotate() -> dict[str, Any]:
        live_redis.client = gen2
        return _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True)

    gen1 = _generations([_rest_then_rotate])
    live_redis.client = gen1

    with structlog.testing.capture_logs() as captured:
        frames = await _frames(await _open_tree(_live_endpoint(pool, live_redis)), limit=10)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert gen2.pubsubs == []
    first = gen1.pubsubs[0]
    assert first.unsubscribed == [], "the retired generation is closed without UNSUBSCRIBE"
    assert first.closed is True
    assert [entry for entry in captured if entry["event"] == "sse-redis-rotation-followed"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "read_error",
    [False, pytest.param(True, marks=pytest.mark.redis)],
    ids=["before-drain", "drain-read-error"],
)
async def test_tree_stream_close_drain_skips_unsubscribe_when_owner_closes(
    read_error: bool,
) -> None:
    """Owner loss during the final drain ends without ``done`` or a retired re-dial."""
    redis_conn_err = redis_connection_error() if read_error else RuntimeError
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    live_redis = LiveResource(None)
    terminal = _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True)

    def _close_owner() -> None:
        live_redis.client = AdminPoolUnavailableError("the client is closed")

    def _rest_then_close() -> dict[str, Any]:
        _close_owner()
        return terminal

    def _fail_drain() -> dict[str, Any]:
        _close_owner()
        raise redis_conn_err("the retired pool refused the drain")

    gen = _generations([terminal, _fail_drain] if read_error else [_rest_then_close])
    live_redis.client = gen

    frames = await _frames(await _open_tree(_live_endpoint(pool, live_redis)), limit=10)

    assert [frame.event for frame in frames] == ["progress", "terminal"]
    assert gen.pubsubs[0].closed is True
    assert gen.pubsubs[0].unsubscribed == []


@pytest.mark.asyncio
async def test_tree_stream_close_drain_treats_host_resolver_error_as_retired() -> None:
    """A non-pool host resolver error during at-rest drain stops draining without aborting ``done``."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    pool.active_descendants = [False]
    live_redis = LiveResource(None)
    terminal = _published(job_id=_ROOT, seq=2, status="succeeded", terminal=True)

    def _rest_then_resolver_raises() -> dict[str, Any]:
        live_redis.client = RuntimeError("resolver closed after tree rested")
        return terminal

    gen = _generations([_rest_then_resolver_raises])
    live_redis.client = gen

    frames = await _frames(await _open_tree(_live_endpoint(pool, live_redis)), limit=10)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert gen.pubsubs[0].closed is True
    assert gen.pubsubs[0].unsubscribed == []


@pytest.mark.asyncio
async def test_tree_stream_cancellation_after_a_rotation_releases_the_slot() -> None:
    """Cancelling a stream that already followed a rotation frees its permit.

    The replacement generation has to be closed and the one-permit budget
    handed back, or every rotation plus disconnect loses a stream's capacity.
    """

    class _BlockedReadPubSub(_ScriptedPubSub):
        """A replacement generation whose read never returns."""

        def __init__(self) -> None:
            super().__init__([])
            self.entered = asyncio.Event()

        async def get_message(
            self,
            *,
            ignore_subscribe_messages: bool = True,
            timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message's signature.
        ) -> Any:
            self.entered.set()
            await asyncio.Event().wait()

    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    blocked = _BlockedReadPubSub()
    gen2 = _generations(blocked, [])
    live_redis = LiveResource(None)

    def _rotate() -> dict[str, Any]:
        live_redis.client = gen2
        return _published(job_id=_CHILD, seq=2, root_job_id=_ROOT)

    gen1 = _generations([_rotate])
    live_redis.client = gen1
    endpoint = _live_endpoint(
        pool, live_redis, max_sse_connections=1, heartbeat=timedelta(seconds=30)
    )

    response = await _open_tree(endpoint)
    frames: list[ServerSentEvent] = []

    async def _consume() -> None:
        async for frame in response.body_iterator:
            frames.append(frame)

    task = asyncio.create_task(_consume())
    try:
        await asyncio.wait_for(blocked.entered.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    assert [frame.event for frame in frames] == ["progress", "progress"]
    assert blocked.closed is True
    assert gen1.pubsubs[0].closed is True
    # The permit came back: the next connection is admitted, not refused 429.
    retried = await _open_tree(endpoint)
    assert retried.status_code == 200
    await _frames(retried, limit=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["no_pool", "closed_owner"])
async def test_tree_stream_ends_when_reconciliation_finds_no_live_pool(failure: str) -> None:
    """A tick with no live pool ends the stream without ``event: done``."""
    pool = _TreePool({_ROOT: _row(status="running", seq=1)})
    live_pool = LiveResource(pool)

    def _pool_goes_away() -> None:
        live_pool.client = (
            AdminPoolUnavailableError("the owner closed") if failure == "closed_owner" else None
        )
        return None

    gen = _generations([_pool_goes_away])

    with structlog.testing.capture_logs() as captured:
        frames = await _frames(
            await _open_tree(_live_endpoint(pool, LiveResource(gen), resolve_pg_pool=live_pool)),
            limit=10,
        )

    assert [frame.event for frame in frames] == ["progress"]
    assert gen.pubsubs[0].closed is True
    unavailable = [
        entry for entry in captured if entry["event"] == "sse-tree-reconcile-unavailable"
    ]
    assert [entry["error_type"] for entry in unavailable] == ["no_live_pool"]


@pytest.mark.asyncio
async def test_tree_stream_opening_liveness_refuses_a_stream_with_no_live_pool() -> None:
    """An opening liveness read with no live pool answers 503 and hands the
    subscription back, the same outage a failed read answers."""
    pool = _TreePool({_ROOT: _row(status="succeeded", seq=2)})
    calls = 0

    def _resolve_pool() -> Any:
        nonlocal calls
        calls += 1
        return pool if calls == 1 else None

    gen = _generations([lambda: None])
    endpoint = _live_endpoint(pool, LiveResource(gen), resolve_pg_pool=_resolve_pool)

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(HTTPException) as exc_info,
    ):
        await _open_tree(endpoint)

    assert exc_info.value.status_code == 503
    assert exc_info.value.detail == "postgres_unavailable"
    assert exc_info.value.headers == {"Retry-After": "2"}
    subscription = gen.pubsubs[0]
    assert subscription.unsubscribed == [_root_topic(), _tree_topic()]
    assert subscription.closed is True
    unavailable = [entry for entry in captured if entry["event"] == "sse-tree-liveness-unavailable"]
    assert [entry["error_type"] for entry in unavailable] == ["no_live_pool"]


class _ManualClock:
    def __init__(self, now: float) -> None:
        self._now = now

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds
