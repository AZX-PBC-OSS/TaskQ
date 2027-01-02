"""Unit tests for taskq.web.progress SSE bridge and poll-state endpoint.

Uses stub PG and Redis mocks - no testcontainers required.

Strategy
--------
Most tests exercise the generator directly via ``async for`` to avoid blocking
the TestClient with an infinite SSE keepalive loop.  HTTP-layer tests use only
terminal scenarios where the generator exits naturally, or read until a
specific marker and then close the connection.

Rotation and resolver re-invocation under an open stream are pinned in
``tests/web_progress/test_rotation.py``, and a router wired from a held ``TaskQ``
client in ``tests/web_progress/test_client_wiring.py``; this module keeps the
wire format, cursors, polling, authorization, cleanup, and bounded-close
coverage.
"""

import asyncio
import contextlib
import functools
import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any
from unittest.mock import MagicMock

import anyio.to_thread
import asyncpg
import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

import structlog.testing
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from sse_starlette.event import ServerSentEvent

import taskq.web._stream_broker as broker_mod
import taskq.web.progress as progress_mod
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.client._taskq import orjson_response_class
from taskq.constants import progress_channel
from taskq.progress._events import ProgressEvent
from taskq.web._routing import HeadForGetRoute
from taskq.web.progress import (
    AdminPoolUnavailableError,
    _build_progress_router,  # pyright: ignore[reportPrivateUsage]  # Why: unit tests import private symbols to exercise them directly.
    _event_generator,  # pyright: ignore[reportPrivateUsage]  # Why: unit tests import private symbols to exercise them directly.
    _resolve_last_event_id,  # pyright: ignore[reportPrivateUsage]  # Why: unit tests import private symbols to exercise them directly.
    _serialize_progress_state,  # pyright: ignore[reportPrivateUsage]  # Why: unit tests import private symbols to exercise them directly.
    _SyncYieldDependency,  # pyright: ignore[reportPrivateUsage]  # Why: unit tests import private symbols to exercise them directly.
    create_router,
)
from tests._sse_asgi import settled_sse_shutdown_watcher
from tests.web_progress.conftest import EXHAUST as _EXHAUST
from tests.web_progress.conftest import HEARTBEAT as _HEARTBEAT
from tests.web_progress.conftest import JOB_ID as _JOB_ID
from tests.web_progress.conftest import SCHEMA_LABEL as _SCHEMA_LABEL
from tests.web_progress.conftest import StubAcquireCtx as _AcquireCtx
from tests.web_progress.conftest import StubConn as _FakeConn
from tests.web_progress.conftest import StubPool as _StubPool
from tests.web_progress.conftest import StubPubSub as _StubPubSub
from tests.web_progress.conftest import StubRedis as _StubRedis
from tests.web_progress.conftest import asgi_client as _asgi_client
from tests.web_progress.conftest import make_progress_event as _make_event
from tests.web_progress.conftest import mock_request as _mock_request
from tests.web_progress.conftest import pg_row as _pg_row
from tests.web_progress.conftest import redis_progress_msg as _redis_msg

pytestmark = [pytest.mark.fastapi]


# The shared PG, Redis, and envelope doubles live in conftest.py; the aliases
# above keep this module's historical private names reading the same seams.


class _HungPubSub(_StubPubSub):
    """_StubPubSub whose aclose() hangs on a gate (dead broker) and whose
    subscribe() can be made to raise - drives the bounded pubsub-close pins."""

    def __init__(
        self,
        messages: list[dict[str, Any] | object | None],
        *,
        subscribe_error: Exception | None = None,
    ) -> None:
        super().__init__(messages)
        self.aclose_calls = 0
        self._aclose_wait = asyncio.Event()  # never set - aclose() hangs forever
        self._subscribe_error = subscribe_error

    async def subscribe(self, *channels: str | bytes) -> None:
        if self._subscribe_error is not None:
            raise self._subscribe_error
        await super().subscribe(*channels)

    async def aclose(self) -> None:
        self.aclose_calls += 1
        await self._aclose_wait.wait()


class _RaisingPool:
    """Pool stub whose acquire() raises (PG down) - drives the :359 error path."""

    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    def acquire(self, *, timeout: float | None = None) -> Any:
        raise self._exc


def _make_stream_endpoint(
    pg_pool: Any,
    pubsub: _StubPubSub,
    *,
    max_sse_connections: int | None = None,
) -> Callable[..., Awaitable[Any]]:
    """Build the router and return the raw ``progress_stream`` endpoint.

    Driving the handler body directly (instead of via TestClient) lets async
    tests wrap the call in ``asyncio.timeout`` so a hung cleanup fails fast
    instead of blocking a portal thread. *max_sse_connections*
    tightens the stream budget for the admission-sensitive pins.
    """
    redis = _StubRedis(pubsub)
    router = create_router(
        pg_pool,
        redis,
        schema=_SCHEMA_LABEL,
        sse_heartbeat_interval=_HEARTBEAT,
        max_sse_connections=max_sse_connections,
    )
    for route in router.routes:
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream"):
            # The pool, Redis client, and schema are FastAPI dependencies on
            # the endpoint; bind them here as the dependency graph would.
            return functools.partial(
                route.endpoint, pg_pool=pg_pool, redis_client=redis, schema=_SCHEMA_LABEL
            )
    raise AssertionError("progress stream route not found")


def _assert_web_progress_timeout_event(captured: list[dict[str, Any]]) -> None:
    """Pin the bounded-close timeout event and its web-progress label."""
    timeout_events = [e for e in captured if e.get("event") == "redis-teardown-close-timeout"]
    assert len(timeout_events) == 1, f"expected 1 redis timeout event, got {captured!r}"
    assert timeout_events[0].get("label") == "web-progress", (
        f"expected label=web-progress on the timeout event, got {timeout_events[0]!r}"
    )


def _make_app(
    pg_row: dict[str, Any] | None,
    pubsub: _StubPubSub | None,
    *,
    schema: str = _SCHEMA_LABEL,
    heartbeat: timedelta = _HEARTBEAT,
    auth_dependency: Any | None = None,
    archived_row: dict[str, Any] | None = None,
    pool: Any | None = None,
) -> tuple[FastAPI, TestClient]:
    redis_client: _StubRedis | None = _StubRedis(pubsub) if pubsub is not None else None
    effective_pool = pool if pool is not None else _StubPool(pg_row, archived_row=archived_row)
    router = create_router(
        effective_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub satisfies the erased Any boundary at redis_client; pyright cannot verify structural compatibility across Any.
        redis_client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub satisfies the erased Any boundary at redis_client; pyright cannot verify structural compatibility across Any.
        schema=schema,
        auth_dependency=auth_dependency,
        sse_heartbeat_interval=heartbeat,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")
    client = TestClient(app, raise_server_exceptions=False)
    return app, client


async def _drive_generator(
    pg_row: dict[str, Any] | None,
    pubsub: _StubPubSub,
    *,
    schema: str = _SCHEMA_LABEL,
    last_event_id_header: str | None = None,
    last_event_id_param: int | None = None,
    heartbeat: timedelta = _HEARTBEAT,
    max_events: int = 20,
) -> list[ServerSentEvent]:
    from unittest.mock import MagicMock

    mock_request = MagicMock()
    mock_request.headers.get.return_value = last_event_id_header

    resolved_lei = _resolve_last_event_id(mock_request, last_event_id_param)
    channel = progress_channel(schema, _JOB_ID)
    heartbeat_secs = heartbeat.total_seconds()
    pool = _StubPool(pg_row)

    await pubsub.subscribe(channel)

    async with pool.acquire() as conn:
        row = await conn.fetchrow("", _JOB_ID)

    if row is None:
        raise HTTPException(status_code=404, detail="job not found")

    raw_progress_state: Any = row["progress_state"]
    progress_seq: int = row["progress_seq"]
    status: str = row["status"]
    is_terminal = status in TERMINAL_STATUSES
    progress_data = _serialize_progress_state(raw_progress_state)

    results: list[ServerSentEvent] = []
    gen = _event_generator(
        pubsub=pubsub,
        channel=channel,
        job_id=_JOB_ID,
        is_terminal=is_terminal,
        progress_seq=progress_seq,
        progress_data=progress_data,
        resolved_last_event_id=resolved_lei,
        heartbeat_secs=heartbeat_secs,
    )
    try:
        async for sse_event in gen:
            results.append(sse_event)
            if len(results) >= max_events:
                break
    finally:
        await gen.aclose()

    return results


def _encode(sse: ServerSentEvent) -> str:
    return sse.encode().decode("utf-8")


# ── SSE wire format correctness ──────────────────────────────────


@pytest.mark.asyncio
async def test_sse_wire_format() -> None:
    """SSE events must include id:, event:, data:, and blank-line separator."""
    event = _make_event(seq=5)
    pubsub = _StubPubSub([_redis_msg(event), _EXHAUST])
    pg_row = _pg_row(status="running", progress_seq=3)

    results = await _drive_generator(pg_row, pubsub)

    assert len(results) >= 2

    first_raw = _encode(results[0])
    assert "id: 3\n" in first_raw
    assert "event: progress\n" in first_raw
    assert "data: " in first_raw
    assert first_raw.endswith("\n\n")

    data_line = next(line for line in first_raw.splitlines() if line.startswith("data: "))
    json.loads(data_line[len("data: ") :])


# ── Last-Event-ID header takes precedence over query param ───────


@pytest.mark.asyncio
async def test_header_takes_precedence_over_query_param() -> None:
    """Last-Event-ID header wins over ?last_event_id= query param."""
    pg_row = _pg_row(status="running", progress_seq=7, progress_state={"step": 7})
    pubsub = _StubPubSub([_EXHAUST])

    results = await _drive_generator(
        pg_row,
        pubsub,
        last_event_id_header="5",
        last_event_id_param=3,
    )

    assert len(results) >= 1
    first_raw = _encode(results[0])
    assert "id: 7\n" in first_raw
    assert "event: progress\n" in first_raw


def test_malformed_last_event_id_header_is_rejected_with_400() -> None:
    """The server issues integer event ids, so a Last-Event-ID that is not
    one cannot have come from this stream: it is rejected at the boundary
    rather than silently read as 'no cursor' - which would also have
    shadowed a valid ?last_event_id= query parameter."""
    request = MagicMock()
    request.headers.get.return_value = "not-a-sequence"
    with pytest.raises(HTTPException) as info:
        _resolve_last_event_id(request, 3)
    assert info.value.status_code == 400
    assert "Last-Event-ID" in str(info.value.detail)


def test_negative_last_event_id_header_is_rejected_with_400() -> None:
    request = MagicMock()
    request.headers.get.return_value = "-1"
    with pytest.raises(HTTPException) as info:
        _resolve_last_event_id(request, None)
    assert info.value.status_code == 400


def test_well_formed_last_event_id_header_resolves() -> None:
    request = MagicMock()
    request.headers.get.return_value = "12"
    assert _resolve_last_event_id(request, 3) == 12


# ── Query param used when no header ─────────────────────────────


@pytest.mark.asyncio
async def test_query_param_used_when_no_header() -> None:
    """When no Last-Event-ID header, ?last_event_id= query param is used."""
    pg_row = _pg_row(status="running", progress_seq=7, progress_state={"step": 7})
    pubsub = _StubPubSub([_EXHAUST])

    results = await _drive_generator(
        pg_row,
        pubsub,
        last_event_id_header=None,
        last_event_id_param=3,
    )

    assert len(results) >= 1
    first_raw = _encode(results[0])
    assert "id: 7\n" in first_raw


# ── Out-of-domain ?last_event_id= rejected at the boundary ───────


@pytest.mark.parametrize("bad_param", [-1, 99999999999999])
def test_out_of_domain_last_event_id_query_param_rejected_with_400(bad_param: int) -> None:
    """Every id this stream issues is a non-negative int4 sequence number,
    so a ?last_event_id= outside that domain cannot have come from it.
    FastAPI parses the query parameter straight to ``int`` - negatives and
    arbitrary-precision values included - and a huge cursor above every
    future seq would fail the generator's ``seq <= last_emitted_seq`` dedup
    forever: a blackhole stream holding an SSE slot and a pubsub
    subscription for the life of the connection. The query param gets the
    same 400 contract the Last-Event-ID header path serves."""
    request = MagicMock()
    request.headers.get.return_value = None  # no Last-Event-ID header
    with pytest.raises(HTTPException) as info:
        _resolve_last_event_id(request, bad_param)
    assert info.value.status_code == 400
    assert "last_event_id" in str(info.value.detail)


@pytest.mark.parametrize("bad_param", ["-1", "99999999999999"])
def test_out_of_domain_last_event_id_query_param_serves_400(bad_param: str) -> None:
    """The 400 is served on the wire before any pubsub subscription or PG
    work - a rejected cursor allocates nothing, mirroring the header path's
    error shape."""
    pubsub = _StubPubSub([])
    _, client = _make_app(None, pubsub)

    resp = client.get(
        f"/jobs/api/job/{_JOB_ID}/progress/stream", params={"last_event_id": bad_param}
    )

    assert resp.status_code == 400
    assert "last_event_id" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_in_domain_last_event_id_query_param_still_catches_up() -> None:
    """A well-formed ?last_event_id= inside the int4 domain keeps its
    catch-up semantics: the boundary only excludes values the stream can
    never have issued."""
    pg_row = _pg_row(status="succeeded", progress_seq=7, progress_state={"step": 7})
    pubsub = _StubPubSub([_EXHAUST])

    results = await _drive_generator(
        pg_row,
        pubsub,
        last_event_id_header=None,
        last_event_id_param=3,
    )

    first_raw = _encode(results[0])
    assert "id: 7\n" in first_raw
    assert "event: terminal\n" in first_raw


def test_header_still_wins_over_an_out_of_domain_query_param() -> None:
    """Real precedence: the header path validates and returns first, so a
    well-formed header beside an out-of-domain query param is served - the
    param is never consulted, never 400s."""
    request = MagicMock()
    request.headers.get.return_value = "5"
    assert _resolve_last_event_id(request, -1) == 5
    assert _resolve_last_event_id(request, 99999999999999) == 5


def test_malformed_header_still_beats_a_valid_query_param() -> None:
    """And the mirror: a malformed header beside a valid query param still
    400s on the header - the header path owns the request when present."""
    request = MagicMock()
    request.headers.get.return_value = "-1"
    with pytest.raises(HTTPException) as info:
        _resolve_last_event_id(request, 3)
    assert info.value.status_code == 400
    assert "Last-Event-ID" in str(info.value.detail)


# ── No catch-up when progress_seq <= last_event_id ──────────────


@pytest.mark.asyncio
async def test_no_catchup_when_seq_not_advanced() -> None:
    """No catch-up event when progress_seq <= last_event_id."""
    live_event = _make_event(seq=6)
    pubsub = _StubPubSub([_redis_msg(live_event), _EXHAUST])
    pg_row = _pg_row(status="running", progress_seq=3)

    results = await _drive_generator(
        pg_row,
        pubsub,
        last_event_id_param=5,
    )

    assert len(results) >= 1
    first_raw = _encode(results[0])
    assert "id: 6\n" in first_raw

    raw_all = "".join(_encode(r) for r in results)
    assert "id: 3\n" not in raw_all


# ── Duplicate filter (seq <= last_emitted_seq suppressed) ───────


@pytest.mark.asyncio
async def test_duplicate_filter() -> None:
    """Events with seq <= last_emitted_seq are suppressed."""
    pg_row = _pg_row(status="running", progress_seq=5)
    dup_event = _make_event(seq=5)
    new_event = _make_event(seq=6)
    pubsub = _StubPubSub([_redis_msg(dup_event), _redis_msg(new_event), _EXHAUST])

    results = await _drive_generator(pg_row, pubsub)

    raw_all = "".join(_encode(r) for r in results)
    assert raw_all.count("id: 5\n") == 1
    assert "id: 6\n" in raw_all


# ── Terminal event closes stream ────────────────────────────────


@pytest.mark.asyncio
async def test_terminal_event_closes_stream() -> None:
    """Terminal Redis event emits event:terminal + event:done, then generator exits."""
    pg_row = _pg_row(status="running", progress_seq=3)
    terminal_event = _make_event(seq=8, terminal=True)
    pubsub = _StubPubSub([_redis_msg(terminal_event)])

    results = await _drive_generator(pg_row, pubsub)

    raw_all = "".join(_encode(r) for r in results)
    assert "event: terminal\n" in raw_all
    assert "event: done\n" in raw_all

    event_types = [r.event for r in results]
    assert "terminal" in event_types
    assert "done" in event_types
    terminal_idx = event_types.index("terminal")
    done_idx = event_types.index("done")
    assert terminal_idx < done_idx

    done_ev = results[done_idx]
    assert done_ev.id is None
    assert done_ev.data is None


# ── Already-terminal at connect time ─────────────────────────────


@pytest.mark.asyncio
async def test_already_terminal_at_connect_time() -> None:
    """If PG status is terminal: emit event:terminal then event:done then exit."""
    pg_row = _pg_row(status="succeeded", progress_seq=5)
    pubsub = _StubPubSub([])

    results = await _drive_generator(pg_row, pubsub)

    assert len(results) == 2
    assert results[0].event == "terminal"
    assert results[0].id == "5"
    assert results[1].event == "done"
    assert results[1].id is None


# ── Heartbeat comment emitted on real timeout ─────────────────────


@pytest.mark.asyncio
async def test_heartbeat_comment_emitted() -> None:
    """Heartbeat comment emitted when no Redis message arrives within interval."""
    pg_row = _pg_row(status="running", progress_seq=3)
    heartbeat = timedelta(milliseconds=50)
    # Two Nones = two timeouts = two keepalive opportunities, then exhaust
    pubsub = _StubPubSub([None, None, _EXHAUST])

    results = await _drive_generator(pg_row, pubsub, heartbeat=heartbeat)

    keepalive_events = [r for r in results if r.comment == "keepalive"]
    assert len(keepalive_events) >= 1
    ka = keepalive_events[0]
    assert ka.id is None
    assert ka.data is None

    ka_raw = _encode(ka)
    assert ": keepalive" in ka_raw


# ── Job not found → HTTP 404 ─────────────────────────────────────


def test_job_not_found_returns_404() -> None:
    """PG returning no row must produce HTTP 404, not an SSE stream."""
    pubsub = _StubPubSub([])
    _, client = _make_app(None, pubsub)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert resp.status_code == 404


# ── Redis unavailable → HTTP 503 with Retry-After: 2 ───────────


def test_redis_unavailable_returns_503() -> None:
    """When redis_client is None, endpoint must return HTTP 503 with Retry-After."""
    pg_row = _pg_row()
    _, client = _make_app(pg_row, None)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert resp.status_code == 503
    assert resp.headers.get("retry-after") == "2"
    body = resp.json()
    assert body == {"error": "redis_not_configured"}


def test_redis_unavailable_logs_degraded_mode_once_per_router() -> None:
    """The 503 arm is the moment the browser is put into polling mode, so
    the first refused stream logs the degraded mode once (the operator-side
    companion of the factory's ``admin-ui-no-redis-client`` startup
    warning). A per-request warning would be a log flood that gets
    filtered out, which is the same as being silent: later 503s log
    nothing."""
    pg_row = _pg_row()
    _, client = _make_app(pg_row, None)

    with structlog.testing.capture_logs() as logs:
        first = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
        second = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")

    assert first.status_code == 503
    assert second.status_code == 503
    matches = [e for e in logs if e["event"] == "progress-stream-polling-degraded"]
    assert len(matches) == 1, f"exactly one degraded-mode log for the router's lifetime: {logs}"
    assert matches[0]["log_level"] == "warning"
    detail = matches[0].get("detail", "")
    assert "503" in detail and "polling" in detail, (
        "the log must name what happened (the 503) and what the dashboard "
        "does about it (polls the state endpoint)"
    )
    assert "create_router" in detail and "enable_redis=False" in detail, (
        "the log must explain how to enable live SSE progress while noting "
        "that intentional Postgres-only polling needs no action"
    )


def test_redis_unavailable_degraded_latch_is_per_router() -> None:
    """Two standalone routers keep independent degraded-mode log latches."""
    pg_row = _pg_row()
    _, client_a = _make_app(pg_row, None)
    _, client_b = _make_app(pg_row, None)
    url = f"/jobs/api/job/{_JOB_ID}/progress/stream"

    with structlog.testing.capture_logs() as logs:
        for client in (client_a, client_b):
            assert client.get(url).status_code == 503
            assert client.get(url).status_code == 503

    matches = [e for e in logs if e["event"] == "progress-stream-polling-degraded"]
    assert len(matches) == 2, f"exactly one degraded-mode log per router: {logs}"


# ── Conditional poll: the state endpoint's ETag covers status and seq ──


def test_poll_state_answers_304_when_the_client_state_is_current() -> None:
    """Polling is a first-class mode, so the poll is conditional: a client
    that already rendered status and progress_seq sends the exact ETag back
    in ``If-None-Match`` and an unchanged non-terminal tick is answered 304
    with no body at all - the poll cadence never re-downloads data the
    client already has."""
    pg_row = _pg_row(status="running", progress_seq=7)
    _, client = _make_app(pg_row, None)

    fresh = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert fresh.status_code == 200
    assert fresh.headers.get("etag") == '"running:7"', (
        "the validator names both status and progress sequence so a status "
        "transition at an unchanged sequence answers fresh"
    )

    current = client.get(f"/jobs/api/job/{_JOB_ID}/state", headers={"If-None-Match": '"running:7"'})
    assert current.status_code == 304
    assert current.headers.get("etag") == '"running:7"'
    assert current.content == b"", "a 304 must carry no state bytes"

    stale = client.get(f"/jobs/api/job/{_JOB_ID}/state", headers={"If-None-Match": '"running:6"'})
    assert stale.status_code == 200, (
        "a cursor behind the row's seq means the state moved: full answer"
    )

    legacy = client.get(f"/jobs/api/job/{_JOB_ID}/state", headers={"If-None-Match": '"7"'})
    assert legacy.status_code == 200, (
        "a sequence-only validator from an older client fails open to a full answer"
    )


@pytest.mark.parametrize(
    ("previous_status", "current_status"),
    [("scheduled", "pending"), ("pending", "running")],
    ids=["scheduled-to-pending", "pending-to-running"],
)
def test_poll_state_status_transition_at_unchanged_seq_answers_fresh(
    previous_status: str, current_status: str
) -> None:
    """A lifecycle transition that leaves progress_seq unchanged still answers
    200 with the new status and a new ETag: the validator covers status, not
    just the sequence cursor.
    """
    _, previous = _make_app(_pg_row(status=previous_status, progress_seq=7), None)
    prior = previous.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert prior.status_code == 200 and prior.headers.get("etag") == f'"{previous_status}:7"'
    previous.close()

    _, client = _make_app(_pg_row(status=current_status, progress_seq=7), None)
    resp = client.get(
        f"/jobs/api/job/{_JOB_ID}/state",
        headers={"If-None-Match": prior.headers["etag"]},
    )
    assert resp.status_code == 200, (
        "a status change at an unchanged progress_seq must answer 200, not 304"
    )
    assert resp.json()["status"] == current_status
    assert resp.headers.get("etag") == f'"{current_status}:7"'


def test_poll_state_never_304s_a_terminal_row_at_the_same_seq() -> None:
    """A terminal row always answers 200, even when ``If-None-Match`` matches
    its terminal ETag and even though the terminal write leaves the sequence
    where it was. The terminal body is the last body a poll client needs, the
    one download that ends the poll loop."""
    running_row = _pg_row(status="running", progress_seq=7)
    _, client = _make_app(running_row, None)
    fresh = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert fresh.status_code == 200 and fresh.headers.get("etag") == '"running:7"'
    client.close()

    terminal_row = _pg_row(status="succeeded", progress_seq=7)
    _, client = _make_app(terminal_row, None)
    answered = client.get(
        f"/jobs/api/job/{_JOB_ID}/state", headers={"If-None-Match": '"succeeded:7"'}
    )
    assert answered.status_code == 200, (
        "a terminal row at the client's seq must answer 200: the 304 would "
        "hide the terminal transition behind an unchanged cursor and the "
        "poll client would render running forever"
    )
    assert answered.json()["status"] == "succeeded", (
        f"the poll client must download the terminal status, got {answered.json()}"
    )


def test_poll_state_serves_an_archived_terminal_snapshot() -> None:
    """A terminal job pruned to ``jobs_archive`` answers 200 with its
    terminal snapshot instead of 404, and still always answers 200 when the
    conditional header matches."""
    archived_row = _pg_row(status="failed", progress_seq=9, progress_state={"step": 4})
    _, client = _make_app(None, None, archived_row=archived_row)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert resp.status_code == 200
    assert resp.headers.get("etag") == '"failed:9"'
    assert resp.json() == {
        "status": "failed",
        "progress_state": {"step": 4},
        "progress_seq": 9,
    }

    conditional = client.get(
        f"/jobs/api/job/{_JOB_ID}/state", headers={"If-None-Match": '"failed:9"'}
    )
    assert conditional.status_code == 200
    assert conditional.json()["status"] == "failed"


def test_poll_state_200_carries_the_conditional_headers_and_body() -> None:
    """The unconditional answer keeps its body and states the ETag, so a
    client can start conditional polling from its very next tick."""
    pg_row = _pg_row(status="running", progress_seq=9, progress_state={"step": 2})
    _, client = _make_app(pg_row, None)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert resp.status_code == 200
    assert resp.headers.get("etag") == '"running:9"'
    body = resp.json()
    assert body["progress_seq"] == 9
    assert body["progress_state"] == {"step": 2}


@pytest.mark.asyncio
async def test_poll_state_read_is_read_only_bounded_and_maps_a_stalled_fetch_to_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The state read runs in a READ ONLY transaction with a transaction-local
    statement_timeout, and a fetch that outlives the application deadline
    maps to the router's 503 postgres_unavailable contract instead of hanging."""
    transactions: list[bool] = []
    executed: list[tuple[str, tuple[object, ...]]] = []

    class _StalledConnection:
        def transaction(self, *, readonly: bool = False) -> Any:
            transactions.append(readonly)

            class _Txn:
                async def __aenter__(self) -> None:
                    return None

                async def __aexit__(self, *args: object) -> None:
                    return None

            return _Txn()

        async def execute(self, query: str, *args: object) -> str:
            executed.append((query, args))
            return "SELECT 1"

        async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    class _StalledPool:
        def acquire(self, *, timeout: float | None = None) -> Any:
            conn = _StalledConnection()

            class _Ctx:
                async def __aenter__(self) -> _StalledConnection:
                    return conn

                async def __aexit__(self, *args: object) -> None:
                    return None

            return _Ctx()

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    app, _ = _make_app(None, None, pool=_StalledPool())

    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            resp = await client.get(f"/jobs/api/job/{_JOB_ID}/state")

    assert resp.status_code == 503
    assert resp.json() == {"detail": "postgres_unavailable"}
    assert resp.headers["retry-after"] == "2"
    assert transactions == [True], "the state lookup must run in a READ ONLY transaction"
    assert len(executed) == 1
    assert "set_config('statement_timeout'" in executed[0][0]
    assert executed[0][0] == "SELECT set_config('statement_timeout', $1, true)"
    assert executed[0][1] == ("50ms",), "the server-side bound follows the read timeout"


def test_poll_state_propagates_genuine_sql_errors() -> None:
    """A genuine SQL error is a defect and surfaces as 500, never as the
    503 postgres_outage envelope."""

    class _FailingConnection:
        def transaction(self, *, readonly: bool = False) -> Any:
            class _Txn:
                async def __aenter__(self) -> None:
                    return None

                async def __aexit__(self, *args: object) -> None:
                    return None

            return _Txn()

        async def execute(self, query: str, *args: object) -> str:
            return "SELECT 1"

        async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
            raise asyncpg.exceptions.PostgresSyntaxError('syntax error at or near "SELEC"')

    class _FailingPool:
        def acquire(self, *, timeout: float | None = None) -> Any:
            conn = _FailingConnection()

            class _Ctx:
                async def __aenter__(self) -> _FailingConnection:
                    return conn

                async def __aexit__(self, *args: object) -> None:
                    return None

            return _Ctx()

    _, client = _make_app(None, None, pool=_FailingPool())

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert resp.status_code == 500


# ── Subscribe-before-query ordering ─────────────────────────────


@pytest.mark.asyncio
async def test_subscribe_before_query_ordering() -> None:
    """Subscribe-before-query ensures events published during PG read are not lost."""
    # PG returns progress_seq=5.  Redis delivers seq=6 live event.
    # Because subscribe happens before query, seq=6 arrives via pubsub.
    # The dedup filter: snapshot emits seq=5; live seq=6 > 5 → forwarded.
    pg_row = _pg_row(status="running", progress_seq=5)
    live_event = _make_event(seq=6)
    pubsub = _StubPubSub([_redis_msg(live_event), _EXHAUST])

    results = await _drive_generator(pg_row, pubsub)

    raw_all = "".join(_encode(r) for r in results)
    # Snapshot at seq=5 is emitted
    assert "id: 5\n" in raw_all
    # Live event seq=6 is forwarded (not lost)
    assert "id: 6\n" in raw_all

    # Verify subscribe was called (subscribe-before-query contract)
    assert len(pubsub.subscribed_channels) >= 1


# ── Response headers ────────────────────────────────────────────


def test_response_headers() -> None:
    """SSE response must include X-Accel-Buffering: no and Cache-Control: no-cache."""
    pg_row = _pg_row(status="succeeded", progress_seq=1)
    pubsub = _StubPubSub([])
    _, client = _make_app(pg_row, pubsub)

    with client.stream("GET", f"/jobs/api/job/{_JOB_ID}/progress/stream") as resp:
        assert resp.status_code == 200
        assert resp.headers.get("x-accel-buffering") == "no"
        assert resp.headers.get("cache-control") == "no-cache"
        assert "text/event-stream" in resp.headers.get("content-type", "")


# ── Poll-state endpoint ─────────────────────────────────────────────────


def test_poll_state_returns_json() -> None:
    """Poll-state endpoint returns JSON with status, progress_state, progress_seq."""
    pg_row = _pg_row(status="running", progress_seq=3, progress_state={"rows": 100})
    _, client = _make_app(pg_row, None)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "running"
    assert body["progress_seq"] == 3
    assert body["progress_state"] == {"rows": 100}


def test_poll_state_404_when_not_found() -> None:
    """Poll-state endpoint returns 404 when job not found."""
    _, client = _make_app(None, None)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert resp.status_code == 404


# ── orjson response-class wiring (no stdlib json on TaskQ's own routes) ──


def test_poll_state_uses_orjson_response_class() -> None:
    """Poll-state 200 renders through taskq._json (orjson): body equals the
    orjson render of the payload and the application/json content-type and
    200 status are unchanged."""
    pg_row = _pg_row(status="running", progress_seq=3, progress_state={"rows": 100})
    _, client = _make_app(pg_row, None)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/state")
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "application/json"
    expected = orjson_response_class()(
        {"status": "running", "progress_state": {"rows": 100}, "progress_seq": 3}
    ).body
    assert resp.content == expected


@pytest.mark.asyncio
async def test_503_before_sse_uses_orjson_response_class() -> None:
    """Redis-unavailable 503 (before the SSE upgrade) returns the shared
    orjson response class - status, Retry-After and body semantics unchanged."""
    router = create_router(
        _StubPool(_pg_row()),
        None,
        schema=_SCHEMA_LABEL,
        sse_heartbeat_interval=_HEARTBEAT,
    )
    endpoint = next(
        route.endpoint
        for route in router.routes
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream")
    )

    resp = await endpoint(
        job_id=_JOB_ID,
        request=_mock_request(),
        last_event_id=None,
        pg_pool=_StubPool(_pg_row()),
        redis_client=None,
        schema=_SCHEMA_LABEL,
    )

    assert isinstance(resp, orjson_response_class())
    assert resp.status_code == 503
    assert resp.headers["retry-after"] == "2"
    expected_body = orjson_response_class()({"error": "redis_not_configured"}).body
    assert resp.body == expected_body


@pytest.mark.asyncio
async def test_subscribe_failure_503_uses_orjson_response_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Subscribe-failure 503 returns the shared orjson response class -
    status, Retry-After and body semantics unchanged."""
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    pubsub = _HungPubSub([], subscribe_error=ConnectionError("broker down"))
    endpoint = _make_stream_endpoint(_StubPool(_pg_row()), pubsub)

    resp = await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)

    assert isinstance(resp, orjson_response_class())
    assert resp.status_code == 503
    assert resp.headers["retry-after"] == "2"
    expected_body = orjson_response_class()({"error": "redis_not_configured"}).body
    assert resp.body == expected_body


# ── Auth dependency ──────────────────────────────────────────────────────


def test_auth_dependency_enforced() -> None:
    """When auth_dependency raises HTTPException(401), all routes return 401."""

    def _reject() -> None:
        raise HTTPException(status_code=401, detail="Unauthorized")

    pg_row = _pg_row(status="succeeded", progress_seq=1)
    pubsub = _StubPubSub([])
    _, client = _make_app(pg_row, pubsub, auth_dependency=_reject)

    assert client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream").status_code == 401
    assert client.get(f"/jobs/api/job/{_JOB_ID}/state").status_code == 401


# ── Invalid job_id ──────────────────────────────────────────────────────


def test_invalid_job_id_returns_422() -> None:
    """Non-UUID job_id path parameter must produce HTTP 422 (FastAPI validation)."""
    _, client = _make_app(_pg_row(), _StubPubSub([]))

    assert client.get("/jobs/api/job/not-a-uuid/progress/stream").status_code == 422
    assert client.get("/jobs/api/job/not-a-uuid/state").status_code == 422


# ── Invalid schema ───────────────────────────────────────────────────────


def test_invalid_schema_raises_value_error() -> None:
    """create_router must raise ValueError for schema names that fail _IDENT_RE."""
    pool = _StubPool(_pg_row())
    with pytest.raises(ValueError, match="invalid schema identifier"):
        create_router(pool, None, schema="bad schema; DROP TABLE jobs;--")


@pytest.mark.parametrize(
    ("factory_kwargs", "field"),
    [
        ({"sse_heartbeat_interval": timedelta(0)}, "sse_heartbeat_interval"),
        ({"sse_heartbeat_interval": timedelta(seconds=-1)}, "sse_heartbeat_interval"),
        ({"sse_heartbeat_interval": 15}, "sse_heartbeat_interval"),
        ({"sse_heartbeat_interval": None}, "sse_heartbeat_interval"),
        ({"sse_heartbeat_interval": True}, "sse_heartbeat_interval"),
        ({"sse_heartbeat_interval": float("nan")}, "sse_heartbeat_interval"),
        ({"sse_heartbeat_interval": float("inf")}, "sse_heartbeat_interval"),
        ({"max_sse_connections": 0}, "max_sse_connections"),
        ({"max_sse_connections": -1}, "max_sse_connections"),
        ({"max_sse_connections": True}, "max_sse_connections"),
        ({"max_sse_connections": False}, "max_sse_connections"),
        ({"max_sse_connections": 1.5}, "max_sse_connections"),
        ({"max_sse_connections": "5"}, "max_sse_connections"),
        ({"max_sse_connections": float("nan")}, "max_sse_connections"),
        ({"max_sse_connections": float("inf")}, "max_sse_connections"),
        ({"max_sse_connections": 10**1000}, "max_sse_connections"),
    ],
    ids=[
        "heartbeat-zero",
        "heartbeat-negative",
        "heartbeat-non-timedelta",
        "heartbeat-none",
        "heartbeat-boolean",
        "heartbeat-nan",
        "heartbeat-inf",
        "connections-zero",
        "connections-negative",
        "connections-true",
        "connections-false",
        "connections-float",
        "connections-nonnumeric",
        "connections-nan",
        "connections-inf",
        "connections-past-float-range",
    ],
)
def test_create_router_validates_stream_budget_parameters_eagerly(
    factory_kwargs: dict[str, Any], field: str
) -> None:
    """Invalid heartbeat intervals and connection limits raise ValueError
    before the router is built instead of reaching asyncio.Semaphore or a
    zero-length keepalive loop."""
    with pytest.raises(ValueError, match=field):
        create_router(_StubPool(_pg_row()), None, **factory_kwargs)


@pytest.mark.parametrize(
    ("heartbeat", "max_connections"),
    [
        (timedelta(milliseconds=1), 1),
        (timedelta(seconds=15), 50),
        (timedelta(seconds=60), 3),
    ],
    ids=["minimums", "defaults", "heartbeat-cap"],
)
def test_create_router_accepts_valid_stream_budget_parameters(
    heartbeat: timedelta, max_connections: int
) -> None:
    """Positive finite heartbeat intervals and connection limits at least 1
    keep building the router unchanged."""
    router = create_router(
        _StubPool(_pg_row()),
        None,
        sse_heartbeat_interval=heartbeat,
        max_sse_connections=max_connections,
    )

    assert isinstance(router, APIRouter)


def _build_progress_router_with_heartbeat(sse_heartbeat_interval: Any) -> APIRouter:
    """Build the internal progress router with the given heartbeat for validation tests."""
    return _build_progress_router(
        pg_pool=None,
        redis_client=None,
        effective_schema=None,
        auth_dependency=None,
        authorize_job=None,
        sse_heartbeat_interval=sse_heartbeat_interval,
        resolve_pg_pool=None,
        pool_readiness=None,
        resolve_schema=None,
        resolve_redis_client=None,
        include_in_schema=False,
        route_class=HeadForGetRoute,
        resolve_acquire_timeout=lambda _request: 1.0,
        resolve_session_verifier=lambda _request: None,
        resolve_sse_budget=lambda _request: asyncio.Semaphore(1),
        mark_degraded_mode_logged=lambda _request: False,
        mark_not_reinvocable_logged=lambda _request, _kind: False,
        frame_http_exception=None,
    )


@pytest.mark.parametrize(
    "invalid",
    [
        timedelta(0),
        timedelta(seconds=-1),
        15,
        None,
        True,
        float("nan"),
        float("inf"),
    ],
    ids=["zero", "negative", "number", "none", "boolean", "nan", "inf"],
)
def test_build_progress_router_rejects_invalid_heartbeat_eagerly(invalid: Any) -> None:
    """The internal router builder validates its heartbeat before creating
    the router routes, matching the public factory contract."""
    with pytest.raises(ValueError, match="sse_heartbeat_interval"):
        _build_progress_router_with_heartbeat(invalid)


@pytest.mark.parametrize(
    "heartbeat",
    [timedelta(milliseconds=1), timedelta(seconds=15), timedelta(seconds=60)],
    ids=["minimum", "default", "cap"],
)
def test_build_progress_router_accepts_positive_heartbeats(heartbeat: timedelta) -> None:
    """Positive heartbeat intervals keep building the internal router."""
    router = _build_progress_router_with_heartbeat(heartbeat)

    assert isinstance(router, APIRouter)


# ── Deferred pool resolution ────────────────────────────────────────────
#
# A host may construct the progress router before its pool exists and hand
# the pool in per request (the admin router always does, so its deferred and
# ``client=`` wiring reach these routes). No live pool is the same outage a
# dead database is: a 503 with the admin's own ``postgres_unavailable``
# envelope and retry hint, never a 500 and never a stream that starts first.


def test_create_router_requires_a_pool_source() -> None:
    """Neither a constructed pool nor a resolver leaves the routes nothing to
    read, so the factory refuses at construction."""
    with pytest.raises(ValueError, match="pg_pool or resolve_pg_pool"):
        create_router(None, None)


def test_pool_resolver_serves_when_no_pool_was_constructed() -> None:
    """``pg_pool=None`` plus a resolver is the deferred shape: the resolver's
    pool answers the poll-state read."""
    pool = _StubPool(_pg_row(progress_seq=9))

    def resolve_pool(request: Request) -> Any:
        return pool

    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")
    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9


def test_pool_resolver_does_not_close_the_returned_pool() -> None:
    """A pool's own async-context-manager interface is not a resolver yield.

    ``asyncpg.Pool.__aexit__`` closes the pool. A plain resolver returning an
    already-open pool must lend it to the route without entering or closing it.
    """

    class ContextManagerPool(_StubPool):
        closed = False

        async def __aenter__(self) -> Any:
            return self

        async def __aexit__(self, *args: object) -> None:
            self.closed = True

    pool = ContextManagerPool(_pg_row(progress_seq=9))

    def resolve_pool(request: Request) -> Any:
        return pool

    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9
    assert pool.closed is False


def test_pool_resolver_retains_fastapi_dependency_injection() -> None:
    """A resolver remains a real FastAPI dependency, not a one-argument callback.

    Hosts can inject their live pool provider alongside the request; translating
    readiness failures must not bypass that dependency graph.
    """
    pool = _StubPool(_pg_row(progress_seq=9))

    def configured_pool() -> Any:
        return pool

    def resolve_pool(
        request: Request, resolved: Annotated[Any, Depends(configured_pool)] = None
    ) -> Any:
        return resolved

    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")
    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9


def test_pool_resolver_shares_the_request_dependency_cache_with_auth() -> None:
    """A principal shared by authentication and tenant pool selection is resolved once."""
    pool = _StubPool(_pg_row(progress_seq=9))
    resolutions: list[str] = []

    def principal() -> str:
        resolutions.append("resolved")
        return "tenant-principal"

    def authenticate(_principal: Annotated[str, Depends(principal)]) -> None:
        return None

    def resolve_pool(_principal: Annotated[str, Depends(principal)]) -> Any:
        return pool

    router = create_router(
        None,
        None,
        resolve_pg_pool=resolve_pool,
        auth_dependency=authenticate,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 200
    assert resolutions == ["resolved"]


@pytest.mark.asyncio
async def test_later_route_dependencies_are_outside_the_pool_resolver_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pool deadline covers the resolver graph only, not later dependencies."""
    pool = _StubPool(_pg_row(progress_seq=9))

    # Keep pool resolution async so it stays in the event loop with no
    # threadpool dispatch that could trip the 0.1s deadline on a cold run.
    async def resolve_pool(request: Request) -> Any:
        return pool

    def resolve_schema(request: Request) -> str:
        time.sleep(0.15)
        return _SCHEMA_LABEL

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(
        None,
        None,
        resolve_pg_pool=resolve_pool,
        resolve_schema=resolve_schema,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    with structlog.testing.capture_logs() as logs:
        # The outer bound only proves the request cannot hang forever; the 0.1s
        # production deadline (0.05 + 0.05) is what the assertions check. A tight
        # wall-clock bound can fire under loaded runners before the deadline answers.
        async with asyncio.timeout(2.0):
            async with _asgi_client(app) as client:
                response = await client.get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9
    assert [log for log in logs if log["event"] == "progress-pool-resolver-timeout"] == []


@pytest.mark.asyncio
async def test_poll_state_bounds_a_nested_pool_dependency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stalled dependency of the resolver obeys the pool read deadline."""

    async def stalled_pool() -> Any:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    def resolve_pool(resolved: Annotated[Any, Depends(stalled_pool)] = None) -> Any:
        return resolved

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    # The outer bound only proves the request cannot hang forever; the 0.1s
    # production deadline (0.05 + 0.05) is what the assertions check. A tight
    # wall-clock bound can fire under loaded runners before the deadline answers.
    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            response = await client.get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"


@pytest.mark.parametrize("async_resolver", [False, True], ids=["sync", "async"])
def test_pool_resolver_retains_generator_cleanup(async_resolver: bool) -> None:
    """A yield-style resolver still supplies its pool and runs its teardown.

    Hosts use generator dependencies for request-scoped credential or pool
    ownership; bounding the resolver must not turn the generator object into
    the pool or discard the cleanup half of the dependency.
    """
    pool = _StubPool(_pg_row(progress_seq=9))
    lifecycle: list[str] = []

    def sync_resolve_pool(request: Request) -> Any:
        lifecycle.append("enter")
        try:
            yield pool
        finally:
            lifecycle.append("exit")

    async def async_resolve_pool(request: Request) -> Any:
        lifecycle.append("enter")
        try:
            yield pool
        finally:
            lifecycle.append("exit")

    resolve_pool = async_resolve_pool if async_resolver else sync_resolve_pool
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9
    assert lifecycle == ["enter", "exit"]


def test_pool_resolver_remains_dependency_overridable() -> None:
    """The resolver object stays the dependency key FastAPI hosts override."""
    pool = _StubPool(_pg_row(progress_seq=9))

    def unavailable_pool(request: Request) -> Any:
        raise AdminPoolUnavailableError("not ready")

    def override_pool(request: Request) -> Any:
        return pool

    router = create_router(None, None, resolve_pg_pool=unavailable_pool)
    app = FastAPI()
    app.dependency_overrides[unavailable_pool] = override_pool
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")
    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9


def test_overridden_pool_resolver_receives_the_active_request() -> None:
    """A zero-parameter original does not hide the request from its override."""
    pool = _StubPool(_pg_row(progress_seq=9))

    def resolve_pool() -> Any:
        raise AssertionError("the override must replace the original resolver")

    def override_pool(request: Request) -> Any:
        assert request.url.path == f"/jobs/api/job/{_JOB_ID}/state"
        return pool

    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.dependency_overrides[resolve_pool] = override_pool
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")
    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9


def test_overridden_pool_resolver_retains_nested_dependency_injection() -> None:
    """An override can declare its own nested FastAPI dependency graph."""
    pool = _StubPool(_pg_row(progress_seq=9))

    def configured_pool() -> Any:
        return pool

    def resolve_pool(request: Request) -> Any:
        raise AssertionError("the override must replace the original resolver")

    def override_pool(
        request: Request, resolved: Annotated[Any, Depends(configured_pool)] = None
    ) -> Any:
        return resolved

    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.dependency_overrides[resolve_pool] = override_pool
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")
    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9


@pytest.mark.parametrize("async_resolver", [False, True], ids=["sync", "async"])
def test_overridden_pool_resolver_retains_generator_cleanup(async_resolver: bool) -> None:
    """An override keeps FastAPI generator entry and request-scoped teardown."""
    lifecycle: list[str] = []

    class LifetimeCheckingPool(_StubPool):
        def acquire(self, *, timeout: float | None = None) -> Any:
            assert lifecycle == ["enter"]
            return super().acquire(timeout=timeout)

    pool = LifetimeCheckingPool(_pg_row(progress_seq=9))

    def resolve_pool(request: Request) -> Any:
        raise AssertionError("the override must replace the original resolver")

    def sync_override(request: Request) -> Any:
        lifecycle.append("enter")
        try:
            yield pool
        finally:
            lifecycle.append("exit")

    async def async_override(request: Request) -> Any:
        lifecycle.append("enter")
        try:
            yield pool
        finally:
            lifecycle.append("exit")

    override = async_override if async_resolver else sync_override
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.dependency_overrides[resolve_pool] = override
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")
    assert response.status_code == 200
    assert response.json()["progress_seq"] == 9
    assert lifecycle == ["enter", "exit"]


@pytest.mark.asyncio
async def test_poll_state_bounds_an_overridden_pool_resolver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dependency override keeps the same resolver deadline as the original."""

    def resolve_pool(request: Request) -> Any:
        raise AssertionError("the override must replace the original resolver")

    async def stalled_override(request: Request) -> Any:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.dependency_overrides[resolve_pool] = stalled_override
    app.include_router(router, prefix="/jobs")

    # The outer bound only proves the request cannot hang forever; the 0.1s
    # production deadline (0.05 + 0.05) is what the assertions check. A tight
    # wall-clock bound can fire under loaded runners before the deadline answers.
    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            response = await client.get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"


@pytest.mark.asyncio
async def test_stream_entry_bounds_an_overridden_pool_resolver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stream route shares the state route's bounded pool override path."""

    def resolve_pool(request: Request) -> Any:
        raise AssertionError("the override must replace the original resolver")

    async def stalled_override(request: Request) -> Any:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.dependency_overrides[resolve_pool] = stalled_override
    app.include_router(router, prefix="/jobs")

    # The outer bound only proves the request cannot hang forever; the 0.1s
    # production deadline (0.05 + 0.05) is what the assertions check. A tight
    # wall-clock bound can fire under loaded runners before the deadline answers.
    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            response = await client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"


def test_pool_resolver_reporting_no_pool_answers_the_postgres_outage() -> None:
    """A resolver with no pool available answers the machine 503 on both the
    poll endpoint and the stream endpoint, before any subscription is made."""

    def resolve_pool(request: Request) -> None:
        return None

    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")
    client = TestClient(app, raise_server_exceptions=False)

    for path in (
        f"/jobs/api/job/{_JOB_ID}/state",
        f"/jobs/api/job/{_JOB_ID}/progress/stream",
    ):
        response = client.get(path)
        assert response.status_code == 503, path
        assert response.json() == {"detail": "postgres_unavailable"}
        assert response.headers["retry-after"] == "2"


@pytest.mark.asyncio
async def test_poll_state_bounds_deferred_pool_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An async pool resolver is part of the state read's bounded dependency
    path: a resolver that never answers must produce the same retryable 503
    as a stalled fetch rather than parking the request before handler entry."""

    async def resolve_pool(request: Request) -> Any:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    with structlog.testing.capture_logs() as logs:
        # The outer bound only proves the request cannot hang forever; the 0.1s
        # production deadline (0.05 + 0.05) is what the assertions check. A tight
        # wall-clock bound can fire under loaded runners before the deadline answers.
        async with asyncio.timeout(2.0):
            async with _asgi_client(app) as client:
                response = await client.get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"
    timeout_logs = [log for log in logs if log["event"] == "progress-pool-resolver-timeout"]
    assert len(timeout_logs) == 1
    assert timeout_logs[0]["resolver"] == "resolve_pool"
    assert timeout_logs[0]["deadline_secs"] == 0.1


@pytest.mark.asyncio
async def test_a_pre_deadline_pool_resolver_failure_surfaces_as_500() -> None:
    """A resolver raising before the deadline is a genuine fault, not the
    retryable postgres_unavailable envelope, and emits no timeout log."""

    async def failing_pool(request: Request) -> Any:
        raise RuntimeError("resolver failed")

    router = create_router(None, None, resolve_pg_pool=failing_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)  # pyright: ignore[reportArgumentType]  # Why: FastAPI satisfies the ASGI app protocol; pyright's protocol view disagrees.
    with structlog.testing.capture_logs() as logs:
        # The outer bound only proves the request cannot hang forever; a tight
        # wall-clock bound can fire under loaded runners.
        async with asyncio.timeout(2.0):
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                response = await client.get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 500
    assert "postgres_unavailable" not in response.text
    assert [log for log in logs if log["event"] == "progress-pool-resolver-timeout"] == []


@pytest.mark.asyncio
async def test_cancelling_a_request_blocked_in_an_async_pool_resolver_propagates_cancellation() -> (
    None
):
    """Cancelling a request parked in an async pool resolver unwinds as
    CancelledError without logging a resolver timeout."""
    entered = asyncio.Event()

    async def pending_pool(request: Request) -> Any:
        entered.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    router = create_router(None, None, resolve_pg_pool=pending_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    with structlog.testing.capture_logs() as logs:
        async with _asgi_client(app) as client:
            request = asyncio.create_task(client.get(f"/jobs/api/job/{_JOB_ID}/state"))
            try:
                await asyncio.wait_for(entered.wait(), timeout=0.5)
                request.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(request, timeout=0.5)
            finally:
                if not request.done():
                    request.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await request

    assert [log for log in logs if log["event"] == "progress-pool-resolver-timeout"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("yield_resolver", [False, True], ids=["return", "yield"])
async def test_poll_state_bounds_stalled_sync_pool_resolution(
    monkeypatch: pytest.MonkeyPatch,
    yield_resolver: bool,
) -> None:
    """A synchronous resolver must not hold the request past the read deadline.

    FastAPI runs synchronous dependencies in a worker thread. The resolver
    adapter must abandon the caller's wait on deadline rather than deferring
    cancellation until the worker happens to return, including while entering
    a yield-style dependency.
    """
    entered = threading.Event()
    release = threading.Event()
    pool = _StubPool(_pg_row())

    def resolve_pool(request: Request) -> Any:
        entered.set()
        release.wait()
        return pool

    def resolve_yielding_pool(request: Request) -> Any:
        entered.set()
        release.wait()
        yield pool

    resolver = resolve_yielding_pool if yield_resolver else resolve_pool
    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(None, None, resolve_pg_pool=resolver)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            request = asyncio.create_task(client.get(f"/jobs/api/job/{_JOB_ID}/state"))
            try:
                await asyncio.to_thread(entered.wait)
                async with asyncio.timeout(0.5):
                    response = await request
            finally:
                release.set()
                await request

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"


@pytest.mark.asyncio
async def test_a_timed_out_sync_yield_resolver_runs_cleanup_after_late_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Abandoning a threadpool entry must not strand its dependency cleanup."""
    entered = threading.Event()
    release = threading.Event()
    exited = threading.Event()
    pool = _StubPool(_pg_row())

    def resolve_pool(request: Request) -> Any:
        entered.set()
        release.wait()
        try:
            yield pool
        finally:
            exited.set()

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            request = asyncio.create_task(client.get(f"/jobs/api/job/{_JOB_ID}/state"))
            try:
                await asyncio.to_thread(entered.wait)
                async with asyncio.timeout(0.5):
                    response = await request
            finally:
                release.set()
                await request

    assert response.status_code == 503
    assert await asyncio.to_thread(exited.wait, 0.5), (
        "the late threadpool entry yielded its pool without running the dependency's cleanup"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["override", "nested"], ids=["override", "nested"])
async def test_a_timed_out_nested_or_overridden_sync_yield_runs_cleanup_after_late_entry(
    monkeypatch: pytest.MonkeyPatch,
    shape: str,
) -> None:
    """Timed-out synchronous yield overrides and nested dependencies are owned too."""
    entered = threading.Event()
    release = threading.Event()
    exited = threading.Event()
    pool = _StubPool(_pg_row())

    def blocking_pool(request: Request) -> Any:
        entered.set()
        release.wait()
        try:
            yield pool
        finally:
            exited.set()

    if shape == "override":

        def original_pool(request: Request) -> Any:
            raise AssertionError("the override must replace the original resolver")

        router = create_router(None, None, resolve_pg_pool=original_pool)
        app = FastAPI()
        app.dependency_overrides[original_pool] = blocking_pool
    else:

        def resolve_pool(
            request: Request, resolved: Annotated[Any, Depends(blocking_pool)] = None
        ) -> Any:
            return resolved

        router = create_router(None, None, resolve_pg_pool=resolve_pool)
        app = FastAPI()
    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    app.include_router(router, prefix="/jobs")

    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            request = asyncio.create_task(client.get(f"/jobs/api/job/{_JOB_ID}/state"))
            try:
                await asyncio.to_thread(entered.wait)
                async with asyncio.timeout(0.5):
                    response = await request
            finally:
                release.set()
                await request

    assert response.status_code == 503
    assert await asyncio.to_thread(exited.wait, 0.5), (
        "the late sync yield entry yielded its pool without running teardown"
    )


@pytest.mark.asyncio
async def test_sync_yield_dependency_exit_does_not_wait_on_a_saturated_default_limiter() -> None:
    """A synchronous yield dependency's exit runs on its own limiter, so it
    completes even while the default worker limiter is fully held.

    FastAPI uses a per-exit ``CapacityLimiter(1)`` for blocking context
    manager cleanup. The progress router's owned sync-yield adapter must keep
    the same guarantee rather than queueing teardown behind saturated default
    worker capacity.
    """
    limiter = anyio.to_thread.current_default_thread_limiter()
    original_tokens = limiter.total_tokens
    limiter.total_tokens = 1
    hold = threading.Event()
    acquired = asyncio.Event()
    loop = asyncio.get_running_loop()
    exits: list[int] = []
    holder: asyncio.Task[Any] | None = None

    def auth_dependency() -> Any:
        try:
            yield None
        finally:
            exits.append(1)

    def _hold_token() -> None:
        loop.call_soon_threadsafe(acquired.set)
        hold.wait()

    app = FastAPI()
    wrapped_dependency = _SyncYieldDependency(auth_dependency)

    @app.get("/x")
    async def route(
        value: Annotated[Any, Depends(wrapped_dependency)] = None,
    ) -> dict[str, str]:
        nonlocal holder
        acquired.clear()
        holder = asyncio.create_task(anyio.to_thread.run_sync(_hold_token))
        await acquired.wait()
        return {"ok": "yes"}

    completed_while_saturated = False
    response: Any = None
    try:
        async with _asgi_client(app) as client:
            request = asyncio.create_task(client.get("/x"))
            try:
                await asyncio.wait_for(acquired.wait(), timeout=2.0)
                async with asyncio.timeout(2.0):
                    response = await asyncio.shield(request)
                completed_while_saturated = True
            except TimeoutError:
                completed_while_saturated = False
            finally:
                hold.set()
                if holder is not None:
                    await asyncio.gather(holder, return_exceptions=True)
                if response is None:
                    await asyncio.wait_for(asyncio.shield(request), 2.0)
                    response = request.result()
    finally:
        limiter.total_tokens = original_tokens

    assert completed_while_saturated, (
        "the sync-yield dependency's __exit__ waited on the saturated default "
        "thread limiter instead of running on a dedicated exit limiter"
    )
    assert response.status_code == 200
    assert exits == [1]


@pytest.mark.asyncio
async def test_stream_entry_bounds_deferred_pool_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stream route shares the state route's bounded pool-resolver
    dependency, so a resolver that never answers is a retryable 503 before
    Redis setup or any stream allocation."""

    async def resolve_pool(request: Request) -> Any:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.05)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.05)
    router = create_router(None, None, resolve_pg_pool=resolve_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    # The outer bound only proves the request cannot hang forever; the 0.1s
    # production deadline (0.05 + 0.05) is what the assertions check. A tight
    # wall-clock bound can fire under loaded runners before the deadline answers.
    async with asyncio.timeout(2.0):
        async with _asgi_client(app) as client:
            response = await client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"


def test_pool_resolver_admin_unavailable_error_answers_the_postgres_outage() -> None:
    """The admin state's own readiness refusal (a closed ``TaskQ`` client) is
    translated here rather than surfacing as a 500."""

    def _closed_client_pool(request: Request) -> Any:
        raise AdminPoolUnavailableError("the client is closed")

    router = create_router(None, None, resolve_pg_pool=_closed_client_pool)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(f"/jobs/api/job/{_JOB_ID}/state")
    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"


def test_schema_resolver_reaches_the_stream_channel_and_snapshot() -> None:
    """A live schema resolver governs both sides of the stream's opening:
    the Redis subscription and the Postgres snapshot must not retain the
    router's construction-time schema."""
    queries: list[str] = []

    class _RecordingConnection(_FakeConn):
        async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
            queries.append(query)
            return self._row

    class _RecordingPool(_StubPool):
        def acquire(self, *, timeout: float | None = None) -> _AcquireCtx:
            return _AcquireCtx(_RecordingConnection(self._row))

    def resolve_schema(request: Request) -> str:
        return "other_schema"

    pubsub = _StubPubSub([])
    router = create_router(
        _RecordingPool(_pg_row(status="succeeded")),
        _StubRedis(pubsub),
        schema="taskq",
        resolve_schema=resolve_schema,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app).get(f"/jobs/api/job/{_JOB_ID}/progress/stream")

    assert response.status_code == 200, response.text
    assert pubsub.subscribed_channels == [progress_channel("other_schema", _JOB_ID)]
    assert queries == [
        'SELECT progress_state, progress_seq, status FROM "other_schema".jobs WHERE id = $1'
    ]


def test_importing_the_progress_module_pulls_in_no_admin_jinja2_or_ratelimit_modules() -> None:
    """In a fresh interpreter, importing ``taskq.web.progress`` must load zero
    ``taskq.web.admin*``, ``jinja2``, and ``taskq.ratelimit*`` modules so
    standalone progress embeds stay independent of the admin UI and rate-limit
    dependencies."""
    script = (
        "import importlib.util, sys, types\n"
        "spec = importlib.util.find_spec('taskq')\n"
        "assert spec is not None and spec.submodule_search_locations is not None\n"
        "pkg = types.ModuleType('taskq')\n"
        "pkg.__path__ = list(spec.submodule_search_locations)\n"
        "pkg.__package__ = 'taskq'\n"
        "pkg.__spec__ = spec\n"
        "sys.modules['taskq'] = pkg\n"
        "def forbidden_loaded():\n"
        "    return sorted(\n"
        "        name for name in sys.modules\n"
        "        if name == 'taskq.web.admin'\n"
        "        or name.startswith('taskq.web.admin.')\n"
        "        or name == 'jinja2'\n"
        "        or name.startswith('jinja2.')\n"
        "        or name == 'taskq.ratelimit'\n"
        "        or name.startswith('taskq.ratelimit.')\n"
        "    )\n"
        "preloaded = forbidden_loaded()\n"
        "assert not preloaded, f'preloaded before progress import: {preloaded}'\n"
        "import taskq.web.progress\n"
        "loaded = forbidden_loaded()\n"
        "assert not loaded, f'progress module loaded forbidden modules: {loaded}'\n"
    )
    src_dir = str(Path(__file__).resolve().parents[2] / "src")
    env = os.environ.copy()
    existing_pythonpath = env.get("PYTHONPATH")
    env["PYTHONPATH"] = (
        f"{src_dir}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else src_dir
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed argv running a hardcoded introspection script; no untrusted input.
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
    )
    assert result.returncode == 0, f"the progress import boundary broke: {result.stderr}"


# ── Cleanup on disconnect ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_cleanup_called_on_generator_exit() -> None:
    """pubsub.unsubscribe and aclose are called when the generator exits."""
    pg_row = _pg_row(status="succeeded", progress_seq=5)
    pubsub = _StubPubSub([])

    await _drive_generator(pg_row, pubsub)

    assert pubsub.unsubscribed is True
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_generator_releases_sse_slot_only_after_pubsub_cleanup() -> None:
    """A closing stream must not admit its replacement while Redis is still open."""
    from taskq.web._sse_limit import SlotLease

    events: list[str] = []

    class _RecordingPubSub(_StubPubSub):
        async def unsubscribe(self, *channels: str | bytes) -> None:
            events.append("unsubscribe")
            await super().unsubscribe(*channels)

        async def aclose(self) -> None:
            events.append("close")
            await super().aclose()

    semaphore = asyncio.Semaphore(1)
    await semaphore.acquire()
    lease = SlotLease(semaphore, on_release=lambda: events.append("release"))
    pubsub = _RecordingPubSub([])
    generator = _event_generator(
        pubsub=pubsub,
        channel=progress_channel(_SCHEMA_LABEL, _JOB_ID),
        job_id=_JOB_ID,
        is_terminal=True,
        progress_seq=5,
        progress_data="{}",
        resolved_last_event_id=None,
        heartbeat_secs=_HEARTBEAT.total_seconds(),
        sse_slot_semaphore=lease,
    )

    async for _event in generator:
        pass

    assert events == ["unsubscribe", "close", "release"]


@pytest.mark.asyncio
async def test_client_disconnect_during_response_cleans_up_pubsub() -> None:
    """A disconnect after the first frame still unsubscribes and closes Redis."""

    class _YieldingPubSub(_StubPubSub):
        async def get_message(
            self,
            *,
            ignore_subscribe_messages: bool = True,
            timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message.
        ) -> dict[str, Any] | None:
            await asyncio.sleep(0)  # let the ASGI disconnect task run between keepalives
            return None

    pubsub = _YieldingPubSub([])
    app = FastAPI()
    app.include_router(
        create_router(
            _StubPool(_pg_row()),
            _StubRedis(pubsub),
            sse_heartbeat_interval=_HEARTBEAT,
        ),
        prefix="/jobs",
    )
    disconnect = asyncio.Event()

    async def receive() -> dict[str, Any]:
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.body" and message.get("more_body"):
            disconnect.set()

    path = f"/jobs/api/job/{_JOB_ID}/progress/stream"
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"test")],
        "client": ("test", 1234),
        "server": ("test", 80),
    }
    async with asyncio.timeout(2):
        async with settled_sse_shutdown_watcher():
            await app(scope, receive, send)

    assert pubsub.unsubscribed is True
    assert pubsub.closed is True


# ── Reconnect: no catch-up, resume live from cursor ─────────────────────


@pytest.mark.asyncio
async def test_reconnect_no_catchup_resumes_from_cursor() -> None:
    """On reconnect with progress_seq <= last_event_id: no catch-up; live resumes."""
    pg_row = _pg_row(status="running", progress_seq=4)
    live_event = _make_event(seq=6)
    pubsub = _StubPubSub([_redis_msg(live_event), _EXHAUST])

    results = await _drive_generator(pg_row, pubsub, last_event_id_param=5)

    raw_all = "".join(_encode(r) for r in results)
    assert "id: 4\n" not in raw_all
    assert "id: 6\n" in raw_all


# ── Reconnect terminal catch-up closes immediately ───────────────────────


@pytest.mark.asyncio
async def test_reconnect_terminal_catchup_closes_immediately() -> None:
    """On reconnect where PG is terminal and seq advanced: emit terminal+done, close."""
    pg_row = _pg_row(status="succeeded", progress_seq=10)
    pubsub = _StubPubSub([])

    results = await _drive_generator(pg_row, pubsub, last_event_id_param=5)

    assert len(results) == 2
    assert results[0].event == "terminal"
    assert results[0].id == "10"
    assert results[1].event == "done"


# ── _serialize_progress_state branches ───────────────────────────────────


def test_serialize_progress_state_branches() -> None:
    """_serialize_progress_state handles None, str, bytes, and dict inputs."""
    assert _serialize_progress_state(None) == "{}"
    assert _serialize_progress_state("{}") == "{}"
    assert _serialize_progress_state(b'{"k":1}') == '{"k":1}'
    result = _serialize_progress_state({"key": "val"})
    assert json.loads(result) == {"key": "val"}


# ── _resolve_last_event_id header/query priority ──────────────────────────


def test_resolve_last_event_id_priority() -> None:
    """_resolve_last_event_id returns header value over query param."""
    from unittest.mock import MagicMock

    req_with_header = MagicMock()
    req_with_header.headers.get.return_value = "7"
    assert _resolve_last_event_id(req_with_header, 3) == 7

    req_no_header = MagicMock()
    req_no_header.headers.get.return_value = None
    assert _resolve_last_event_id(req_no_header, 3) == 3
    assert _resolve_last_event_id(req_no_header, None) is None


# ── SSE raw passthrough (perf: no pydantic round-trip per client per event) ──
#
# The Redis payload is already exactly ``ProgressEvent.model_dump_json(
# exclude_none=True)`` bytes (progress/_publish.py:78,164), and this generator
# only reads ``seq``/``terminal``. Re-validating and re-serializing per message
# per client is O(clients x events) pydantic work that re-derives bytes the
# channel already carries. These tests pin the passthrough contract: identical
# SSE output, identical malformed-message dispatch.

_GOLDEN_CORPUS: list[ProgressEvent] = [
    # normal progress with all optional fields present
    ProgressEvent(
        v=1,
        kind="progress",
        job_id=_JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=1,
        status="running",
        step=3,
        percent=42.5,
        detail="step 3",
        data={"k": "v", "n": 1.5},
    ),
    # terminal state_change closes the stream
    ProgressEvent(
        v=1,
        kind="state_change",
        job_id=_JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=2,
        status="succeeded",
        terminal=True,
        data={"rows": 42},
    ),
    # all-None optional fields - exclude_none drops them from the wire
    ProgressEvent(
        v=1,
        kind="progress",
        job_id=_JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=3,
        status="running",
    ),
    # unicode round-trips as raw UTF-8 on the wire
    ProgressEvent(
        v=1,
        kind="progress",
        job_id=_JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=4,
        status="running",
        detail="héllo wörld 日本語 🎉",
        data={"emoji": "🚀", "accents": "café"},
    ),
    # float formatting edge cases (0.1, 1e23, integral float)
    ProgressEvent(
        v=1,
        kind="progress",
        job_id=_JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=5,
        status="running",
        percent=0.1,
        data={"f": 0.1, "g": 1e23, "h": -2.5, "i": 3.0},
    ),
    # nested data with a null and a bool
    ProgressEvent(
        v=1,
        kind="progress",
        job_id=_JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=6,
        status="running",
        data={"a": [1, 2, {"b": None, "c": True}], "d": ""},
    ),
    # terminal with a datetime-bearing payload (pydantic ts round-trip)
    ProgressEvent(
        v=1,
        kind="state_change",
        job_id=_JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 6, 15, 12, 30, 45, 123456, tzinfo=UTC),
        seq=7,
        status="succeeded",
        terminal=True,
    ),
]


def _redis_msg_from_event(event: ProgressEvent) -> dict[str, Any]:
    """Redis message shaped exactly as _publish leaves it on the channel."""
    return {
        "type": "message",
        "channel": b"taskq:taskq:progress:" + str(_JOB_ID).encode(),
        "data": event.model_dump_json(exclude_none=True).encode(),
    }


@pytest.mark.asyncio
async def test_sse_stream_does_not_pydantic_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    """The generator must emit the raw Redis payload without a pydantic
    validate→dump round-trip: the wire bytes are already
    ``model_dump_json(exclude_none=True)`` output (progress/_publish.py)."""
    # Terminal events close the stream, so they go last; the assertion is
    # one SSE data event per corpus event + the done signal.
    non_terminal = [e for e in _GOLDEN_CORPUS if not e.terminal]
    terminal = [e for e in _GOLDEN_CORPUS if e.terminal]
    messages = [_redis_msg_from_event(e) for e in [*non_terminal, *terminal]]
    pubsub = _StubPubSub(messages)

    def _boom(*args: object, **kwargs: object) -> None:
        raise AssertionError("model_validate_json must not run on the SSE hot path")

    monkeypatch.setattr(ProgressEvent, "model_validate_json", classmethod(_boom))

    results = await _drive_generator(_pg_row(status="running", progress_seq=0), pubsub)

    # one SSE per corpus event + one done after the terminal event
    data_events = [r for r in results if r.data is not None]
    assert len(data_events) == len(_GOLDEN_CORPUS)
    assert results[-1].event == "done"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source_event",
    _GOLDEN_CORPUS,
    ids=lambda e: f"seq{e.seq}-{'terminal' if e.terminal else 'progress'}",
)
async def test_sse_golden_corpus_passthrough_equivalence(
    source_event: ProgressEvent,
) -> None:
    """For every corpus event the SSE data must be byte-identical to (a) the
    raw published wire bytes and (b) the old validate→dump round-trip -
    proving the passthrough changes nothing on the wire.

    One stream per corpus event: a terminal event legitimately closes the
    stream, so events after a terminal need their own generator to observe.
    The round-trip idempotency asserted here is what makes the passthrough
    equivalent to the old behavior - verified, not assumed.
    """
    pubsub = _StubPubSub([_redis_msg_from_event(source_event)])

    results = await _drive_generator(_pg_row(status="running", progress_seq=0), pubsub)

    data_events = [r for r in results if r.data is not None]
    assert len(data_events) == 2  # PG snapshot (seq 0) + the corpus event
    sse = data_events[-1]

    raw_wire = source_event.model_dump_json(exclude_none=True)
    # (a) raw passthrough: the published bytes are emitted verbatim
    assert sse.data == raw_wire
    # (b) old behavior: validate → dump reproduces the same bytes
    round_tripped = ProgressEvent.model_validate_json(raw_wire).model_dump_json(exclude_none=True)
    assert round_tripped == raw_wire, f"round-trip not idempotent for {source_event.seq}"
    # event name and id derived identically from the envelope
    assert sse.event == ("terminal" if source_event.terminal else "progress")
    assert sse.id == str(source_event.seq)


# Malformed payloads discarded identically by the cheap envelope check and by
# full pydantic validation: unparseable JSON, non-object JSON, and JSON
# objects missing required envelope keys. After each, the next well-formed
# event must still flow - the guard discards and continues.
_MALFORMED_PAYLOADS: list[bytes] = [
    b"not valid json",
    b"[1, 2]",
    b'"a bare string"',
    b"5",
    b"null",
    b"{}",
    b'{"seq": 2}',  # missing kind/job_id/actor/ts/status
    b'{"kind": "progress"}',  # missing seq and the rest
    b'{"kind": "bogus", "job_id": "00000000-0000-0000-0000-000000000001", '
    b'"actor": "a", "ts": "2026-01-01T00:00:00Z", "seq": 2, "status": "running"}',
]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", _MALFORMED_PAYLOADS)
async def test_sse_malformed_payload_discarded_stream_continues(
    payload: bytes,
) -> None:
    """Malformed messages: debug log + discard, stream continues, and the
    guard's dispatch (log event name, fields, level) is unchanged."""
    good = _make_event(seq=3)
    pubsub = _StubPubSub([{"type": "message", "data": payload}, _redis_msg(good), _EXHAUST])

    with structlog.testing.capture_logs() as captured:
        results = await _drive_generator(_pg_row(status="running", progress_seq=0), pubsub)

    data_events = [r for r in results if r.data is not None]
    # PG snapshot (seq 0) + the one good event behind the malformed payload
    assert len(data_events) == 2
    assert json.loads(data_events[-1].data)["seq"] == 3

    malformed_logs = [e for e in captured if e.get("event") == "sse-redis-malformed-message"]
    assert len(malformed_logs) == 1
    assert malformed_logs[0]["log_level"] == "debug"
    assert malformed_logs[0]["job_id"] == str(_JOB_ID)
    assert malformed_logs[0]["channel"] == progress_channel(_SCHEMA_LABEL, _JOB_ID)


@pytest.mark.asyncio
async def test_sse_malformed_message_increments_its_counter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The malformed-message drop carries its counter: a publisher that
    stopped emitting the ProgressEvent envelope (schema change, foreign
    writer on the channel) is visible in the metric stream, not only in
    a debug log that production log levels filter out."""
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    from taskq.testing.otel import counter_value, setup_tracer

    setup_tracer(monkeypatch)
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    counter = provider.get_meter("taskq").create_counter("taskq.sse.malformed_messages", unit="1")
    monkeypatch.setattr(progress_mod, "_sse_malformed_counter", counter)

    good = _make_event(seq=3)
    pubsub = _StubPubSub(
        [
            {"type": "message", "data": b"not valid json"},
            {"type": "message", "data": b"[1, 2]"},
            _redis_msg(good),
            _EXHAUST,
        ]
    )

    results = await _drive_generator(_pg_row(status="running", progress_seq=0), pubsub)

    data_events = [r for r in results if r.data is not None]
    assert len(data_events) == 2, "the stream must continue past the dropped messages"
    assert counter_value(reader, "taskq.sse.malformed_messages") == 2


@pytest.mark.asyncio
async def test_sse_missing_terminal_key_defaults_to_progress() -> None:
    """``terminal`` is optional on the model (default False): an envelope
    without it must emit as a progress event, not be discarded."""
    envelope = {
        "v": 1,
        "kind": "progress",
        "job_id": str(_JOB_ID),
        "actor": "test_actor",
        "ts": "2026-01-01T00:00:00Z",
        "seq": 4,
        "status": "running",
        "step": 2,
    }
    pubsub = _StubPubSub([{"type": "message", "data": json.dumps(envelope).encode()}, _EXHAUST])

    results = await _drive_generator(_pg_row(status="running", progress_seq=0), pubsub)

    data_events = [r for r in results if r.data is not None]
    assert len(data_events) == 2  # snapshot + the envelope
    assert data_events[-1].event == "progress"
    assert data_events[-1].id == "4"
    assert json.loads(data_events[-1].data)["step"] == 2


# ── Bounded pubsub closes ─────────────────────────────────────────
#
# Every pubsub close the SSE bridge initiates (generator finally :233,
# subscribe-failed :342, PG-error :359, 404 :366) is bounded via
# close_redis_bounded - the "every TaskQ-initiated close is bounded" claim
# has no counterexamples. The shrink seam is the broker module's own
# CLOSE_TIMEOUT_SECS global, patched where the close reads it.
# Why the outer asyncio.timeout(5): unguarded each path awaited
# pubsub.aclose() unbounded, so the red state wedges instead of failing fast.


@pytest.mark.asyncio
async def test_generator_finally_bounds_hung_pubsub_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Generator finally (:233): a hung pubsub aclose() is bounded - the
    stream finalizer logs and completes instead of wedging."""
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    terminal_event = _make_event(seq=6, terminal=True)
    pubsub = _HungPubSub([_redis_msg(terminal_event)])

    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(5):
            await _drive_generator(_pg_row(), pubsub)

    assert pubsub.unsubscribed is True  # suppress kept on unsubscribe
    assert pubsub.aclose_calls == 1
    _assert_web_progress_timeout_event(captured)


@pytest.mark.asyncio
async def test_subscribe_failed_bounds_hung_pubsub_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Subscribe-failed path (:342): cleanup after a failed subscribe is
    bounded - the 503 response is returned instead of wedging."""
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    pubsub = _HungPubSub([], subscribe_error=ConnectionError("broker down"))
    endpoint = _make_stream_endpoint(_StubPool(_pg_row()), pubsub)

    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(5):
            response = await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)

    assert response.status_code == 503
    assert pubsub.aclose_calls == 1
    _assert_web_progress_timeout_event(captured)


@pytest.mark.asyncio
async def test_pg_error_bounds_hung_pubsub_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PG-error path (:359): cleanup is bounded and the original PG error is
    re-raised (bounded cleanup must not mask the primary exception)."""
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    pubsub = _HungPubSub([])
    endpoint = _make_stream_endpoint(_RaisingPool(ConnectionError("pg down")), pubsub)

    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(5):
            with pytest.raises(ConnectionError, match="pg down"):
                await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)

    assert pubsub.unsubscribed is True
    assert pubsub.aclose_calls == 1
    _assert_web_progress_timeout_event(captured)


@pytest.mark.asyncio
async def test_job_not_found_bounds_hung_pubsub_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """404 path (:366): cleanup is bounded and the 404 HTTPException is
    raised instead of wedging."""
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    pubsub = _HungPubSub([])
    endpoint = _make_stream_endpoint(_StubPool(None), pubsub)

    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(5):
            with pytest.raises(HTTPException) as exc_info:
                await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)

    assert exc_info.value.status_code == 404
    assert pubsub.unsubscribed is True
    assert pubsub.aclose_calls == 1
    _assert_web_progress_timeout_event(captured)


@pytest.mark.asyncio
async def test_pre_response_cleanup_bounds_hung_pubsub_unsubscribe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed snapshot still re-raises its own error after bounded broker cleanup."""

    class _BlockedUnsubscribePubSub(_StubPubSub):
        def __init__(self) -> None:
            super().__init__([])
            self.allow_unsubscribe = asyncio.Event()
            self.close_finished = asyncio.Event()

        async def unsubscribe(self, *channels: str | bytes) -> None:
            await self.allow_unsubscribe.wait()

        async def aclose(self) -> None:
            await super().aclose()
            self.close_finished.set()

    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    pubsub = _BlockedUnsubscribePubSub()
    endpoint = _make_stream_endpoint(_RaisingPool(ConnectionError("pg down")), pubsub)

    try:
        async with asyncio.timeout(5.0):
            with pytest.raises(ConnectionError, match="pg down"):
                await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)
    finally:
        # Always settle cleanup, including when the assertion above timed out.
        pubsub.allow_unsubscribe.set()
        await asyncio.wait_for(pubsub.close_finished.wait(), timeout=5.0)

    assert pubsub.closed is True


# ── A cancellation between subscribe and the response ──────────────


class _BlockedFirstSubscribePubSub(_StubPubSub):
    """PubSub double whose first ``subscribe`` parks until cancelled: the
    broker-slow-to-accept shape. Later subscribes behave normally."""

    def __init__(self, messages: list[dict[str, Any] | object | None]) -> None:
        super().__init__(messages)
        self.entered = asyncio.Event()
        self._blocked = False

    async def subscribe(self, *channels: str | bytes) -> None:
        # One-shot by flag, not by ``subscribed_channels``: a cancelled first
        # subscribe never records its channel, so a channel-count guard would
        # park every later subscribe too and the retry could never proceed.
        if not self._blocked:
            self._blocked = True
            self.entered.set()
            await asyncio.Event().wait()  # parks until the cancellation lands
        await super().subscribe(*channels)


class _BlockedFirstCheckoutPool(_StubPool):
    """Pool double whose first checkout parks until cancelled: the
    pool-slow-to-acquire shape. Later checkouts behave normally."""

    def __init__(self, row: dict[str, Any] | None) -> None:
        super().__init__(row)
        self.entered = asyncio.Event()
        self._checkouts = 0

    def acquire(self, *, timeout: float | None = None) -> Any:
        self._checkouts += 1
        if self._checkouts == 1:
            return _BlockedAcquireCtx(self.entered, self._row)
        return super().acquire(timeout=timeout)


class _BlockedAcquireCtx:
    """Checkout context whose ``__aenter__`` parks until cancelled."""

    def __init__(self, entered: asyncio.Event, row: dict[str, Any] | None) -> None:
        self._entered = entered
        self._row = row

    async def __aenter__(self) -> Any:
        self._entered.set()
        await asyncio.Event().wait()  # parks until the cancellation lands
        raise AssertionError(
            "unreachable"
        )  # pragma: no cover  # Why: the await above only returns by cancellation.

    async def __aexit__(self, *args: object) -> None:
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "blocking_step",
    ["subscribe", "pool_checkout"],
)
async def test_cancellation_between_subscribe_and_response_gives_pubsub_and_slot_back(
    blocking_step: str,
) -> None:
    """A cancellation landing while the handler is still building the stream
    (a broker slow to accept the subscribe, a pool slow to check out) must
    give the pubsub subscription and the SSE slot back: the BaseException
    arms run the bounded cleanup and re-raise, where an Exception-only arm
    would skip the subscription cleanup and strand a broker subscription
    per cancelled request."""
    if blocking_step == "subscribe":
        blocking_pubsub = _BlockedFirstSubscribePubSub([])
        pubsub: _StubPubSub = blocking_pubsub
        pool = _StubPool(_pg_row())
        blocker = blocking_pubsub.entered
    else:
        pubsub = _StubPubSub([])
        blocking_pool = _BlockedFirstCheckoutPool(_pg_row())
        pool = blocking_pool
        blocker = blocking_pool.entered

    endpoint = _make_stream_endpoint(pool, pubsub, max_sse_connections=1)
    task = asyncio.create_task(
        endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)
    )
    try:
        await asyncio.wait_for(blocker.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert pubsub.unsubscribed is True, (
            f"cancellation during {blocking_step} leaked the Redis pubsub subscription"
        )
        assert pubsub.closed is True, (
            f"cancellation during {blocking_step} failed to close the Redis pubsub"
        )
        # The sole SSE permit came back with the subscription: the mount's
        # budget admits the next stream at the limit of one. A leaked permit
        # would answer 429 here, before the handler runs.
        retried = await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)
        assert retried.status_code == 200, (
            f"cancellation during {blocking_step} leaked the SSE slot"
        )
    finally:
        task.cancel()
        # Only the task's own cancellation is contained here: any other
        # exception out of the endpoint must fail the test loudly.
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_repeat_cancellation_during_pre_response_cleanup_still_closes_pubsub() -> None:
    """A second cancel during cleanup must not strand the broker subscription."""

    class _GatedUnsubscribePubSub(_StubPubSub):
        def __init__(self) -> None:
            super().__init__([])
            self.unsubscribe_started = asyncio.Event()
            self.allow_unsubscribe = asyncio.Event()
            self.close_finished = asyncio.Event()

        async def unsubscribe(self, *channels: str | bytes) -> None:
            self.unsubscribe_started.set()
            await self.allow_unsubscribe.wait()
            await super().unsubscribe(*channels)

        async def aclose(self) -> None:
            await super().aclose()
            self.close_finished.set()

    pubsub = _GatedUnsubscribePubSub()
    pool = _BlockedFirstCheckoutPool(_pg_row())
    endpoint = _make_stream_endpoint(pool, pubsub, max_sse_connections=1)
    task = asyncio.create_task(
        endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)
    )
    try:
        await asyncio.wait_for(pool.entered.wait(), timeout=2.0)
        task.cancel()
        await asyncio.wait_for(pubsub.unsubscribe_started.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        pubsub.allow_unsubscribe.set()
        await asyncio.wait_for(pubsub.close_finished.wait(), timeout=5.0)
        # The permit came back with the subscription: the same mount's budget
        # admits another stream.
        retried = await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)
        assert retried.status_code == 200, "repeat cancellation leaked the SSE slot"
    finally:
        pubsub.allow_unsubscribe.set()
        # Settle cleanup on abnormal exit too, so a detached shielded close
        # task cannot leak at loop teardown.
        if pubsub.unsubscribe_started.is_set():
            await asyncio.wait_for(pubsub.close_finished.wait(), timeout=5.0)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


# ── Post-subscribe snapshot region gives the subscription back ────


class _SpyClosePubSub(_StubPubSub):
    """_StubPubSub spy: counts unsubscribe/aclose without hanging - drives
    the post-subscribe snapshot region's cleanup pin."""

    def __init__(self, messages: list[dict[str, Any] | object | None]) -> None:
        super().__init__(messages)
        self.unsubscribe_calls = 0
        self.aclose_calls = 0

    async def unsubscribe(self, *channels: str | bytes) -> None:
        self.unsubscribe_calls += 1
        await super().unsubscribe(*channels)

    async def aclose(self) -> None:
        self.aclose_calls += 1


@pytest.mark.asyncio
async def test_snapshot_serialize_error_gives_the_subscription_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Post-subscribe snapshot region (:816): a raise between the PG row and
    the EventSourceResponse construction - a host-installed custom jsonb
    codec raising through _serialize_progress_state, unreachable with stock
    codecs - must give the pubsub subscription back, the same doctrine the
    503/PG-error/404 arms obey. Without it the outer slot release strands
    the broker subscription until GC."""

    def _raising_serialize(progress_state: Any) -> str:
        raise ValueError("custom jsonb codec boom")

    monkeypatch.setattr(progress_mod, "_serialize_progress_state", _raising_serialize)
    pubsub = _SpyClosePubSub([])
    endpoint = _make_stream_endpoint(_StubPool(_pg_row()), pubsub)

    with pytest.raises(ValueError, match="custom jsonb codec boom"):
        await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)

    assert pubsub.unsubscribe_calls == 1
    assert pubsub.aclose_calls == 1


def test_snapshot_serialize_error_serves_500_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On the wire the same raise is a 500 (raise_server_exceptions=False),
    and the subscription is still given back - cleanup is not skipped
    because the client sees a plain error page."""

    def _raising_serialize(progress_state: Any) -> str:
        raise ValueError("custom jsonb codec boom")

    monkeypatch.setattr(progress_mod, "_serialize_progress_state", _raising_serialize)
    pubsub = _SpyClosePubSub([])
    _, client = _make_app(_pg_row(), pubsub)

    resp = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")

    assert resp.status_code == 500
    assert pubsub.unsubscribe_calls == 1
    assert pubsub.aclose_calls == 1
    client.close()
