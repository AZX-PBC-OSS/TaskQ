"""Pytest fixtures and shared helpers for the taskq.web.progress test suite.

Pytest discovers conftest.py fixtures in the test file's directory and all
parent directories.  Test modules inside ``tests/web_progress/`` automatically
see every fixture defined here.

The SSE-driving helpers own the sse-starlette shutdown-watcher lifecycle
in-call (``tests/_sse_asgi``); no fixture here cleans up loop tasks. A
teardown-time join lands after the leak guard's call-end snapshot, the
too-late position the in-call settle replaced, so this module keeps the
environment fixture, the shared ASGI client helper, and the doubles the
stream suites share.

The doubles are ordinary objects rather than fixtures because the tests build
them mid-test (a rotation is scripted into one) and inspect their state after
the stream ends: a PostgreSQL pool answering one fixed row per checkout, a
redis PubSub serving a scripted message list, the Redis client that mints one,
the progress-envelope builders, one scripted pub/sub per Redis generation, and
a ``TaskQ`` client double for the routers wired with ``client=``.
"""

import contextlib
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import UUID

import httpx
import pytest

from taskq.constants import progress_channel
from taskq.exceptions import ClientNotOpenError
from taskq.progress._events import ProgressEvent

# ── Shared helpers ────────────────────────────────────────────────────────

SCHEMA_LABEL = "taskq"
JOB_ID = UUID("00000000-0000-0000-0000-000000000001")
HEARTBEAT = timedelta(milliseconds=10)


@contextlib.asynccontextmanager
async def asgi_client(app: Any) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Open an in-process ``httpx.AsyncClient`` against *app* over ASGI."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


class StubTransaction:
    """Minimal asyncpg transaction duck type recording the readonly flag."""

    def __init__(self, *, readonly: bool = False) -> None:
        self.readonly = readonly

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None


class StubConn:
    def __init__(
        self,
        row: dict[str, Any] | None,
        archived_row: dict[str, Any] | None = None,
    ) -> None:
        self._row = row
        self._archived_row = archived_row

    def transaction(self, *, readonly: bool = False) -> StubTransaction:
        return StubTransaction(readonly=readonly)

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        return self._archived_row if "jobs_archive" in query else self._row

    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"


class StubAcquireCtx:
    def __init__(self, conn: StubConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> StubConn:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class StubPool:
    """A PostgreSQL pool double answering one fixed row per checkout."""

    def __init__(
        self,
        row: dict[str, Any] | None,
        *,
        archived_row: dict[str, Any] | None = None,
    ) -> None:
        self._row = row
        self._archived_row = archived_row

    def acquire(self, *, timeout: float | None = None) -> StubAcquireCtx:
        return StubAcquireCtx(StubConn(self._row, self._archived_row))


def pg_row(
    *,
    status: str = "running",
    progress_seq: int = 5,
    progress_state: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "status": status,
        "progress_seq": progress_seq,
        "progress_state": progress_state or {"step": 1},
    }


def make_progress_event(
    *,
    seq: int,
    terminal: bool = False,
    step: int = 1,
) -> ProgressEvent:
    return ProgressEvent(
        v=1,
        kind="progress" if not terminal else "state_change",
        job_id=JOB_ID,
        actor="test_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=seq,
        status="succeeded" if terminal else "running",
        step=step,
        percent=float(step * 10),
        terminal=terminal,
    )


def redis_progress_msg(event: ProgressEvent) -> dict[str, Any]:
    """The pub/sub frame redis-py delivers for *event* on the job's channel."""
    return {
        "type": "message",
        "channel": progress_channel(SCHEMA_LABEL, JOB_ID).encode(),
        "data": event.model_dump_json(exclude_none=True).encode(),
    }


EXHAUST = object()


class StubPubSub:
    """Minimal redis PubSub duck-type for unit tests.

    ``messages`` is a list of items:
      - ``dict`` - a Redis message returned by get_message
      - ``None`` - simulate a timeout (keepalive emitted)
      - a callable - run it and return its result, the seam a rotation test
        uses to move the live generation between reads
      - ``EXHAUST`` - signals end-of-stream: subsequent calls return None
    """

    def __init__(self, messages: list[Any]) -> None:
        self._messages = list(messages)
        self._pos = 0
        self.subscribed_channels: list[str | bytes] = []
        self.unsubscribed = False
        self.closed = False

    async def subscribe(self, *channels: str | bytes) -> None:
        self.subscribed_channels.extend(channels)

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message signature; not a missing asyncio.timeout pattern.
    ) -> dict[str, Any] | None:
        if self._pos < len(self._messages):
            item = self._messages[self._pos]
            self._pos += 1
            if item is EXHAUST:
                return None
            result: dict[str, Any] | None = cast("Any", item() if callable(item) else item)
            return result
        return None

    async def unsubscribe(self, *channels: str | bytes) -> None:
        self.unsubscribed = True

    async def aclose(self) -> None:
        self.closed = True


class StubRedis:
    """A Redis client double minting the one pub/sub it was given."""

    def __init__(self, pubsub: StubPubSub) -> None:
        self._pubsub = pubsub

    def pubsub(self) -> StubPubSub:
        return self._pubsub


def mock_request() -> MagicMock:
    """A request double whose header lookup finds no Last-Event-ID."""
    request = MagicMock()
    request.headers.get.return_value = None  # no Last-Event-ID header
    return request


class ScriptedGenerations:
    """A Redis client double minting one scripted pub/sub per generation.

    *pubsub_factory* builds a generation's pub/sub from its script (the
    messages that generation serves); an entry may also be a ready pub/sub for
    a generation that needs its own lifecycle hooks. Minting one generation
    more than the double was given fails the test: it means a stream
    subscribed a generation that should have been superseded.
    """

    def __init__(self, pubsub_factory: Callable[[list[Any]], Any], *generations: Any) -> None:
        self._pubsub_factory = pubsub_factory
        self._generations = list(generations)
        self.pubsubs: list[Any] = []

    def pubsub(self) -> Any:
        index = len(self.pubsubs)
        assert index < len(self._generations), (
            f"the stream minted generation {index + 1} but only "
            f"{len(self._generations)} were scripted"
        )
        generation = self._generations[index]
        pubsub = self._pubsub_factory(generation) if isinstance(generation, list) else generation
        self.pubsubs.append(pubsub)
        return pubsub


class LiveResource:
    """The host resolver behind one stream, holding the resource it reports.

    Rotating means assigning ``client``: another resource (a Redis client, a
    PostgreSQL pool), ``None`` for a host that reports none, or an exception
    instance, which the resolver raises (a closed owner's
    ``AdminPoolUnavailableError``).
    """

    def __init__(self, client: Any) -> None:
        self.client = client

    def __call__(self) -> Any:
        if isinstance(self.client, BaseException):
            raise self.client
        return self.client


class ClientDouble:
    """A ``TaskQ`` client double for a router wired with ``client=``.

    Its accessors answer the handles assigned to it, so a rotation is an
    assignment, and they refuse exactly as the real client does once it is
    closed: ``ClientNotOpenError``, raised before anything is returned.

    ``serve_redis_while_closed`` models the caller-owned Redis shape, where the
    handle outlives the client: every other accessor of the closed client still
    refuses while ``redis_client`` keeps answering.
    """

    def __init__(
        self,
        *,
        schema: str = SCHEMA_LABEL,
        pool: Any = None,
        redis_client: Any = None,
        opened: bool = False,
    ) -> None:
        self.schema = schema
        self.pool = pool
        self.redis = redis_client
        self.opened = opened
        self.serve_redis_while_closed = False
        self.pg_pool_reads = 0
        self.redis_reads = 0

    @property
    def pg_pool(self) -> Any:
        if not self.opened:
            raise ClientNotOpenError("TaskQ is not open. Call 'await tq.open()'")
        self.pg_pool_reads += 1
        return self.pool

    @property
    def redis_client(self) -> Any:
        if not (self.opened or self.serve_redis_while_closed):
            raise ClientNotOpenError("TaskQ is not open. Call 'await tq.open()'")
        self.redis_reads += 1
        return self.redis


def redis_connection_error() -> type[Exception]:
    """Return ``redis.exceptions.ConnectionError`` lazily for ``@pytest.mark.redis`` tests."""
    exc_cls: type[Exception] = pytest.importorskip(
        "redis.exceptions", reason="the [redis] extra"
    ).ConnectionError
    return exc_cls


# ── Autouse fixtures ──────────────────────────────────────────────────────


@pytest.fixture(autouse=True)
def _dev_env(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture consumed by test runner via parameter injection.
    """Set TASKQ_ENVIRONMENT=dev for all web_progress tests so
    create_router's fail-closed auth check does not raise.

    These tests exercise SSE mechanics (subscribe-before-query, reconnect,
    keepalives, teardown, connection caps) against stub pools and pubsubs -
    none of them assert on authentication, and mounting the router is a
    prerequisite for all of them. The gate itself has its own test file
    (test_auth_gate.py), whose non-dev cases override this with their own
    monkeypatch.setenv, exactly as the web_admin suite's equivalent fixture
    allows.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
