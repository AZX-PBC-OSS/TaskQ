"""A held ``TaskQ`` client as the standalone progress router's resource source.

An embedded host that already holds a ``TaskQ`` client passes it instead of
hand-wiring the pool, Redis handle, readiness check, and schema. The client
owns and rotates those, so the router reads them live and never closes them:
construction reads only ``client.schema``, a closed (or never-opened) client
fails closed on both routes, and an active stream ends without ``done`` the
moment its client goes away.

The pool and pub/sub are doubles of the two external boundaries, so no database
or broker is involved; the client double models the client's accessors across
``open()`` and ``close()``, with the caller-owned Redis shape its own docstring
describes.
"""

from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")
pytest.importorskip("redis.exceptions", reason="the [redis] extra")

import contextlib
import functools
from collections.abc import Callable

import structlog.testing
from fastapi import APIRouter, FastAPI, Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError

from taskq import TaskQ
from taskq.constants import progress_channel
from taskq.exceptions import ClientNotOpenError
from taskq.web._client_wiring import client_pool_resolver, client_redis_resolver
from taskq.web._routing import HeadForGetRoute
from taskq.web.progress import AdminPoolUnavailableError, create_router
from tests._sse_asgi import settled_sse_shutdown_watcher
from tests.web_progress.conftest import (
    HEARTBEAT,
    JOB_ID,
    SCHEMA_LABEL,
    ClientDouble,
    StubPool,
    StubPubSub,
    StubRedis,
    make_progress_event,
    mock_request,
    pg_row,
    redis_progress_msg,
)

pytestmark = [pytest.mark.fastapi]

STATE_PATH = f"/jobs/api/job/{JOB_ID}/state"
STREAM_PATH = f"/jobs/api/job/{JOB_ID}/progress/stream"

_CONFLICTING_ARGUMENTS: tuple[tuple[str, Any], ...] = (
    ("pg_pool", object()),
    ("redis_client", object()),
    ("resolve_pg_pool", object()),
    ("resolve_redis_client", object()),
    ("pool_readiness", object()),
    ("resolve_schema", object()),
)


def _client_http(
    client: Any,
    *,
    max_sse_connections: int | None = None,
    raise_server_exceptions: bool = False,
) -> TestClient:
    """Mount a router wired from *client* and return an HTTP client for it."""
    app = _client_app(client, max_sse_connections=max_sse_connections)
    return TestClient(app, raise_server_exceptions=raise_server_exceptions)


def _client_app(client: Any, *, max_sse_connections: int | None = None) -> FastAPI:
    app = FastAPI()
    app.include_router(
        create_router(
            client=client,
            sse_heartbeat_interval=HEARTBEAT,
            max_sse_connections=max_sse_connections,
        ),
        prefix="/jobs",
    )
    return app


def _client_stream_endpoint(client: Any) -> Callable[..., Any]:
    """The production stream route wired from *client*, for frame-by-frame driving.

    A request would resolve the pool and the Redis client from the client's own
    resolvers; the values passed here are the dependencies' entry values, and the
    route re-resolves both live before it allocates anything.
    """
    router = create_router(client=client, sse_heartbeat_interval=HEARTBEAT, max_sse_connections=5)
    for route in router.routes:
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream"):
            return functools.partial(
                route.endpoint, pg_pool=client.pool, redis_client=None, schema=SCHEMA_LABEL
            )
    raise AssertionError("progress stream route not found")


class _MintingRedis:
    """A Redis double that records the generations a stream minted."""

    def __init__(self, pubsub: StubPubSub) -> None:
        self._pubsub = pubsub
        self.minted: list[StubPubSub] = []

    def pubsub(self) -> StubPubSub:
        self.minted.append(self._pubsub)
        return self._pubsub


@pytest.mark.parametrize(
    ("name", "value"),
    _CONFLICTING_ARGUMENTS,
    ids=[name for name, _ in _CONFLICTING_ARGUMENTS],
)
def test_a_client_is_refused_beside_each_resource_it_supplies(name: str, value: Any) -> None:
    """Every resource parameter is a conflict: the client already supplies it and
    rotates it, so a second live source has no rule to win."""
    with pytest.raises(ValueError, match=name):
        create_router(
            client=ClientDouble(),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the client whose accessors the router reads.
            **{name: value},
        )


def test_every_conflict_is_named_in_one_deterministic_message() -> None:
    """One refusal names all conflicting arguments, in parameter order rather than
    call order, so a host fixes them in one pass."""
    with pytest.raises(ValueError) as excinfo:
        create_router(
            client=ClientDouble(),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the client whose accessors the router reads.
            resolve_pg_pool=object(),
            pool_readiness=object(),
            pg_pool=object(),
        )

    assert "pg_pool, resolve_pg_pool, pool_readiness" in str(excinfo.value)


def test_an_explicit_none_argument_is_omitted_not_a_conflict() -> None:
    """A host forwarding an optional setting passes ``None``, which means "not
    supplied" and so composes with a client."""
    router = create_router(
        client=ClientDouble(),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the client whose accessors the router reads.
        pg_pool=None,
        redis_client=None,
        resolve_pg_pool=None,
        resolve_redis_client=None,
        pool_readiness=None,
        resolve_schema=None,
    )

    assert isinstance(router, APIRouter)


def test_a_client_may_be_wired_before_it_is_opened() -> None:
    """Construction reads the client's schema and nothing else, so a router may be
    built before ``await tq.open()``."""
    client = ClientDouble(
        pool=StubPool(pg_row()),
        redis_client=StubRedis(StubPubSub([])),
    )

    create_router(client=client)  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the client whose accessors the router reads.

    assert client.pg_pool_reads == 0
    assert client.redis_reads == 0


def test_the_real_client_constructs_a_router_before_open() -> None:
    """The public lifecycle contract holds without a client double or live services."""
    client = TaskQ(
        pool=StubPool(pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool is never opened in this lifecycle test.
        enable_redis=False,
        schema=SCHEMA_LABEL,
    )
    app = FastAPI()
    app.include_router(create_router(client=client), prefix="/jobs")
    http = TestClient(app, raise_server_exceptions=False)

    for path in (STATE_PATH, STREAM_PATH):
        response = http.get(path)
        assert response.status_code == 503
        assert response.json() == {"detail": "postgres_unavailable"}
        assert response.headers["retry-after"] == "2"


@pytest.mark.parametrize("resource", ["pool", "redis"])
def test_client_accessors_chain_the_lifecycle_cause(resource: str) -> None:
    """The web refusal retains the ``ClientNotOpenError`` that caused it."""
    client = ClientDouble()
    resolve = client_pool_resolver(client) if resource == "pool" else client_redis_resolver(client)

    with pytest.raises(AdminPoolUnavailableError) as excinfo:
        resolve()

    assert isinstance(excinfo.value.__cause__, ClientNotOpenError)


@pytest.mark.parametrize(("resource", "path"), [("pool", STATE_PATH), ("redis", STREAM_PATH)])
def test_unrelated_client_accessor_errors_are_not_lifecycle_outages(
    resource: str, path: str
) -> None:
    """Only ``ClientNotOpenError`` is translated; other accessor faults propagate."""

    class _FailingClient:
        schema = SCHEMA_LABEL

        @property
        def pg_pool(self) -> Any:
            if resource == "pool":
                raise LookupError("pool accessor failed")
            return StubPool(pg_row())

        @property
        def redis_client(self) -> Any:
            if resource == "redis":
                raise LookupError("redis accessor failed")
            return StubRedis(StubPubSub([]))

    app = FastAPI()
    app.include_router(
        create_router(
            client=_FailingClient()  # pyright: ignore[reportArgumentType]  # Why: duck-typed client exercises the runtime accessor boundary.
        ),
        prefix="/jobs",
    )

    with pytest.raises(LookupError, match=f"{resource} accessor failed"):
        TestClient(app).get(path)


def test_the_auth_gate_is_reported_before_client_wiring_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An app served to anonymous callers is the more serious mistake, so the
    fail-closed auth check answers before any wiring refusal."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")

    with pytest.raises(RuntimeError, match="auth"):
        create_router(
            client=ClientDouble(),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the client whose accessors the router reads.
            pg_pool=object(),
        )


@pytest.mark.parametrize("lifecycle", ["never-opened", "closed"])
def test_a_client_without_an_open_lifecycle_refuses_before_allocating(lifecycle: str) -> None:
    """Both routes answer the database-outage contract with no subscription and no
    SSE permit taken, whether the client was never opened or was closed after
    serving: the router reads the lifecycle per request, not a snapshot."""
    redis = _MintingRedis(StubPubSub([]))
    client = ClientDouble(
        pool=StubPool(pg_row(status="succeeded")),
        redis_client=redis,
        opened=lifecycle == "closed",
    )
    http = _client_http(client, max_sse_connections=1)
    served_while_open = lifecycle == "closed"
    if served_while_open:
        assert http.get(STREAM_PATH).status_code == 200
    client.opened = False

    for path in (STATE_PATH, STREAM_PATH):
        response = http.get(path)
        assert response.status_code == 503, path
        assert response.json() == {"detail": "postgres_unavailable"}
        assert response.headers["retry-after"] == "2"

    assert len(redis.minted) == int(served_while_open), "a refused request must not subscribe"

    # The permit is still free: at a cap of one, a leaked slot would refuse the
    # next stream with 429 instead of serving it.
    client.opened = True
    served = http.get(STREAM_PATH)
    assert served.status_code == 200, served.text


def test_an_open_client_without_redis_serves_state_and_refuses_the_stream() -> None:
    """No Redis configured is a polling deployment, not an outage: polling keeps
    working and the stream names the capability that is missing."""
    client = ClientDouble(
        pool=StubPool(pg_row(progress_seq=7)),
        redis_client=None,
        opened=True,
    )
    http = _client_http(client)

    state = http.get(STATE_PATH)
    assert state.status_code == 200
    assert state.json()["progress_seq"] == 7

    stream = http.get(STREAM_PATH)
    assert stream.status_code == 503
    assert stream.json() == {"error": "redis_not_configured"}
    assert stream.headers["retry-after"] == "2"


@pytest.mark.parametrize(
    "redis_outlives_client", [False, True], ids=["client-owned", "caller-owned"]
)
def test_closing_the_client_ends_an_active_stream_without_done(
    redis_outlives_client: bool,
) -> None:
    """Closing the client mid-stream ends it cleanly without ``event: done``.

    The lifecycle is what the stream serves from, so it ends whether the Redis
    handle goes away with the client or is one the host still owns and keeps
    answering: a stream must not outlive its client merely because a handle it
    was handed is still usable.
    """
    client = ClientDouble(
        pool=StubPool(pg_row(progress_seq=5)),
        redis_client=None,
        opened=True,
    )
    client.serve_redis_while_closed = redis_outlives_client

    def _close_after_the_first_frame() -> None:
        client.opened = False
        return None

    pubsub = StubPubSub(
        [redis_progress_msg(make_progress_event(seq=6)), _close_after_the_first_frame]
    )
    client.redis = StubRedis(pubsub)
    http = _client_http(client)

    response = http.get(STREAM_PATH)

    assert response.status_code == 200, response.text
    assert "id: 6\n" in response.text, "the frame before the close must still be delivered"
    assert "event: done\n" not in response.text
    assert pubsub.closed is True, "the stream must give its subscription back"
    assert pubsub.unsubscribed is False, "a retired owner's pool must not be re-dialled"


def test_client_close_during_session_admission_suppresses_frames() -> None:
    """A close during an async session check wins over the terminal frame awaiting it.

    Admission must not emit a terminal event whose readiness check ran before
    the client closed, and a closed client never emits ``done``.
    """
    client = ClientDouble(
        pool=StubPool(pg_row(status="running", progress_seq=5)),
        redis_client=StubRedis(
            StubPubSub([redis_progress_msg(make_progress_event(seq=6, terminal=True))])
        ),
        opened=True,
    )
    checks = 0

    async def _verify_session(request: Request) -> bool:
        nonlocal checks
        checks += 1
        if checks == 2:
            client.opened = False
        return True

    router = create_router(
        client=client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the held client.
        session_verifier=_verify_session,
        sse_heartbeat_interval=HEARTBEAT,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(STREAM_PATH)

    assert response.status_code == 200, response.text
    assert "event: terminal\n" not in response.text
    assert "event: done\n" not in response.text
    assert "id: 5\n" in response.text


def test_client_close_during_replacement_subscribe_ends_without_done() -> None:
    """Owner loss while a replacement subscribes ends the stream, not with an error."""
    client = ClientDouble(
        pool=StubPool(pg_row(progress_seq=5)),
        redis_client=None,
        opened=True,
    )

    class _ClosingSubscribePubSub(StubPubSub):
        async def subscribe(self, *channels: str | bytes) -> None:
            client.opened = False
            raise RedisConnectionError("the owner closed during replacement subscribe")

    replacement = _ClosingSubscribePubSub([])

    def _rotate_the_clients_redis() -> dict[str, Any]:
        client.redis = StubRedis(replacement)
        return redis_progress_msg(make_progress_event(seq=6))

    retired = StubPubSub([_rotate_the_clients_redis])
    client.redis = StubRedis(retired)
    http = _client_http(client, raise_server_exceptions=True)

    with structlog.testing.capture_logs() as captured:
        response = http.get(STREAM_PATH)

    assert response.status_code == 200, response.text
    assert "id: 6\n" in response.text
    assert "event: done\n" not in response.text
    assert retired.closed is True
    assert replacement.closed is True
    assert [entry for entry in captured if entry["event"] == "sse-redis-resubscribe-failed"] == []


def test_an_active_stream_follows_the_clients_rotated_redis_client() -> None:
    """A rotation the client performed is followed mid-stream: the retired
    generation is closed without ``UNSUBSCRIBE`` and the replacement subscribed,
    so the browser keeps its cursor and its slot."""
    second_pubsub = StubPubSub([redis_progress_msg(make_progress_event(seq=7, terminal=True))])
    client = ClientDouble(
        pool=StubPool(pg_row(progress_seq=5)),
        redis_client=None,
        opened=True,
    )

    def _rotate_the_clients_redis() -> None:
        client.redis = StubRedis(second_pubsub)
        return None

    first_pubsub = StubPubSub(
        [redis_progress_msg(make_progress_event(seq=6)), _rotate_the_clients_redis]
    )
    client.redis = StubRedis(first_pubsub)
    http = _client_http(client)

    with structlog.testing.capture_logs() as captured:
        response = http.get(STREAM_PATH)

    assert response.status_code == 200, response.text
    events = [line for line in response.text.splitlines() if line.startswith("event:")]
    assert events == ["event: progress", "event: progress", "event: terminal", "event: done"]
    assert [line for line in response.text.splitlines() if line.startswith("id:")] == [
        "id: 5",
        "id: 6",
        "id: 7",
    ]

    assert first_pubsub.closed is True
    assert first_pubsub.unsubscribed is False, "the retired generation must not re-dial its pool"
    assert second_pubsub.subscribed_channels == [progress_channel(SCHEMA_LABEL, JOB_ID)]
    assert second_pubsub.unsubscribed is True
    assert second_pubsub.closed is True

    followed = [entry for entry in captured if entry["event"] == "sse-redis-rotation-followed"]
    assert len(followed) == 1
    assert followed[0]["trigger"] == "between_reads"
    assert followed[0]["job_id"] == str(JOB_ID)


@pytest.mark.parametrize(
    "last_event_id",
    [None, 6],
    ids=["opening-snapshot", "reconnect-catch-up"],
)
@pytest.mark.asyncio
async def test_closing_the_client_between_the_terminal_frame_and_done_withholds_done(
    last_event_id: int | None,
) -> None:
    """The completion is withheld when the owner closes after the terminal frame.

    The terminal frame was already read, so it is delivered; ``done`` is the
    stream's claim that it finished the way its owner intended, and a browser
    acts on it by not reconnecting. Closing the client in the window between the
    two leaves the browser reconnecting into the lifecycle 503 instead. Both
    single-job shapes that deliver a terminal frame first are covered: the
    opening snapshot, and the catch-up read after a reconnect.
    """
    client = ClientDouble(
        pool=StubPool(pg_row(status="succeeded", progress_seq=7)),
        redis_client=StubRedis(StubPubSub([])),
        opened=True,
    )
    endpoint = _client_stream_endpoint(client)

    async with settled_sse_shutdown_watcher():
        response = await endpoint(
            job_id=JOB_ID, request=mock_request(), last_event_id=last_event_id
        )
        events: list[str] = []
        async with contextlib.aclosing(response.body_iterator) as body:
            async for frame in body:
                events.append(frame.event)
                client.opened = False

    assert events == ["terminal"]


@pytest.mark.asyncio
async def test_closing_the_client_before_the_completion_only_reply_withholds_done() -> None:
    """A reconnect whose cursor already covers the terminal row still may not be told
    the stream finished once its owner is gone.

    This shape sends no frame before the completion, so the close is applied once
    the stream is open and before its first step.
    """
    client = ClientDouble(
        pool=StubPool(pg_row(status="succeeded", progress_seq=7)),
        redis_client=StubRedis(StubPubSub([])),
        opened=True,
    )
    endpoint = _client_stream_endpoint(client)

    async with settled_sse_shutdown_watcher():
        # The cursor covers the terminal row, so this stream has nothing left to
        # replay and the completion is the only frame it would send.
        response = await endpoint(job_id=JOB_ID, request=mock_request(), last_event_id=7)
        client.opened = False
        async with contextlib.aclosing(response.body_iterator) as body:
            events = [frame.event async for frame in body]

    assert events == []


def test_reopening_the_client_restores_service_without_rewiring() -> None:
    """The resolvers read the client's lifecycle per request, so opening,
    closing, and reopening it needs no second ``create_router`` call."""
    client = ClientDouble(
        pool=StubPool(pg_row(status="succeeded", progress_seq=7)),
        redis_client=StubRedis(StubPubSub([])),
        opened=True,
    )
    http = _client_http(client)

    assert http.get(STATE_PATH).status_code == 200

    client.opened = False
    assert http.get(STATE_PATH).status_code == 503

    client.opened = True
    restored = http.get(STATE_PATH)
    assert restored.status_code == 200
    assert restored.json()["progress_seq"] == 7
    stream = http.get(STREAM_PATH)
    assert stream.status_code == 200
    assert "event: done\n" in stream.text


def test_a_client_composes_with_the_auth_and_stream_options() -> None:
    """The non-resource options keep their meaning beside ``client``: the auth
    dependency guards the routes, per-job authorization runs, and the stream
    re-check and keepalive cadence are wired."""
    authorized: list[UUID] = []

    def _require_session() -> None:
        return None

    async def _authorize(request: Request, job_id: UUID) -> bool:
        authorized.append(job_id)
        return True

    async def _session_verifier(request: Request) -> bool:
        return True

    client = ClientDouble(
        pool=StubPool(pg_row(progress_seq=7)),
        redis_client=StubRedis(
            StubPubSub([redis_progress_msg(make_progress_event(seq=8, terminal=True))])
        ),
        opened=True,
    )

    class _HostRoute(HeadForGetRoute):
        pass

    router = create_router(
        client=client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the held client.
        auth_dependency=_require_session,
        authorize_job=_authorize,
        session_verifier=_session_verifier,
        sse_heartbeat_interval=HEARTBEAT,
        max_sse_connections=2,
        include_in_schema=True,
        route_class=_HostRoute,
    )
    assert all(isinstance(route, _HostRoute) and route.include_in_schema for route in router.routes)
    app = FastAPI()
    app.include_router(router, prefix="/jobs")
    http = TestClient(app, raise_server_exceptions=False)

    state = http.get(STATE_PATH)
    assert state.status_code == 200
    assert state.json()["progress_seq"] == 7
    assert authorized == [JOB_ID]

    stream = http.get(STREAM_PATH)
    assert stream.status_code == 200, stream.text
    assert "event: done\n" in stream.text
    # One authorization per request, plus whatever heartbeat-bounded re-check the
    # stream ran while it was open.
    assert len(authorized) >= 2
    assert set(authorized) == {JOB_ID}
