"""Rotation of the live Redis and PostgreSQL resources under an active stream.

A credential rotation (``TaskQ.reload_credentials()``, or any host that swaps
the client its resolver reports) replaces a stream's Redis client out from
under it. The stream's broker follows the live client before every read, and on
a driver error raised by one, so an open browser stream keeps receiving frames
instead of staying pinned to a retired pool. These pins drive the production
route with a resolver the test rotates between reads.

Resolver binding lives here too: whether a host resolver may be re-invoked
after FastAPI's dependency graph has closed is what decides if a stream can
follow a rotation at all, so the shapes that bind and the ones that refuse are
pinned next to the behaviour they enable.
"""

import asyncio
import contextlib
import functools
from collections.abc import Awaitable, Callable
from typing import Annotated, Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

import structlog.testing
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from sse_starlette.event import ServerSentEvent

import taskq.web._stream_broker as broker_mod
import taskq.web.progress as progress_mod
from taskq.constants import progress_channel
from taskq.web.progress import AdminPoolUnavailableError, create_router
from tests.web_progress.conftest import EXHAUST as _EXHAUST
from tests.web_progress.conftest import HEARTBEAT as _HEARTBEAT
from tests.web_progress.conftest import JOB_ID as _JOB_ID
from tests.web_progress.conftest import SCHEMA_LABEL as _SCHEMA_LABEL
from tests.web_progress.conftest import (
    LiveResource,
    ScriptedGenerations,
)
from tests.web_progress.conftest import StubPool as _StubPool
from tests.web_progress.conftest import StubPubSub as _StubPubSub
from tests.web_progress.conftest import StubRedis as _StubRedis
from tests.web_progress.conftest import make_progress_event as _make_event
from tests.web_progress.conftest import mock_request as _mock_request
from tests.web_progress.conftest import pg_row as _pg_row
from tests.web_progress.conftest import redis_connection_error as _redis_connection_error
from tests.web_progress.conftest import redis_progress_msg as _redis_msg

pytestmark = [pytest.mark.fastapi]

# The shared rotation doubles (tests/web_progress/conftest.py), bound to this
# module's scripted pub/sub: one Redis generation per scripted pub/sub.
_GenerationRedis = functools.partial(ScriptedGenerations, _StubPubSub)
_LiveRedis = LiveResource


class _UnmintedRedis:
    """A generation the stream must never subscribe, recorded if it tries."""

    def __init__(self) -> None:
        self.pubsub_calls = 0

    def pubsub(self) -> Any:
        self.pubsub_calls += 1
        raise AssertionError("the stream subscribed a generation that was already superseded")


def _live_stream_endpoint(
    live: Callable[..., Any],
    *,
    max_sse_connections: int | None = None,
    **router_kwargs: Any,
) -> Callable[..., Awaitable[Any]]:
    """The production stream route with *live* as its re-invocable Redis resolver."""
    stub_pool = _StubPool(_pg_row())
    router = create_router(
        stub_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the pool the route reads.
        None,
        schema=_SCHEMA_LABEL,
        resolve_redis_client=live,
        sse_heartbeat_interval=_HEARTBEAT,
        max_sse_connections=max_sse_connections,
        **router_kwargs,
    )
    for route in router.routes:
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream"):
            # The Redis dependency's entry value is None: the route re-resolves
            # the live client before it allocates anything.
            return functools.partial(
                route.endpoint, pg_pool=stub_pool, redis_client=None, schema=_SCHEMA_LABEL
            )
    raise AssertionError("progress stream route not found")


async def _open_stream(
    endpoint: Callable[..., Awaitable[Any]], *, request: Any | None = None
) -> Any:
    """Open one stream through the production handler."""
    return await endpoint(
        job_id=_JOB_ID,
        request=_mock_request() if request is None else request,
        last_event_id=None,
    )


async def _read_frames(response: Any, *, limit: int = 20) -> list[ServerSentEvent]:
    """Read up to *limit* frames, then close the body deterministically."""
    frames: list[ServerSentEvent] = []
    async with contextlib.aclosing(response.body_iterator) as body:
        async for frame in body:
            frames.append(frame)
            if len(frames) >= limit:
                break
    return frames


def _zero_arg_resolver(state: dict[str, Any]) -> Any:
    def resolve() -> Any:
        return state["client"]

    return resolve


def _async_zero_arg_resolver(state: dict[str, Any]) -> Any:
    async def resolve() -> Any:
        return state["client"]

    return resolve


def _request_resolver(state: dict[str, Any]) -> Any:
    def resolve(request: Request) -> Any:
        return state["client"]

    return resolve


def _async_request_resolver(state: dict[str, Any]) -> Any:
    async def resolve(request: Request) -> Any:
        return state["client"]

    return resolve


def _partial_request_resolver(state: dict[str, Any]) -> Any:
    def resolve(holder: dict[str, Any], request: Request) -> Any:
        return holder["client"]

    return functools.partial(resolve, state)


def _async_partial_request_resolver(state: dict[str, Any]) -> Any:
    async def resolve(holder: dict[str, Any], request: Request) -> Any:
        return holder["client"]

    return functools.partial(resolve, state)


def _callable_object_request_resolver(state: dict[str, Any]) -> Any:
    class ResolveWithRequest:
        def __call__(self, request: Request) -> Any:
            return state["client"]

    return ResolveWithRequest()


def _async_callable_object_request_resolver(state: dict[str, Any]) -> Any:
    class AsyncResolveWithRequest:
        async def __call__(self, request: Request) -> Any:
            return state["client"]

    return AsyncResolveWithRequest()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "make_resolver",
    [
        _zero_arg_resolver,
        _async_zero_arg_resolver,
        _request_resolver,
        _async_request_resolver,
        _partial_request_resolver,
        _async_partial_request_resolver,
        _callable_object_request_resolver,
        _async_callable_object_request_resolver,
    ],
    ids=[
        "no-args",
        "async-no-args",
        "request",
        "async-request",
        "partial-request",
        "async-partial-request",
        "callable-object-request",
        "async-callable-object-request",
    ],
)
async def test_reinvocable_resolver_shapes_follow_a_rotation(make_resolver: Any) -> None:
    """Each re-invocable resolver shape follows a rotation mid-stream.

    Zero arguments, a synchronous ``request: Request`` (the shape the admin
    mount declares), an ``async`` one, ``functools.partial`` wrappers, and
    callable objects all bind; any richer FastAPI shape is refused and keeps
    the opening handle (pinned separately).
    """
    gen2 = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    state: dict[str, Any] = {"client": None}

    def _rotate() -> dict[str, Any]:
        state["client"] = gen2
        return _redis_msg(_make_event(seq=6))

    state["client"] = _GenerationRedis([_rotate])

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(_live_stream_endpoint(make_resolver(state))))

    assert [frame.event for frame in frames] == ["progress", "progress", "terminal", "done"]
    assert gen2.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]
    assert [
        entry["trigger"] for entry in captured if entry["event"] == "sse-redis-rotation-followed"
    ] == ["between_reads"]


def _defaulted_request_resolver(state: dict[str, Any]) -> Any:
    default_request: Any = None

    def resolve(request: Request = default_request) -> Any:
        return state["client"]

    return resolve


def _var_positional_resolver(state: dict[str, Any]) -> Any:
    def resolve(*args: Any) -> Any:
        return state["client"]

    return resolve


def _var_keyword_resolver(state: dict[str, Any]) -> Any:
    def resolve(**kwargs: Any) -> Any:
        return state["client"]

    return resolve


def _non_request_annotated_resolver(state: dict[str, Any]) -> Any:
    def resolve(request: object) -> Any:
        return state["client"]

    return resolve


def _unresolvable_annotation_resolver(state: dict[str, Any]) -> Any:
    def resolve(request: Any) -> Any:
        return state["client"]

    resolve.__annotations__ = {"request": "MissingRequestType", "return": Any}
    return resolve


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "make_resolver",
    [
        _defaulted_request_resolver,
        _var_positional_resolver,
        _var_keyword_resolver,
        _non_request_annotated_resolver,
        _unresolvable_annotation_resolver,
    ],
    ids=[
        "defaulted-parameter",
        "var-positional",
        "var-keyword",
        "non-request-annotation",
        "unresolvable-annotation",
    ],
)
async def test_unreinvocable_resolver_shapes_stay_request_scoped_and_warn(
    make_resolver: Any,
) -> None:
    """Ambiguous resolver signatures fall back to the request handle and warn once.

    Defaulted parameters, variadic ``*args``/``**kwargs``, non-``Request``
    annotations, and unresolvable annotations must not be re-invoked after the
    response starts: the active stream stays on its opening generation, never
    touches the replacement, and logs ``progress-stream-resolver-not-reinvocable``.
    """
    replacement = _UnmintedRedis()
    state: dict[str, Any] = {"client": None}

    def _rotate_after_first_read() -> dict[str, Any]:
        state["client"] = replacement
        return _redis_msg(_make_event(seq=6))

    opening = _GenerationRedis(
        [_rotate_after_first_read, _redis_msg(_make_event(seq=7, terminal=True))]
    )
    state["client"] = opening

    def _placeholder_resolver() -> Any:
        return None

    app = FastAPI()
    app.dependency_overrides[_placeholder_resolver] = make_resolver(state)
    request = Request({"type": "http", "method": "GET", "path": "/", "headers": [], "app": app})
    router = create_router(
        _StubPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the pool the route reads.
        None,
        schema=_SCHEMA_LABEL,
        resolve_redis_client=_placeholder_resolver,
        sse_heartbeat_interval=_HEARTBEAT,
    )
    endpoint = next(
        route.endpoint
        for route in router.routes
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream")
    )

    with structlog.testing.capture_logs() as captured:
        response = await endpoint(
            job_id=_JOB_ID,
            request=request,
            last_event_id=None,
            pg_pool=_StubPool(_pg_row()),
            redis_client=opening,
            schema=_SCHEMA_LABEL,
        )
        frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress", "progress", "terminal", "done"]
    assert replacement.pubsub_calls == 0
    assert opening.pubsubs[0].unsubscribed is True
    assert opening.pubsubs[0].closed is True
    warned = [
        entry for entry in captured if entry["event"] == "progress-stream-resolver-not-reinvocable"
    ]
    assert [entry["resolver_kind"] for entry in warned] == ["redis_client"]


@pytest.mark.asyncio
async def test_rotation_during_opening_authorization_subscribes_only_the_live_generation() -> None:
    """Authorization runs before allocation, so its rotation leaves nothing retired to close."""
    retired = _UnmintedRedis()
    replacement = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    live = _LiveRedis(retired)

    async def _authorize(request: Request, job_id: Any) -> bool:
        live.client = replacement
        return True

    frames = await _read_frames(
        await _open_stream(_live_stream_endpoint(live, authorize_job=_authorize))
    )

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert retired.pubsub_calls == 0
    assert replacement.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]
    assert replacement.pubsubs[0].closed is True


@pytest.mark.asyncio
async def test_stream_follows_a_between_reads_redis_rotation() -> None:
    """An open stream follows a rotation that lands between two reads.

    The retired subscription is closed without ``UNSUBSCRIBE`` (redis-py's
    unsubscribe re-dials the pool the owner just retired), the replacement is
    subscribed once, its subscribe ack produces no keepalive, the dedup cursor
    survives the rotation, and the SSE slot comes back when the stream ends.
    """
    channel = progress_channel(_SCHEMA_LABEL, _JOB_ID)
    subscribe_ack = {"type": "subscribe", "channel": channel.encode(), "data": 1}
    gen2 = _GenerationRedis(
        [
            _redis_msg(_make_event(seq=7)),  # dropped: the cursor already passed it
            subscribe_ack,
            _redis_msg(_make_event(seq=8, terminal=True)),
        ],
        [_EXHAUST],
    )

    def _rotate() -> dict[str, Any]:
        live.client = gen2
        return _redis_msg(_make_event(seq=7))

    gen1 = _GenerationRedis([_redis_msg(_make_event(seq=6)), _rotate])
    live = _LiveRedis(gen1)
    endpoint = _live_stream_endpoint(live, max_sse_connections=1)

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(endpoint))

    assert [(frame.event, frame.id) for frame in frames] == [
        ("progress", "5"),
        ("progress", "6"),
        ("progress", "7"),
        ("terminal", "8"),
        ("done", None),
    ]
    assert [frame for frame in frames if frame.comment] == [], (
        "the replacement's subscribe ack must be skipped, not surfaced as a keepalive"
    )
    first, replacement = gen1.pubsubs[0], gen2.pubsubs[0]
    assert first.subscribed_channels == [channel]
    assert first.unsubscribed is False, (
        "a retired generation must be closed without UNSUBSCRIBE: redis-py's unsubscribe re-dials the retired pool"
    )
    assert first.closed is True
    assert replacement.subscribed_channels == [channel]
    assert replacement.unsubscribed is True
    assert replacement.closed is True

    followed = [entry for entry in captured if entry["event"] == "sse-redis-rotation-followed"]
    assert len(followed) == 1
    assert followed[0]["trigger"] == "between_reads"
    assert set(followed[0]) <= {
        "event",
        "log_level",
        "timestamp",
        "job_id",
        "channel",
        "trigger",
    }, "the rotation line carries low-cardinality fields only"

    # One permit per mount: the finished stream's slot is back, so the next
    # open is admitted instead of answered 429.
    retried = await _open_stream(endpoint)
    assert retried.status_code == 200
    await _read_frames(retried, limit=1)


@pytest.mark.asyncio
@pytest.mark.redis
async def test_stream_follows_a_mid_read_driver_error_rotation() -> None:
    """A driver error raised by a read is followed when a replacement is live."""
    redis_conn_err = _redis_connection_error()
    gen2 = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])

    def _fail_after_the_rotation() -> dict[str, Any]:
        live.client = gen2
        raise redis_conn_err("the retired pool refused the read")

    gen1 = _GenerationRedis([_redis_msg(_make_event(seq=6)), _fail_after_the_rotation])
    live = _LiveRedis(gen1)

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    assert [(frame.event, frame.id) for frame in frames] == [
        ("progress", "5"),
        ("progress", "6"),
        ("terminal", "7"),
        ("done", None),
    ]
    assert gen1.pubsubs[0].unsubscribed is False
    assert gen1.pubsubs[0].closed is True
    assert gen2.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]
    assert gen2.pubsubs[0].closed is True
    followed = [entry for entry in captured if entry["event"] == "sse-redis-rotation-followed"]
    assert [entry["trigger"] for entry in followed] == ["mid_read_error"]


@pytest.mark.asyncio
@pytest.mark.redis
async def test_stream_follows_consecutive_mid_read_driver_error_rotations() -> None:
    """A replacement retired during its first read is followed to the next generation."""
    redis_conn_err = _redis_connection_error()
    gen3 = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    live = _LiveRedis(None)

    def _fail_the_replacement_read() -> dict[str, Any]:
        live.client = gen3
        raise redis_conn_err("the replacement retired during its first read")

    gen2 = _GenerationRedis([_fail_the_replacement_read])

    def _fail_the_opening_read() -> dict[str, Any]:
        live.client = gen2
        raise redis_conn_err("the opening generation retired during its read")

    gen1 = _GenerationRedis([_fail_the_opening_read])
    live.client = gen1

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert gen1.pubsubs[0].closed is True
    assert gen1.pubsubs[0].unsubscribed is False
    assert gen2.pubsubs[0].closed is True
    assert gen2.pubsubs[0].unsubscribed is False
    assert gen3.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]
    followed = [entry for entry in captured if entry["event"] == "sse-redis-rotation-followed"]
    assert [entry["trigger"] for entry in followed] == ["mid_read_error", "mid_read_error"]


@pytest.mark.asyncio
async def test_retired_close_landing_another_rotation_subscribes_the_newest_generation() -> None:
    """A rotation landing during the retired close is resolved again, not reused.

    Resubscribing the generation captured before that await would open a
    subscription on a client its owner had already retired.
    """
    gen3 = _GenerationRedis([_redis_msg(_make_event(seq=8, terminal=True))])
    gen2 = _UnmintedRedis()

    class _ClosingSwitchPubSub(_StubPubSub):
        """A pub/sub whose close retires the generation the stream picked next."""

        async def aclose(self) -> None:
            live.client = gen3
            await super().aclose()

    def _rotate_once() -> dict[str, Any]:
        live.client = gen2
        return _redis_msg(_make_event(seq=7))

    gen1 = _GenerationRedis(_ClosingSwitchPubSub([_redis_msg(_make_event(seq=6)), _rotate_once]))
    live = _LiveRedis(gen1)

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    assert [frame.event for frame in frames] == [
        "progress",
        "progress",
        "progress",
        "terminal",
        "done",
    ]
    assert gen2.pubsub_calls == 0
    assert gen1.pubsubs[0].closed is True
    assert gen3.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]
    assert [
        entry["trigger"] for entry in captured if entry["event"] == "sse-redis-rotation-followed"
    ] == ["between_reads"]


@pytest.mark.asyncio
@pytest.mark.redis
async def test_rotation_during_failed_subscribe_close_skips_the_stale_replacement() -> None:
    """A failed subscribe's close re-resolves before trying the next generation."""
    redis_conn_err = _redis_connection_error()
    newest = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    stale = _UnmintedRedis()
    live = _LiveRedis(None)

    class _FailingSubscribePubSub(_StubPubSub):
        async def subscribe(self, *channels: str | bytes) -> None:
            live.client = stale
            raise redis_conn_err("the opening generation retired during subscribe")

        async def aclose(self) -> None:
            live.client = newest
            await super().aclose()

    retired = _GenerationRedis(_FailingSubscribePubSub([]))
    live.client = retired

    response = await _open_stream(_live_stream_endpoint(live))
    assert response.status_code == 200
    frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert stale.pubsub_calls == 0
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False
    assert newest.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rotation_timing",
    ["between_reads", pytest.param("mid_read_error", marks=pytest.mark.redis)],
)
async def test_rotation_during_replacement_subscribe_reads_only_the_newest_generation(
    rotation_timing: str,
) -> None:
    """A successful subscribe does not leave the stream reading a client retired underneath it."""
    redis_conn_err = _redis_connection_error() if rotation_timing == "mid_read_error" else None
    newest = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    live = _LiveRedis(None)

    class _RotatingSubscribePubSub(_StubPubSub):
        def __init__(self) -> None:
            super().__init__([])
            self.reads = 0

        async def subscribe(self, *channels: str | bytes) -> None:
            await super().subscribe(*channels)
            live.client = newest

        async def get_message(
            self,
            *,
            ignore_subscribe_messages: bool = True,
            timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message.
        ) -> dict[str, Any] | None:
            self.reads += 1
            return None

    intermediate_pubsub = _RotatingSubscribePubSub()
    intermediate = _GenerationRedis(intermediate_pubsub)

    def _rotate() -> dict[str, Any]:
        live.client = intermediate
        if rotation_timing == "mid_read_error":
            assert redis_conn_err is not None
            raise redis_conn_err("the first generation retired mid-read")
        return _redis_msg(_make_event(seq=6))

    live.client = _GenerationRedis([_rotate])

    frames = await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    expected = ["progress", "terminal", "done"]
    if rotation_timing == "between_reads":
        expected.insert(1, "progress")
    assert [frame.event for frame in frames] == expected
    assert intermediate_pubsub.reads == 0
    assert intermediate_pubsub.closed is True
    assert intermediate_pubsub.unsubscribed is False
    assert newest.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]


@pytest.mark.asyncio
@pytest.mark.redis
async def test_same_generation_driver_error_propagates_without_a_rotation() -> None:
    """The live generation failing is an outage, not a rotation.

    Nothing was superseded, so the driver error is the stream's own outcome: it
    propagates (the browser reconnects) and no line claims a followed rotation.
    """
    redis_conn_err = _redis_connection_error()

    def _fail() -> dict[str, Any]:
        raise redis_conn_err("the live broker dropped the connection")

    gen1 = _GenerationRedis([_redis_msg(_make_event(seq=6)), _fail])
    live = _LiveRedis(gen1)

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(redis_conn_err, match="live broker"),
    ):
        await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    assert gen1.pubsubs[0].unsubscribed is True
    assert gen1.pubsubs[0].closed is True
    assert [entry for entry in captured if entry["event"] == "sse-redis-rotation-followed"] == []
    assert [entry for entry in captured if entry["event"] == "sse-redis-resubscribe-failed"] == []


@pytest.mark.asyncio
@pytest.mark.redis
async def test_replacement_subscribe_failure_is_reported_with_its_trigger() -> None:
    """A replacement generation that will not subscribe fails the stream by name.

    The opening path already answers 503 on a failed subscribe; failing to
    subscribe the REPLACEMENT of a rotation is a different incident (one line
    naming the trigger), and the driver error still reaches the caller.
    """
    redis_conn_err = _redis_connection_error()

    class _RefusingPubSub(_StubPubSub):
        async def subscribe(self, *channels: str | bytes) -> None:
            raise redis_conn_err("the replacement refused the subscribe")

    class _RefusingRedis:
        def __init__(self) -> None:
            self.pubsub_instance = _RefusingPubSub([])

        def pubsub(self) -> _RefusingPubSub:
            return self.pubsub_instance

    refusing = _RefusingRedis()
    live = _LiveRedis(None)

    def _rotate() -> dict[str, Any]:
        live.client = refusing
        return _redis_msg(_make_event(seq=6))

    live.client = _GenerationRedis([_rotate])

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(redis_conn_err, match="refused the subscribe"),
    ):
        await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    assert refusing.pubsub_instance.closed is True
    failed = [entry for entry in captured if entry["event"] == "sse-redis-resubscribe-failed"]
    assert [(entry["trigger"], entry["error_type"]) for entry in failed] == [
        ("between_reads", "ConnectionError")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("trigger", ["resolver", "readiness"])
async def test_owner_pool_loss_mid_stream_ends_without_done(trigger: str) -> None:
    """A closed owner ends the stream cleanly, without ``event: done``.

    ``resolver`` is the owner's own refusal (``AdminPoolUnavailableError`` from
    the live resolver); ``readiness`` is its cheap liveness check answering no.
    """

    def _owner_closes() -> dict[str, Any]:
        live.client = AdminPoolUnavailableError("the client is closed")
        return _redis_msg(_make_event(seq=6))

    gen1 = _GenerationRedis([_owner_closes])
    live = _LiveRedis(gen1)
    router_kwargs: dict[str, Any] = (
        {"pool_readiness": lambda request: False} if trigger == "readiness" else {}
    )

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(
            await _open_stream(_live_stream_endpoint(live, **router_kwargs))
        )

    events = [frame.event for frame in frames]
    assert "done" not in events
    if trigger == "readiness":
        # The readiness gate answers before any read, so the tick that flipped
        # it never delivered its message.
        assert events == ["progress"]
    else:
        # The message the read already returned is delivered; the next read
        # finds the owner gone.
        assert events == ["progress", "progress"]
    assert gen1.pubsubs[0].closed is True
    assert gen1.pubsubs[0].unsubscribed is False
    unavailability = [entry for entry in captured if entry["event"] == "sse-pool-unavailable"]
    assert len(unavailability) == 1


@pytest.mark.asyncio
@pytest.mark.redis
@pytest.mark.parametrize("owner_signal", ["resolver", "readiness"])
async def test_owner_close_during_a_driver_error_skips_retired_unsubscribe(
    owner_signal: str,
) -> None:
    """An owner-closed generation is only closed, never re-dialed by UNSUBSCRIBE."""
    redis_conn_err = _redis_connection_error()
    live = _LiveRedis(None)
    ready = True

    def _owner_closes_during_read() -> dict[str, Any]:
        nonlocal ready
        ready = False
        live.client = AdminPoolUnavailableError("the client is closed")
        raise redis_conn_err("the retired pool refused the read")

    retired = _GenerationRedis([_owner_closes_during_read])
    live.client = retired
    router_kwargs: dict[str, Any] = (
        {"pool_readiness": lambda request: ready} if owner_signal == "readiness" else {}
    )

    frames = await _read_frames(await _open_stream(_live_stream_endpoint(live, **router_kwargs)))

    assert [frame.event for frame in frames] == ["progress"]
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False


@pytest.mark.asyncio
async def test_owner_close_after_a_successful_read_skips_retired_unsubscribe() -> None:
    """Owner loss after a read but before frame admission still skips UNSUBSCRIBE."""
    live = _LiveRedis(None)
    ready = True

    def _owner_closes_after_read() -> dict[str, Any]:
        nonlocal ready
        ready = False
        return _redis_msg(_make_event(seq=6))

    retired = _GenerationRedis([_owner_closes_after_read])
    live.client = retired
    endpoint = _live_stream_endpoint(live, pool_readiness=lambda request: ready)

    frames = await _read_frames(await _open_stream(endpoint))

    assert [frame.event for frame in frames] == ["progress"]
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False


@pytest.mark.asyncio
async def test_owner_pool_loss_during_a_read_logs_the_anomaly_once() -> None:
    """One owner-pool loss during a read emits exactly one ``sse-pool-unavailable`` warning."""
    live = _LiveRedis(None)
    ready = True

    def _owner_closes_after_read() -> dict[str, Any]:
        nonlocal ready
        ready = False
        return _redis_msg(_make_event(seq=6))

    retired = _GenerationRedis([_owner_closes_after_read])
    live.client = retired
    endpoint = _live_stream_endpoint(live, pool_readiness=lambda request: ready)

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(endpoint))

    assert [frame.event for frame in frames] == ["progress"]
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False
    unavailable = [entry for entry in captured if entry["event"] == "sse-pool-unavailable"]
    assert len(unavailable) == 1, unavailable


@pytest.mark.asyncio
async def test_readiness_failure_during_stream_still_closes_the_generation() -> None:
    """A failing readiness callback preserves its cause and still closes the generation."""
    pubsub = _StubPubSub([])
    live = _LiveRedis(_StubRedis(pubsub))

    def _readiness_fails(request: Request) -> bool:
        raise RuntimeError("readiness failed")

    endpoint = _live_stream_endpoint(live, pool_readiness=_readiness_fails)
    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(endpoint))

    assert [frame.event for frame in frames] == ["progress"]
    assert pubsub.closed is True
    assert pubsub.unsubscribed is False
    unavailable = [entry for entry in captured if entry["event"] == "sse-pool-unavailable"]
    assert [entry["error_type"] for entry in unavailable] == ["RuntimeError"]
    assert [entry["error"] for entry in unavailable] == ["readiness failed"]
    assert isinstance(unavailable[0].get("exc_info"), RuntimeError)


@pytest.mark.asyncio
async def test_opening_subscribe_revalidates_the_live_client_before_allocating() -> None:
    """An owner that closed after request entry is refused before minting pub/sub."""
    retired = _UnmintedRedis()
    calls = 0

    def _resolve() -> Any:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise AdminPoolUnavailableError("the client closed after request entry")
        return retired

    response = await _open_stream(_live_stream_endpoint(_resolve))

    assert response.status_code == 503
    assert response.body == b'{"detail":"postgres_unavailable"}'
    assert response.headers["retry-after"] == "2"
    assert retired.pubsub_calls == 0


@pytest.mark.asyncio
async def test_opening_subscribe_stops_when_live_redis_disappears() -> None:
    """A client disowned between request entry and allocation is never subscribed."""
    retired = _UnmintedRedis()
    calls = 0

    def _resolve() -> Any:
        nonlocal calls
        calls += 1
        return retired if calls == 1 else None

    response = await _open_stream(_live_stream_endpoint(_resolve))

    assert response.status_code == 503
    assert response.body == b'{"error":"redis_not_configured"}'
    assert response.headers["retry-after"] == "2"
    assert retired.pubsub_calls == 0


@pytest.mark.asyncio
async def test_replacement_disappearing_before_subscribe_ends_without_done() -> None:
    """A replacement disowned at the final revalidation is never allocated."""
    replacement = _GenerationRedis([])
    live = _LiveRedis(None)
    retired_closed = False
    post_close_resolutions = 0

    def _resolve() -> Any:
        nonlocal post_close_resolutions
        if not retired_closed:
            return live.client
        post_close_resolutions += 1
        # The first post-close answer selects the replacement. Its own
        # subscribe revalidation is where the host withdraws Redis.
        return live.client if post_close_resolutions == 1 else None

    def _rotate() -> dict[str, Any]:
        live.client = replacement
        return _redis_msg(_make_event(seq=6))

    class _ClosingPubSub(_StubPubSub):
        async def aclose(self) -> None:
            nonlocal retired_closed
            retired_closed = True
            await super().aclose()

    retired = _GenerationRedis(_ClosingPubSub([_rotate]))
    live.client = retired

    frames = await _read_frames(await _open_stream(_live_stream_endpoint(_resolve)))

    assert [frame.event for frame in frames] == ["progress", "progress"]
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False
    assert replacement.pubsubs == []


@pytest.mark.asyncio
@pytest.mark.redis
async def test_owner_close_during_opening_subscribe_skips_retired_unsubscribe() -> None:
    """A failed opening subscribe does not re-dial a client its owner just closed."""
    redis_conn_err = _redis_connection_error()
    live = _LiveRedis(None)

    class _RetiringSubscribePubSub(_StubPubSub):
        async def subscribe(self, *channels: str | bytes) -> None:
            live.client = AdminPoolUnavailableError("the client is closed")
            raise redis_conn_err("the retired pool refused the subscribe")

    retired = _GenerationRedis(_RetiringSubscribePubSub([]))
    live.client = retired

    response = await _open_stream(_live_stream_endpoint(live))

    assert response.status_code == 503
    assert response.body == b'{"detail":"postgres_unavailable"}'
    assert response.headers["retry-after"] == "2"
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False


@pytest.mark.asyncio
async def test_opening_read_failure_after_a_rotation_skips_the_retired_unsubscribe() -> None:
    """A rotation that landed during the opening subscribe is not re-dialled at teardown.

    The broker's own ``retired`` flag only records rotations it has followed, so
    the final close reads the live client once more: the subscription it holds
    belongs to the generation its owner retired, and an ``UNSUBSCRIBE`` on it
    would reconnect through that retired pool.
    """
    live = _LiveRedis(None)
    replacement = _GenerationRedis([])

    class _RotatingSubscribePubSub(_StubPubSub):
        async def subscribe(self, *channels: str | bytes) -> None:
            live.client = replacement

    retired = _GenerationRedis(_RotatingSubscribePubSub([]))
    live.client = retired

    def _no_live_pool() -> Any:
        raise AdminPoolUnavailableError("the pool resolver is closed")

    endpoint = _live_stream_endpoint(live, resolve_pg_pool=_no_live_pool)

    with pytest.raises(HTTPException) as excinfo:
        await _open_stream(endpoint)

    assert excinfo.value.status_code == 503
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False
    assert replacement.pubsubs == [], "teardown must not subscribe or re-dial the replacement"


@pytest.mark.asyncio
async def test_teardown_resolver_failure_still_closes_the_generation() -> None:
    """A live resolver that fails at teardown cannot strand the subscription.

    Skipping ``UNSUBSCRIBE`` re-reads the resolver, so that read failing must fall
    back to the plain close rather than masking the stream's own outcome.
    """
    pubsub = _StubPubSub([_redis_msg(_make_event(seq=6, terminal=True))])
    redis = _StubRedis(pubsub)
    fail_at_teardown = False

    def _resolve() -> Any:
        if fail_at_teardown:
            raise RuntimeError("the resolver failed at teardown")
        return redis

    response = await _open_stream(_live_stream_endpoint(_resolve))

    events: list[str] = []
    async with contextlib.aclosing(response.body_iterator) as body:
        async for frame in body:
            events.append(frame.event)
            if frame.event == "terminal":
                fail_at_teardown = True

    assert events == ["progress", "terminal", "done"]
    assert pubsub.closed is True
    assert pubsub.unsubscribed is False


@pytest.mark.asyncio
async def test_stream_ends_when_the_live_resolver_reports_no_redis_client() -> None:
    """A resolver that reports no Redis ends the stream, never mislabelled as a pool outage."""

    def _redis_goes_away() -> dict[str, Any]:
        live.client = None
        return _redis_msg(_make_event(seq=6))

    gen1 = _GenerationRedis([_redis_goes_away])
    live = _LiveRedis(gen1)

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    assert [frame.event for frame in frames] == ["progress", "progress"]
    assert gen1.pubsubs[0].closed is True
    assert [entry for entry in captured if entry["event"] == "sse-redis-unavailable"] != []
    assert [entry for entry in captured if entry["event"] == "sse-pool-unavailable"] == []


@pytest.mark.asyncio
@pytest.mark.redis
async def test_consecutive_failed_subscribes_are_bounded_at_the_hop_cap() -> None:
    """A resolver that keeps minting unsubscribable generations is not retried forever.

    Each failed subscribe is superseded by a strictly newer client, so the hop
    cap is what ends the attempt: four hops plus the opening try, then the
    driver error reaches the caller as the 503 the opening path has always
    answered.
    """
    redis_conn_err = _redis_connection_error()

    class _RefusingPubSub(_StubPubSub):
        async def subscribe(self, *channels: str | bytes) -> None:
            raise redis_conn_err("generation retired before subscribe")

    class _RefusingRedis:
        def __init__(self) -> None:
            self.pubsubs: list[_RefusingPubSub] = []

        def pubsub(self) -> _RefusingPubSub:
            pubsub = _RefusingPubSub([])
            self.pubsubs.append(pubsub)
            return pubsub

    generations: list[_RefusingRedis] = []

    def _resolve() -> Any:
        generation = _RefusingRedis()
        generations.append(generation)
        return generation

    endpoint = _live_stream_endpoint(_resolve, max_sse_connections=1)

    with structlog.testing.capture_logs() as captured:
        response = await _open_stream(endpoint)

    assert response.status_code == 503
    attempts = [generation for generation in generations if generation.pubsubs]
    assert len(attempts) == 5, "four hops plus the opening try is the bound"
    pubsubs = [generation.pubsubs[0] for generation in attempts]
    # The resolver named a newer client before each retry and again at teardown,
    # so no failed attempt is re-dialled by UNSUBSCRIBE; all of them are closed.
    assert [pubsub.unsubscribed for pubsub in pubsubs] == [False] * 5
    assert all(pubsub.closed is True for pubsub in pubsubs)
    assert [entry for entry in captured if entry["event"] == "sse-redis-subscribe-failed"] != []


@pytest.mark.asyncio
async def test_successful_rotations_have_no_lifetime_cap() -> None:
    """Five successful rotations exceed the failed-subscribe hop cap without ending the stream."""
    live = _LiveRedis(None)
    generations: list[Any] = []
    for index in range(5):

        def _publish_and_rotate(index: int = index) -> dict[str, Any]:
            live.client = generations[index + 1]
            return _redis_msg(_make_event(seq=6 + index))

        generations.append(_GenerationRedis([_publish_and_rotate]))
    generations.append(_GenerationRedis([_redis_msg(_make_event(seq=11, terminal=True))]))
    live.client = generations[0]

    with structlog.testing.capture_logs() as captured:
        frames = await _read_frames(await _open_stream(_live_stream_endpoint(live)))

    assert [(frame.event, frame.id) for frame in frames] == [
        ("progress", "5"),
        *(("progress", str(seq)) for seq in range(6, 11)),
        ("terminal", "11"),
        ("done", None),
    ]
    assert (
        len([entry for entry in captured if entry["event"] == "sse-redis-rotation-followed"]) == 5
    )
    pubsubs = [generation.pubsubs[0] for generation in generations]
    assert all(pubsub.closed for pubsub in pubsubs)
    assert [pubsub.unsubscribed for pubsub in pubsubs] == [False] * 5 + [True]


@pytest.mark.asyncio
async def test_replacement_subscribe_timeout_is_reported_and_releases_the_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bounded replacement-subscribe timeout is named and frees the only SSE slot."""

    class _BlockedSubscribePubSub(_StubPubSub):
        async def subscribe(self, *channels: str | bytes) -> None:
            await asyncio.Event().wait()

    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.01)
    blocked = _BlockedSubscribePubSub([])
    replacement = _GenerationRedis(blocked)
    live = _LiveRedis(None)

    def _rotate() -> dict[str, Any]:
        live.client = replacement
        return _redis_msg(_make_event(seq=6))

    live.client = _GenerationRedis([_rotate])
    endpoint = _live_stream_endpoint(live, max_sse_connections=1)

    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(TimeoutError),
    ):
        await _read_frames(await _open_stream(endpoint))

    assert blocked.closed is True
    failures = [entry for entry in captured if entry["event"] == "sse-redis-resubscribe-failed"]
    assert [(entry["trigger"], entry["error_type"]) for entry in failures] == [
        ("between_reads", "TimeoutError")
    ]

    live.client = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    retried = await _open_stream(endpoint)
    assert retried.status_code == 200
    assert [frame.event for frame in await _read_frames(retried)] == [
        "progress",
        "terminal",
        "done",
    ]


@pytest.mark.asyncio
async def test_cancellation_during_replacement_subscribe_releases_the_active_generation() -> None:
    """Cancelling the replacement subscribe closes that generation and returns the SSE slot."""

    class _CancellableSubscribePubSub(_StubPubSub):
        def __init__(self) -> None:
            super().__init__([])
            self.entered = asyncio.Event()

        async def subscribe(self, *channels: str | bytes) -> None:
            self.entered.set()
            await asyncio.Event().wait()

    blocked = _CancellableSubscribePubSub()
    replacement = _GenerationRedis(blocked)
    live = _LiveRedis(None)

    def _rotate() -> dict[str, Any]:
        live.client = replacement
        return _redis_msg(_make_event(seq=6))

    retired = _GenerationRedis([_rotate])
    live.client = retired
    endpoint = _live_stream_endpoint(live, max_sse_connections=1)
    response = await _open_stream(endpoint)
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
    assert retired.pubsubs[0].closed is True
    assert retired.pubsubs[0].unsubscribed is False
    assert blocked.unsubscribed is True
    assert blocked.closed is True

    live.client = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    retried = await _open_stream(endpoint)
    assert retried.status_code == 200
    await _read_frames(retried)


@pytest.mark.asyncio
async def test_cancellation_during_retired_close_finishes_cleanup_and_releases_the_slot() -> None:
    """A cancelled retired close still finishes without subscribing the pending replacement."""

    class _GatedClosePubSub(_StubPubSub):
        def __init__(self, messages: list[Any]) -> None:
            super().__init__(messages)
            self.close_started = asyncio.Event()
            self.allow_close = asyncio.Event()
            self.close_finished = asyncio.Event()

        async def aclose(self) -> None:
            self.close_started.set()
            await self.allow_close.wait()
            await super().aclose()
            self.close_finished.set()

    replacement = _UnmintedRedis()
    live = _LiveRedis(None)

    def _rotate() -> dict[str, Any]:
        live.client = replacement
        return _redis_msg(_make_event(seq=6))

    retired_pubsub = _GatedClosePubSub([_rotate])
    live.client = _GenerationRedis(retired_pubsub)
    endpoint = _live_stream_endpoint(live, max_sse_connections=1)
    response = await _open_stream(endpoint)

    async def _consume() -> None:
        async for _frame in response.body_iterator:
            pass

    task = asyncio.create_task(_consume())
    try:
        await asyncio.wait_for(retired_pubsub.close_started.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert replacement.pubsub_calls == 0
    finally:
        retired_pubsub.allow_close.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    await asyncio.wait_for(retired_pubsub.close_finished.wait(), timeout=2.0)
    assert retired_pubsub.closed is True
    assert retired_pubsub.unsubscribed is False

    live.client = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    retried = await _open_stream(endpoint)
    assert retried.status_code == 200
    await _read_frames(retried)


@pytest.mark.asyncio
async def test_dependency_overridden_resolver_follows_a_rotation_mid_stream() -> None:
    """FastAPI's public override table is honoured for mid-stream re-invocation.

    The router's own resolver needs a nested dependency, so it is never
    re-invoked mid-stream; the host's override is a plain zero-argument
    callable, and the stream follows the override instead.
    """

    def configured() -> Any:
        return None

    def resolve_redis(
        request: Request, resolved: Annotated[Any, Depends(configured)] = None
    ) -> Any:
        return resolved

    gen2 = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    live = _LiveRedis(None)

    def _rotate() -> dict[str, Any]:
        live.client = gen2
        return _redis_msg(_make_event(seq=6))

    live.client = _GenerationRedis([_rotate])
    app = FastAPI()
    app.dependency_overrides[resolve_redis] = live
    request = Request({"type": "http", "method": "GET", "path": "/", "headers": [], "app": app})
    router = create_router(
        _StubPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the pool the route reads.
        None,
        schema=_SCHEMA_LABEL,
        resolve_redis_client=resolve_redis,
        sse_heartbeat_interval=_HEARTBEAT,
    )
    endpoint = next(
        route.endpoint
        for route in router.routes
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream")
    )

    with structlog.testing.capture_logs() as captured:
        response = await endpoint(
            job_id=_JOB_ID,
            request=request,
            last_event_id=None,
            pg_pool=_StubPool(_pg_row()),
            redis_client=None,
            schema=_SCHEMA_LABEL,
        )
        frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress", "progress", "terminal", "done"]
    assert gen2.pubsubs[0].subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]
    assert [
        entry["trigger"] for entry in captured if entry["event"] == "sse-redis-rotation-followed"
    ] == ["between_reads"]
    assert [
        entry for entry in captured if entry["event"] == "progress-stream-resolver-not-reinvocable"
    ] == []


def test_nested_dependency_redis_resolver_still_resolves_at_request_entry() -> None:
    """A resolver FastAPI cannot re-invoke mid-stream still resolves at entry.

    Refusing the mid-stream re-invocation must not disturb the normal
    dependency graph: nested ``Depends`` and ``Annotated`` wiring keep working
    at request entry, so a host's existing mount is unaffected.
    """
    pubsub = _StubPubSub([])

    def configured() -> Any:
        return _StubRedis(pubsub)

    def resolve_redis(
        request: Request, resolved: Annotated[Any, Depends(configured)] = None
    ) -> Any:
        return resolved

    router = create_router(
        _StubPool(_pg_row(status="succeeded", progress_seq=5)),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the pool the route reads.
        None,
        schema=_SCHEMA_LABEL,
        resolve_redis_client=resolve_redis,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    response = TestClient(app, raise_server_exceptions=False).get(
        f"/jobs/api/job/{_JOB_ID}/progress/stream"
    )

    assert response.status_code == 200
    assert pubsub.subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]


@pytest.mark.parametrize("async_resolver", [False, True], ids=["sync", "async"])
def test_callable_object_yield_resolver_stays_request_scoped(async_resolver: bool) -> None:
    """A callable object's generator ``__call__`` is not re-invoked mid-stream."""
    pubsub = _StubPubSub([])
    redis = _StubRedis(pubsub)
    calls = 0

    class ResolveRedis:
        def __call__(self) -> Any:
            nonlocal calls
            calls += 1
            yield redis

    class AsyncResolveRedis:
        async def __call__(self) -> Any:
            nonlocal calls
            calls += 1
            yield redis

    resolver = AsyncResolveRedis() if async_resolver else ResolveRedis()
    router = create_router(
        _StubPool(_pg_row(status="succeeded", progress_seq=5)),  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the pool the route reads.
        None,
        schema=_SCHEMA_LABEL,
        resolve_redis_client=resolver,
        sse_heartbeat_interval=_HEARTBEAT,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    with structlog.testing.capture_logs() as captured:
        response = TestClient(app, raise_server_exceptions=False).get(
            f"/jobs/api/job/{_JOB_ID}/progress/stream"
        )

    assert response.status_code == 200
    assert calls == 1
    assert pubsub.subscribed_channels == [progress_channel(_SCHEMA_LABEL, _JOB_ID)]
    warned = [
        entry for entry in captured if entry["event"] == "progress-stream-resolver-not-reinvocable"
    ]
    assert [entry["resolver_kind"] for entry in warned] == ["redis_client"]


@pytest.mark.asyncio
async def test_resolver_fastapi_cannot_reinvoke_warns_once_per_router_per_kind() -> None:
    """Wiring that cannot follow a rotation mid-stream says so once, not per stream."""

    def configured_pool() -> Any:
        return None

    def resolve_pool(
        request: Request, resolved: Annotated[Any, Depends(configured_pool)] = None
    ) -> Any:
        return resolved

    def resolve_redis(
        request: Request, resolved: Annotated[Any, Depends(configured_pool)] = None
    ) -> Any:
        return None

    pool = _StubPool(_pg_row(status="succeeded", progress_seq=5))
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the pool the route reads.
        None,
        schema=_SCHEMA_LABEL,
        resolve_pg_pool=resolve_pool,
        resolve_redis_client=resolve_redis,
        sse_heartbeat_interval=_HEARTBEAT,
    )
    endpoint = next(
        route.endpoint
        for route in router.routes
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream")
    )

    with structlog.testing.capture_logs() as captured:
        for _ in range(2):
            response = await endpoint(
                job_id=_JOB_ID,
                request=_mock_request(),
                last_event_id=None,
                pg_pool=pool,
                redis_client=_StubRedis(_StubPubSub([])),
                schema=_SCHEMA_LABEL,
            )
            await _read_frames(response)

    warned = [
        entry for entry in captured if entry["event"] == "progress-stream-resolver-not-reinvocable"
    ]
    assert sorted(entry["resolver_kind"] for entry in warned) == ["pg_pool", "redis_client"]


@pytest.mark.asyncio
async def test_hung_async_redis_resolver_mid_stream_times_out_without_done_and_releases_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged async Redis resolver mid-stream times out boundedly, omits ``done``, and frees its slot."""
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    hang = False

    def _deliver_then_wedge() -> dict[str, Any]:
        nonlocal hang
        hang = True
        return _redis_msg(_make_event(seq=6))

    gen1 = _GenerationRedis([_deliver_then_wedge])
    healthy = _GenerationRedis([_redis_msg(_make_event(seq=7, terminal=True))])
    current: Any = gen1

    async def _resolve() -> Any:
        if hang:
            await asyncio.Event().wait()
        return current

    endpoint = _live_stream_endpoint(_resolve, max_sse_connections=1)
    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(2.0):
            frames = await _read_frames(await _open_stream(endpoint))

    assert [frame.event for frame in frames] == ["progress", "progress"]
    assert gen1.pubsubs[0].closed is True
    assert gen1.pubsubs[0].unsubscribed is False
    unavailable = [entry for entry in captured if entry["event"] == "sse-redis-unavailable"]
    assert [entry.get("error_type") for entry in unavailable] == ["TimeoutError"]

    # The single SSE permit was returned: unblocking the resolver lets a fresh stream open.
    current = healthy
    hang = False
    retried = await _open_stream(endpoint)
    assert retried.status_code == 200
    assert [frame.event for frame in await _read_frames(retried)] == [
        "progress",
        "terminal",
        "done",
    ]


@pytest.mark.asyncio
async def test_hung_async_redis_resolver_at_teardown_times_out_and_releases_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged async Redis resolver during broker teardown cannot pin the SSE permit."""
    monkeypatch.setattr(broker_mod, "CLOSE_TIMEOUT_SECS", 0.02)
    hang_on_teardown = False
    pubsub = _StubPubSub([_redis_msg(_make_event(seq=6, terminal=True))])
    redis = _StubRedis(pubsub)

    async def _resolve() -> Any:
        if hang_on_teardown:
            await asyncio.Event().wait()
        return redis

    endpoint = _live_stream_endpoint(_resolve, max_sse_connections=1)
    response = await _open_stream(endpoint)

    events: list[str] = []
    async with asyncio.timeout(2.0):
        async with contextlib.aclosing(response.body_iterator) as body:
            async for frame in body:
                events.append(frame.event)
                if frame.event == "terminal":
                    hang_on_teardown = True

    assert events == ["progress", "terminal", "done"]
    assert pubsub.closed is True
    assert pubsub.unsubscribed is False

    # Teardown completed despite the wedged resolver and released the only permit.
    hang_on_teardown = False
    retried = await _open_stream(endpoint)
    assert retried.status_code == 200
    await _read_frames(retried, limit=1)


@pytest.mark.asyncio
async def test_hung_async_pg_resolver_during_tree_reconciliation_times_out_without_done_and_releases_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged async PG pool resolver during tree reconciliation fails closed and frees its slot."""
    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.02)
    monkeypatch.setattr(broker_mod, "BROKER_READ_GRACE_SECS", 0.01)

    root_row = {**_pg_row(status="running", progress_seq=5), "parent_id": None, "metadata": None}
    opening_pool = _StubPool(root_row)
    hang_pool = False

    def _idle_then_wedge_pg() -> None:
        nonlocal hang_pool
        hang_pool = True
        return None

    async def _resolve_pg() -> Any:
        if hang_pool:
            await asyncio.Event().wait()
        return opening_pool

    pubsub = _StubPubSub([_idle_then_wedge_pg])
    redis = _StubRedis(pubsub)
    router = create_router(
        None,
        redis,
        schema=_SCHEMA_LABEL,
        resolve_pg_pool=_resolve_pg,
        sse_heartbeat_interval=_HEARTBEAT,
        max_sse_connections=1,
    )
    endpoint = next(
        route.endpoint
        for route in router.routes
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream")
    )

    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(2.0):
            response = await endpoint(
                job_id=_JOB_ID,
                request=_mock_request(),
                last_event_id=None,
                include_children=True,
                pg_pool=opening_pool,
                redis_client=redis,
                schema=_SCHEMA_LABEL,
            )
            frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress"]
    assert pubsub.closed is True
    unavailable = [
        entry for entry in captured if entry["event"] == "sse-tree-reconcile-unavailable"
    ]
    assert [entry.get("error_type") for entry in unavailable] == ["TimeoutError"]

    # The single SSE permit was released cleanly.
    hang_pool = False
    retried = await endpoint(
        job_id=_JOB_ID,
        request=_mock_request(),
        last_event_id=None,
        include_children=True,
        pg_pool=opening_pool,
        redis_client=redis,
        schema=_SCHEMA_LABEL,
    )
    assert retried.status_code == 200
    await _read_frames(retried, limit=1)


class _RecordingPool(_StubPool):
    """StubPool that counts the checkouts it served, so a read is attributable."""

    def __init__(self, row: dict[str, Any]) -> None:
        super().__init__(row)
        self.checkouts = 0

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.checkouts += 1
        return super().acquire(timeout=timeout)


@pytest.mark.asyncio
async def test_keepalive_reconciliation_follows_a_single_job_pg_pool_rotation() -> None:
    """A single-job stream re-reads the live pool on every reconciliation tick.

    The pool a stream opened with is retired by a credential rotation while the
    stream is idle. The tick's reconciliation must read through the replacement,
    or a rotated pool turns the next keepalive into a closed-pool error.
    """
    opening = _RecordingPool(_pg_row(status="running", progress_seq=5))
    replacement = _RecordingPool(_pg_row(status="succeeded", progress_seq=5))
    live = _LiveRedis(opening)
    pubsub = _StubPubSub([None])
    redis = _StubRedis(pubsub)
    router = create_router(
        opening,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub pool stands in for the asyncpg pool the route reads.
        redis,  # pyright: ignore[reportArgumentType]
        schema=_SCHEMA_LABEL,
        resolve_pg_pool=live,
        sse_heartbeat_interval=_HEARTBEAT,
        max_sse_connections=1,
    )
    endpoint = next(
        route.endpoint
        for route in router.routes
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream")
    )

    response = await endpoint(
        job_id=_JOB_ID,
        request=_mock_request(),
        last_event_id=None,
        pg_pool=opening,
        redis_client=redis,
        schema=_SCHEMA_LABEL,
    )
    frames: list[ServerSentEvent] = []
    async with contextlib.aclosing(response.body_iterator) as body:
        # The opening snapshot is already read; the rotation lands before the
        # keepalive tick reads the row again.
        frames.append(await body.__anext__())
        live.client = replacement
        async for frame in body:
            frames.append(frame)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert replacement.checkouts == 1, (
        "the reconciliation must read through the pool the resolver reports now"
    )


@pytest.mark.asyncio
async def test_hung_async_pg_resolver_mid_stream_times_out_without_done_and_releases_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged async PG resolver on a single-job keepalive tick fails closed and frees its slot."""
    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.02)
    monkeypatch.setattr(broker_mod, "BROKER_READ_GRACE_SECS", 0.01)

    opening_pool = _StubPool(_pg_row(status="running", progress_seq=5))
    hang_pool = False

    def _idle_then_wedge_pg() -> None:
        nonlocal hang_pool
        hang_pool = True
        return None

    async def _resolve_pg() -> Any:
        if hang_pool:
            await asyncio.Event().wait()
        return opening_pool

    pubsub = _StubPubSub([_idle_then_wedge_pg])
    redis = _StubRedis(pubsub)
    router = create_router(
        None,
        redis,
        schema=_SCHEMA_LABEL,
        resolve_pg_pool=_resolve_pg,
        sse_heartbeat_interval=_HEARTBEAT,
        max_sse_connections=1,
    )
    endpoint = next(
        route.endpoint
        for route in router.routes
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream")
    )

    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(2.0):
            response = await endpoint(
                job_id=_JOB_ID,
                request=_mock_request(),
                last_event_id=None,
                pg_pool=opening_pool,
                redis_client=redis,
                schema=_SCHEMA_LABEL,
            )
            frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress"]
    assert pubsub.closed is True
    unavailable = [
        entry for entry in captured if entry["event"] == "sse-progress-reconcile-unavailable"
    ]
    assert [entry.get("error_type") for entry in unavailable] == ["TimeoutError"]

    # The single SSE permit was released cleanly.
    hang_pool = False
    retried = await endpoint(
        job_id=_JOB_ID,
        request=_mock_request(),
        last_event_id=None,
        pg_pool=opening_pool,
        redis_client=redis,
        schema=_SCHEMA_LABEL,
    )
    assert retried.status_code == 200
    await _read_frames(retried, limit=1)
