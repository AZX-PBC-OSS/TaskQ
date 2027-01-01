"""Programmatic settings on the standalone progress router.

``create_router(settings=...)`` accepts a loaded :class:`TaskQSettings`, a
mapping of settings field names to raw values, or ``None`` (the environment
cascade). The resolved instance - not a conflicting ambient environment - owns
the router's schema default, pool-checkout bound, and SSE connection cap, and
two routers in one process keep their own.

Each value is observed where it takes effect on a real request: the schema in
the SQL the route runs and the Redis channel it subscribes to, the checkout
bound handed to the pool, connection admission at the cap, and the response
body. The pool and pubsub are doubles of the two external boundaries, so no
database or broker is involved.
"""

import asyncio
import contextlib
import os
from datetime import timedelta
from typing import Any
from uuid import UUID

import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

from dotenvmodel import ValidationError
from fastapi import APIRouter, FastAPI, Request
from fastapi.testclient import TestClient

from taskq.constants import progress_channel
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.web.progress import create_router
from tests._sse_asgi import settled_sse_shutdown_watcher
from tests.web_progress.conftest import ClientDouble

pytestmark = [pytest.mark.fastapi]

_JOB_ID = UUID("00000000-0000-0000-0000-000000000001")


def _pg_row(*, status: str = "running", progress_seq: int = 5) -> dict[str, Any]:
    return {
        "status": status,
        "progress_seq": progress_seq,
        "progress_state": {"step": 1},
    }


class _NullTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_exc: object) -> bool:
        return False


class _Conn:
    def __init__(self, row: dict[str, Any] | None, queries: list[str]) -> None:
        self._row = row
        self._queries = queries

    def transaction(self, *, readonly: bool = False) -> _NullTransaction:
        return _NullTransaction()

    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        self._queries.append(query)
        return self._row


class _Checkout:
    def __init__(self, row: dict[str, Any] | None, queries: list[str]) -> None:
        self._row = row
        self._queries = queries

    async def __aenter__(self) -> _Conn:
        return _Conn(self._row, self._queries)

    async def __aexit__(self, *_exc: object) -> bool:
        return False


class _ParkedCheckout:
    """A checkout that parks until cancelled, holding the request's SSE slot."""

    def __init__(self, entered: asyncio.Event) -> None:
        self._entered = entered

    async def __aenter__(self) -> Any:
        self._entered.set()
        await asyncio.Event().wait()
        raise AssertionError(
            "unreachable"
        )  # pragma: no cover  # Why: the await above only returns by cancellation.

    async def __aexit__(self, *_exc: object) -> bool:
        return False


class _RecordingPool:
    """asyncpg pool double recording the SQL and checkout bounds it is given."""

    def __init__(self, row: dict[str, Any] | None, *, park_first_checkout: bool = False) -> None:
        self.row = row
        self.queries: list[str] = []
        self.acquire_timeouts: list[float | None] = []
        self.checkout_entered = asyncio.Event()
        self._park_first_checkout = park_first_checkout
        self._checkouts = 0

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.acquire_timeouts.append(timeout)
        self._checkouts += 1
        if self._park_first_checkout and self._checkouts == 1:
            return _ParkedCheckout(self.checkout_entered)
        return _Checkout(self.row, self.queries)


class _StubPubSub:
    def __init__(self) -> None:
        self.subscribed_channels: list[str | bytes] = []
        self.unsubscribed = False
        self.closed = False

    async def subscribe(self, channel: str | bytes) -> None:
        self.subscribed_channels.append(channel)

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message's signature.
    ) -> dict[str, Any] | None:
        return None

    async def unsubscribe(self, channel: str | bytes) -> None:
        self.unsubscribed = True

    async def aclose(self) -> None:
        self.closed = True


class _StubRedis:
    def __init__(self, pubsub: _StubPubSub) -> None:
        self._pubsub = pubsub

    def pubsub(self) -> _StubPubSub:
        return self._pubsub


def _mounted(*routers: tuple[str, APIRouter]) -> FastAPI:
    app = FastAPI()
    for prefix, router in routers:
        app.include_router(router, prefix=prefix)
    return app


def _loaded(**env_values: str) -> TaskQSettings:
    """A loaded settings instance for a dev-labeled host.

    A loaded instance is self-contained, so the environment label is stated
    here rather than inherited from the test process.
    """
    return TaskQSettings.load_from_dict({"TASKQ_ENVIRONMENT": "dev", **env_values})


# ── Accepted forms ─────────────────────────────────────────────────────


def test_a_mapping_supplies_the_schema_and_checkout_bound() -> None:
    """A mapping's values reach the request: the schema names the SQL, and
    ``admin_acquire_timeout`` is the bound the pool checkout is given."""
    pool = _RecordingPool(_pg_row(progress_seq=7))
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        settings={"schema_name": "injected_schema", "admin_acquire_timeout": "0.25"},
    )
    client = TestClient(_mounted(("/jobs", router)))

    response = client.get(f"/jobs/api/job/{_JOB_ID}/state")

    assert response.status_code == 200, response.text
    assert response.json() == {
        "status": "running",
        "progress_state": {"step": 1},
        "progress_seq": 7,
    }
    assert pool.queries == [
        'SELECT progress_state, progress_seq, status FROM "injected_schema".jobs WHERE id = $1'
    ]
    assert pool.acquire_timeouts == [0.25]


def test_a_mapping_overrides_the_environment_it_does_not_replace_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unnamed fields keep the ambient configuration, so a mapping is a set
    of overrides layered on ``TASKQ_*`` rather than a detached model: the
    mapping's schema wins over the ambient one, and the ambient checkout
    bound it does not name still applies."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient_schema")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "1.5")
    pool = _RecordingPool(_pg_row())
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        settings={"schema_name": "mapped_schema"},
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert pool.queries == [
        'SELECT progress_state, progress_seq, status FROM "mapped_schema".jobs WHERE id = $1'
    ]
    assert pool.acquire_timeouts == [1.5]


def test_settings_none_keeps_the_environment_cascade(monkeypatch: pytest.MonkeyPatch) -> None:
    """The default form is unchanged: the environment decides."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient_schema")
    pool = _RecordingPool(_pg_row())
    router = create_router(pool, None)  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert pool.queries == [
        'SELECT progress_state, progress_seq, status FROM "ambient_schema".jobs WHERE id = $1'
    ]


@pytest.mark.parametrize("settings_cls", [TaskQSettings, WorkerSettings])
def test_an_unloaded_settings_instance_is_refused(settings_cls: type[TaskQSettings]) -> None:
    """A bare instance has field defaults but no validated topology, so it
    would answer the schema and auth gate from values nobody chose."""
    with pytest.raises(ValueError, match="never ran a load"):
        create_router(
            _RecordingPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            None,
            settings=settings_cls(),
        )


@pytest.mark.parametrize(
    "settings",
    [42, object(), ["schema_name"], "taskq"],
    ids=["int", "object", "list", "str"],
)
def test_a_settings_type_that_is_neither_settings_nor_mapping_is_refused(
    settings: object,
) -> None:
    with pytest.raises(TypeError, match="loaded TaskQSettings"):
        create_router(
            _RecordingPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            None,
            settings=settings,  # type: ignore[arg-type]  # Why: the runtime type guard is what this pins; the annotation forbids the value on purpose.
        )


def test_a_mapping_with_an_unknown_field_is_refused() -> None:
    """A misspelt key must not be silently dropped: the router would then
    serve from a default the caller believed it had configured."""
    with pytest.raises(ValueError, match="schema_nmae"):
        create_router(
            _RecordingPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            None,
            settings={"schema_nmae": "typo_schema"},
        )


def test_a_mapping_with_an_invalid_schema_is_refused() -> None:
    """``schema_name`` reaches SQL as an interpolated identifier, so it is
    validated where it enters - at settings load, before any router exists."""
    with pytest.raises(ValidationError, match="schema_name"):
        create_router(
            _RecordingPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            None,
            settings={"schema_name": "bad schema; DROP TABLE jobs;--"},
        )


# ── Schema precedence ──────────────────────────────────────────────────


def test_an_explicit_schema_wins_over_the_settings_schema() -> None:
    pool = _RecordingPool(_pg_row())
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        schema="explicit_schema",
        settings=_loaded(TASKQ_SCHEMA_NAME="settings_schema"),
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"explicit_schema".jobs' in pool.queries[0]


def test_an_explicit_schema_replaces_an_invalid_mapping_schema_before_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unused mapping or ambient schema cannot reject the explicit schema
    that replaces it before any request reaches SQL."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "also-invalid")
    pool = _RecordingPool(_pg_row())
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        schema="explicit_schema",
        settings={"schema_name": "invalid-schema"},
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"explicit_schema".jobs' in pool.queries[0]


def test_an_explicit_sse_cap_replaces_an_invalid_mapping_cap_before_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The explicit connection limit wins without first validating the raw
    mapping or ambient limit it supersedes."""
    monkeypatch.setenv("TASKQ_PROGRESS_MAX_SSE_CONNECTIONS", "also-not-a-number")
    router = create_router(
        _RecordingPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        settings={"progress_max_sse_connections": "not-a-number"},
        max_sse_connections=1,
    )

    assert router is not None


def test_settings_without_a_configured_schema_keep_the_taskq_default() -> None:
    """The last fallback is the model default, so an injected instance that
    never configured a schema serves ``taskq``."""
    pool = _RecordingPool(_pg_row())
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        settings=_loaded(),
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"taskq".jobs' in pool.queries[0]


def test_a_supplied_settings_schema_is_the_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """The loaded instance decides: a conflicting ambient schema is not read."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient_schema")
    pool = _RecordingPool(_pg_row())
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        settings=_loaded(TASKQ_SCHEMA_NAME="settings_schema"),
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"settings_schema".jobs' in pool.queries[0]


def test_a_per_request_schema_resolver_stays_authoritative() -> None:
    """The embedded admin moves its own mount onto a replacement bundle's
    schema per request; injected settings must not freeze that away."""

    def resolve_schema(request: Request) -> str:
        return "request_schema"

    pool = _RecordingPool(_pg_row())
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        None,
        settings=_loaded(TASKQ_SCHEMA_NAME="settings_schema"),
        resolve_schema=resolve_schema,
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"request_schema".jobs' in pool.queries[0]


# ── A client's schema beside the settings ───────────────────────────────
#
# A ``TaskQ`` client outranks the settings: its pool, enqueues, and work all
# target the schema it was built with, so inheriting it is the only answer that
# keeps reads and writes on the same one.


def test_a_client_schema_replaces_an_unused_mapping_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unused mapping or ambient schema cannot reject the client's own before
    a request reaches SQL."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "also-invalid")
    pool = _RecordingPool(_pg_row())
    client = ClientDouble(pool=pool, opened=True)
    router = create_router(
        client=client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double.
        settings={"schema_name": "invalid-schema"},
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"taskq".jobs' in pool.queries[0]


def test_the_client_schema_outranks_a_loaded_settings_schema() -> None:
    """A loaded settings instance supplies everything except the schema: the SQL
    the route runs targets the client's own."""
    pool = _RecordingPool(_pg_row())
    client = ClientDouble(pool=pool, opened=True)
    router = create_router(
        client=client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double.
        settings=_loaded(TASKQ_SCHEMA_NAME="settings_schema"),
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"taskq".jobs' in pool.queries[0]


def test_an_explicit_schema_matching_the_client_confirms_it() -> None:
    pool = _RecordingPool(_pg_row())
    client = ClientDouble(schema="client_schema", pool=pool, opened=True)
    router = create_router(
        client=client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double.
        schema="client_schema",
    )

    TestClient(_mounted(("/jobs", router))).get(f"/jobs/api/job/{_JOB_ID}/state")

    assert '"client_schema".jobs' in pool.queries[0]


def test_an_explicit_schema_that_disagrees_with_the_client_is_refused() -> None:
    """Two schemas would mean the routes read one database and the client write
    another, so the disagreement is refused at construction."""
    client = ClientDouble(schema="client_schema", pool=_RecordingPool(_pg_row()))

    with pytest.raises(ValueError, match="does not match the TaskQ client's schema"):
        create_router(
            client=client,  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double.
            schema="other_schema",
        )


# ── Injected limits ────────────────────────────────────────────────────


async def test_the_injected_sse_connection_cap_governs_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One injected permit means one live stream: while the first request
    holds its slot, the next is rejected with 429 rather than queueing. The
    ambient cap disagrees on purpose, so only the injected value can explain
    the rejection."""
    monkeypatch.setenv("TASKQ_PROGRESS_MAX_SSE_CONNECTIONS", "9")
    pool = _RecordingPool(_pg_row(status="succeeded"), park_first_checkout=True)
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        _StubRedis(_StubPubSub()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
        settings={"progress_max_sse_connections": "1"},
        sse_heartbeat_interval=timedelta(milliseconds=10),
    )
    app = _mounted(("/jobs", router))
    stream_url = f"/jobs/api/job/{_JOB_ID}/progress/stream"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = asyncio.create_task(client.get(stream_url))
        try:
            await asyncio.wait_for(pool.checkout_entered.wait(), timeout=5.0)
            rejected = await client.get(stream_url)
        finally:
            first.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await first

    assert rejected.status_code == 429, rejected.text
    assert "progress-stream" in rejected.text


async def test_two_routers_enforce_their_own_injected_sse_caps() -> None:
    """A saturated one-permit mount must not consume the two-permit mount's
    budget: each router's own resolved settings govern its live admissions."""
    alpha_pool = _RecordingPool(_pg_row(status="succeeded"), park_first_checkout=True)
    beta_pool = _RecordingPool(_pg_row(status="succeeded"), park_first_checkout=True)
    app = _mounted(
        (
            "/alpha",
            create_router(
                alpha_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
                _StubRedis(_StubPubSub()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
                settings=_loaded(TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="1"),
                sse_heartbeat_interval=timedelta(milliseconds=10),
            ),
        ),
        (
            "/beta",
            create_router(
                beta_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
                _StubRedis(_StubPubSub()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
                settings=_loaded(TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="2"),
                sse_heartbeat_interval=timedelta(milliseconds=10),
            ),
        ),
    )
    alpha_url = f"/alpha/api/job/{_JOB_ID}/progress/stream"
    beta_url = f"/beta/api/job/{_JOB_ID}/progress/stream"

    async with (
        settled_sse_shutdown_watcher(),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        alpha_first = asyncio.create_task(client.get(alpha_url))
        beta_first = asyncio.create_task(client.get(beta_url))
        try:
            await asyncio.wait_for(alpha_pool.checkout_entered.wait(), timeout=5.0)
            alpha_rejected = await client.get(alpha_url)
            assert alpha_rejected.status_code == 429, alpha_rejected.text

            await asyncio.wait_for(beta_pool.checkout_entered.wait(), timeout=5.0)
            beta_second = await client.get(beta_url)
            assert beta_second.status_code == 200, beta_second.text
        finally:
            for task in (alpha_first, beta_first):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task


async def test_two_routers_with_equal_injected_sse_caps_do_not_share_admission() -> None:
    """Equal limits are still separate router configurations: one mount's
    saturated budget must not reject another mount's first stream."""
    alpha_pool = _RecordingPool(_pg_row(status="succeeded"), park_first_checkout=True)
    beta_pool = _RecordingPool(_pg_row(status="succeeded"))
    app = _mounted(
        (
            "/alpha",
            create_router(
                alpha_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
                _StubRedis(_StubPubSub()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
                settings=_loaded(TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="1"),
            ),
        ),
        (
            "/beta",
            create_router(
                beta_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
                _StubRedis(_StubPubSub()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
                settings=_loaded(TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="1"),
            ),
        ),
    )
    alpha_url = f"/alpha/api/job/{_JOB_ID}/progress/stream"
    beta_url = f"/beta/api/job/{_JOB_ID}/progress/stream"

    async with (
        settled_sse_shutdown_watcher(),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        alpha_first = asyncio.create_task(client.get(alpha_url))
        try:
            await asyncio.wait_for(alpha_pool.checkout_entered.wait(), timeout=5.0)
            beta_response = await client.get(beta_url)
        finally:
            alpha_first.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await alpha_first

    assert beta_response.status_code == 200, beta_response.text


# ── Two routers in one process ─────────────────────────────────────────


def test_two_routers_with_distinct_settings_serve_in_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two mounts in one process keep their own schema, stream channel,
    checkout bound, and body, and nothing mutates the process environment to
    get there."""
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "ambient_schema")
    alpha_pool = _RecordingPool(_pg_row(status="succeeded", progress_seq=11))
    beta_pool = _RecordingPool(_pg_row(status="succeeded", progress_seq=22))
    alpha_pubsub = _StubPubSub()
    beta_pubsub = _StubPubSub()
    app = _mounted(
        (
            "/alpha",
            create_router(
                alpha_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
                _StubRedis(alpha_pubsub),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
                settings=_loaded(
                    TASKQ_SCHEMA_NAME="alpha_schema", TASKQ_ADMIN_ACQUIRE_TIMEOUT="0.5"
                ),
            ),
        ),
        (
            "/beta",
            create_router(
                beta_pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
                _StubRedis(beta_pubsub),  # pyright: ignore[reportArgumentType]  # Why: duck-typed Redis double.
                settings=_loaded(
                    TASKQ_SCHEMA_NAME="beta_schema", TASKQ_ADMIN_ACQUIRE_TIMEOUT="2.5"
                ),
            ),
        ),
    )
    client = TestClient(app)

    alpha_state = client.get(f"/alpha/api/job/{_JOB_ID}/state")
    beta_state = client.get(f"/beta/api/job/{_JOB_ID}/state")
    alpha_stream = client.get(f"/alpha/api/job/{_JOB_ID}/progress/stream")
    beta_stream = client.get(f"/beta/api/job/{_JOB_ID}/progress/stream")

    assert alpha_state.json()["progress_seq"] == 11
    assert beta_state.json()["progress_seq"] == 22
    assert alpha_stream.status_code == 200, alpha_stream.text
    assert beta_stream.status_code == 200, beta_stream.text
    assert (
        alpha_pool.queries
        == ['SELECT progress_state, progress_seq, status FROM "alpha_schema".jobs WHERE id = $1']
        * 2
    )
    assert (
        beta_pool.queries
        == ['SELECT progress_state, progress_seq, status FROM "beta_schema".jobs WHERE id = $1'] * 2
    )
    assert alpha_pool.acquire_timeouts == [0.5, 0.5]
    assert beta_pool.acquire_timeouts == [2.5, 2.5]
    assert alpha_pubsub.subscribed_channels == [progress_channel("alpha_schema", _JOB_ID)]
    assert beta_pubsub.subscribed_channels == [progress_channel("beta_schema", _JOB_ID)]
    assert alpha_pubsub.unsubscribed and alpha_pubsub.closed
    assert beta_pubsub.unsubscribed and beta_pubsub.closed
    assert os.environ["TASKQ_SCHEMA_NAME"] == "ambient_schema"
