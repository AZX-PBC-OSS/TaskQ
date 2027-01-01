"""Single-job keepalive reconciliation against the job's durable row.

Redis pub/sub is fire-and-forget, so a published terminal event can be dropped,
or lost in a resubscribe gap. Every keepalive tick of a single-job stream
therefore reads the job's own row - ``jobs`` first, then ``jobs_archive`` for a
job pruned mid-stream - and

- ends the stream when PostgreSQL proves the job terminal, even when the
  durable ``progress_seq`` equals the seq the stream already emitted (the
  terminal write's ``greatest()`` expression can leave the cursor standing);
- forwards the durable snapshot when a live job's ``progress_seq`` moved past
  the stream's cursor, and keeps the keepalive without rewinding the cursor
  when it did not;
- ends the stream without ``event: done`` when the read cannot be answered (no
  live pool, checkout or read timeout, PostgreSQL outage) or the row is in
  neither table, so an outage never hides behind endless keepalives.

Nothing a reconciliation read produces outlives the admission gates: a session
revoked, per-job authorization revoked, or owner readiness lost while the
PostgreSQL await is in flight blocks the frame or keepalive it would have
produced.

Every case drives the production route (``create_router`` ->
``_serve_progress_stream`` -> ``_event_generator``) over stub PostgreSQL and
Redis doubles. Frames are pulled one at a time, so a test can change the server
between two ticks exactly where a real publish drop or revocation would land,
without sleeping.
"""

import asyncio
import contextlib
import functools
import json
from collections.abc import Awaitable, Callable
from typing import Any, Literal

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

import asyncpg
import structlog.testing
from fastapi import HTTPException, Request
from fastapi.routing import APIRoute
from sse_starlette.event import ServerSentEvent

import taskq.web.progress as progress_mod
from taskq.web.progress import create_router
from tests.web_progress.conftest import HEARTBEAT as _HEARTBEAT
from tests.web_progress.conftest import JOB_ID as _JOB_ID
from tests.web_progress.conftest import SCHEMA_LABEL as _SCHEMA_LABEL
from tests.web_progress.conftest import StubPool as _StubPool
from tests.web_progress.conftest import StubPubSub as _StubPubSub
from tests.web_progress.conftest import StubRedis as _StubRedis
from tests.web_progress.conftest import make_progress_event as _make_event
from tests.web_progress.conftest import mock_request as _mock_request
from tests.web_progress.conftest import pg_row as _pg_row
from tests.web_progress.conftest import redis_progress_msg as _redis_msg

pytestmark = [pytest.mark.fastapi]


# ── Doubles ───────────────────────────────────────────────────────────────


class _ScriptedPool:
    """PostgreSQL pool double serving scripted rows, live table then archive.

    ``live`` and ``archived`` are read in order per table, and the last row
    keeps answering afterwards because a durable row does not vanish between
    reads. A ``None`` entry scripts the miss that sends the read on to the
    archive (or proves the row is gone).

    ``fail`` makes the next checkout (``phase="acquire"``, the ``BoundedPool``
    timeout shape) or the next read (``phase="read"``, a statement timeout)
    raise, and ``heal`` ends that outage, so one stream can see a healthy pool
    and its next tick an outage.

    ``on_read`` runs before every read answers, which is how a test changes the
    world - revoke a session, advance a clock - while the reconciliation's
    PostgreSQL await is in flight.
    """

    def __init__(
        self,
        *,
        live: list[dict[str, Any] | None],
        archived: list[dict[str, Any] | None] | None = None,
    ) -> None:
        self.live = list(live)
        self.archived = list(archived or [])
        self.reads: list[str] = []
        self.on_read: Callable[[], None] | None = None
        self.read_started: asyncio.Event | None = None
        self.hang: asyncio.Event | None = None
        self._last: dict[str, dict[str, Any] | None] = {"jobs": None, "jobs_archive": None}
        self._error: BaseException | None = None
        self._error_phase: Literal["acquire", "read"] = "read"

    def fail(self, error: BaseException, *, phase: Literal["acquire", "read"] = "read") -> None:
        """Make the next checkout (``acquire``) or read (``read``) raise *error*."""
        self._error = error
        self._error_phase = phase

    def heal(self) -> None:
        """End the scripted outage."""
        self._error = None

    def reseed(self, *, live: list[dict[str, Any] | None]) -> None:
        """Script the rows a later stream reads."""
        self.live = list(live)

    def wedge(self) -> None:
        """Make every read block until ``unwedge``: a database that stopped answering."""
        self.hang = asyncio.Event()

    def unwedge(self) -> None:
        """Let reads answer again."""
        if self.hang is not None:
            self.hang.set()
            self.hang = None

    def acquire(self, *, timeout: float | None = None) -> "_ScriptedAcquire":
        if self._error is not None and self._error_phase == "acquire":
            raise self._error
        return _ScriptedAcquire(self)

    def next_row(self, table: str) -> dict[str, Any] | None:
        self.reads.append(table)
        if self.on_read is not None:
            self.on_read()
        if self._error is not None and self._error_phase == "read":
            raise self._error
        queue = self.live if table == "jobs" else self.archived
        if queue:
            self._last[table] = queue.pop(0)
        return self._last[table]


class _NullTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None


class _ScriptedConn:
    def __init__(self, pool: _ScriptedPool) -> None:
        self._pool = pool

    def transaction(self, *, readonly: bool = False) -> _NullTransaction:
        return _NullTransaction()

    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        assert "progress_seq" in query, (
            f"the stream reads the job progress projection only; got {query[:120]!r}"
        )
        if self._pool.read_started is not None:
            self._pool.read_started.set()
        if self._pool.hang is not None:
            await self._pool.hang.wait()
        return self._pool.next_row("jobs_archive" if "jobs_archive" in query else "jobs")


class _ScriptedAcquire:
    def __init__(self, pool: _ScriptedPool) -> None:
        self._pool = pool

    async def __aenter__(self) -> _ScriptedConn:
        return _ScriptedConn(self._pool)

    async def __aexit__(self, *args: object) -> None:
        pass


class _ManualClock:
    """A monotonic clock the test advances instead of sleeping."""

    def __init__(self, start: float = 1000.0) -> None:
        self._now = start

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


# ── Production route under stub resources ─────────────────────────────────


def _stream_endpoint(
    pool: Any,
    pubsub: Any,
    *,
    pg_resolver: Callable[[], Awaitable[Any]] | None = None,
    **router_kwargs: Any,
) -> Callable[..., Awaitable[Any]]:
    """The production ``progress_stream`` endpoint over *pool* and *pubsub*.

    One SSE permit, so a replacement stream's admission is proof the ended
    stream released its slot.
    """
    redis = _StubRedis(pubsub)
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the asyncpg pool the route reads.
        redis,  # pyright: ignore[reportArgumentType]  # Why: duck-typed stub stands in for the redis client.
        schema=_SCHEMA_LABEL,
        resolve_pg_pool=pg_resolver,
        sse_heartbeat_interval=_HEARTBEAT,
        max_sse_connections=1,
        **router_kwargs,
    )
    for route in router.routes:
        if isinstance(route, APIRoute) and route.path.endswith("/progress/stream"):
            # Bind the dependency-provided handles the way the graph would.
            return functools.partial(
                route.endpoint, pg_pool=pool, redis_client=redis, schema=_SCHEMA_LABEL
            )
    raise AssertionError("progress stream route not found")


async def _open_stream(endpoint: Callable[..., Awaitable[Any]]) -> Any:
    return await endpoint(job_id=_JOB_ID, request=_mock_request(), last_event_id=None)


async def _read_frames(
    response: Any,
    *,
    limit: int | None = None,
    on_first_frame: Callable[[], None] | None = None,
) -> list[ServerSentEvent]:
    """Read frames to stream end or up to *limit*, then release the body.

    ``on_first_frame`` runs once the opening snapshot has arrived: the seam a
    test uses to drop a publish, revoke a grant, or start an outage exactly
    between two ticks.
    """
    frames: list[ServerSentEvent] = []
    async with contextlib.aclosing(response.body_iterator) as body:
        async for frame in body:
            frames.append(frame)
            if len(frames) == 1 and on_first_frame is not None:
                on_first_frame()
            if limit is not None and len(frames) >= limit:
                break
    return frames


def _ids(frames: list[ServerSentEvent]) -> list[int]:
    return [int(frame.id) for frame in frames if frame.id is not None]


def _reconcile_logs(logs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [entry for entry in logs if str(entry["event"]).startswith("sse-progress-reconcile")]


async def _assert_replacement_stream_is_admitted(
    endpoint: Callable[..., Awaitable[Any]], pool: _ScriptedPool
) -> None:
    """A stream ended: its SSE permit is back, so a replacement is served.

    The double is made healthy and re-scripted first: the ended stream's outages,
    wedges, and read hooks belong to it, not to the connection that follows.
    """
    pool.on_read = None
    pool.heal()
    pool.unwedge()
    pool.reseed(live=[_pg_row(status="running", progress_seq=5)])
    replacement = await _open_stream(endpoint)
    assert replacement.status_code == 200, (
        "the ended stream must release its SSE permit, or the mount's cap leaks one slot per ending"
    )
    await _read_frames(replacement, limit=1)


# ── A dropped terminal publish is resolved from the durable row ───────────


@pytest.mark.asyncio
async def test_dropped_terminal_publish_ends_the_stream_from_the_live_row() -> None:
    """A terminal row at the seq already emitted still closes the stream.

    The stream's snapshot is the running row at seq 5; the job then finishes
    with the cursor standing still and the terminal publish is dropped. The
    keepalive tick must deliver the durable terminal frame and close, or the
    browser sits on keepalives for a job that is over.
    """
    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5, progress_state={"step": 5}),
            _pg_row(status="succeeded", progress_seq=5, progress_state={"step": 6}),
        ]
    )
    pubsub = _StubPubSub([None])

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(_stream_endpoint(pool, pubsub))
        frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert _ids(frames) == [5, 5], "the terminal frame carries the durable row's own seq"
    assert json.loads(frames[1].data) == {"step": 6}, (
        "the terminal frame is the durable snapshot, not the opening one"
    )
    assert pool.reads == ["jobs", "jobs"], "a live row must be answered without reading the archive"
    assert pubsub.unsubscribed is True and pubsub.closed is True
    assert _reconcile_logs(logs) == []


@pytest.mark.asyncio
async def test_terminal_row_behind_the_wire_cursor_still_closes_the_stream() -> None:
    """A lost flush can leave the durable terminal behind frames already sent.

    The first attempt's publishes advanced the wire cursor without reaching
    Postgres. A replacement attempt then terminalized the behind row and its
    publish was dropped. Its lower durable seq is not a reason to suppress the
    terminal snapshot and leave the browser on stale progress.
    """
    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=0, progress_state={}),
            _pg_row(
                status="failed",
                progress_seq=2,
                progress_state={"percent": 25, "detail": "replacement failed"},
            ),
        ]
    )
    pubsub = _StubPubSub(
        [
            *[_redis_msg(_make_event(seq=seq, step=seq)) for seq in range(1, 6)],
            None,
        ]
    )

    response = await _open_stream(_stream_endpoint(pool, pubsub))
    frames = await _read_frames(response)

    assert [frame.event for frame in frames] == [
        *(["progress"] * 6),
        "terminal",
        "done",
    ]
    assert _ids(frames) == [0, 1, 2, 3, 4, 5, 5]
    assert json.loads(frames[-2].data) == {"percent": 25, "detail": "replacement failed"}


@pytest.mark.asyncio
async def test_pruned_job_terminal_row_is_read_from_the_archive() -> None:
    """A job pruned to ``jobs_archive`` mid-stream still closes the stream.

    The row leaves ``jobs`` between two ticks: the live read misses, the
    archive read answers the terminal row, and the stream ends normally
    instead of looking like an outage.
    """
    pool = _ScriptedPool(
        live=[_pg_row(status="running", progress_seq=5), None],
        archived=[_pg_row(status="succeeded", progress_seq=5, progress_state={"step": 7})],
    )
    pubsub = _StubPubSub([None])

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(_stream_endpoint(pool, pubsub))
        frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress", "terminal", "done"]
    assert _ids(frames) == [5, 5]
    assert json.loads(frames[1].data) == {"step": 7}
    assert pool.reads == ["jobs", "jobs", "jobs_archive"], (
        "the archive is read only after the live table has no row"
    )
    assert pubsub.closed is True
    assert _reconcile_logs(logs) == []


# ── A live row moves the cursor forward, never back ───────────────────────


@pytest.mark.asyncio
async def test_newer_durable_progress_is_forwarded_and_advances_the_cursor() -> None:
    """A durable snapshot past the cursor is delivered and moves the cursor.

    The duplicate ``progress`` for the same seq that the channel replays
    afterwards must be filtered, which only holds if the reconciliation
    advanced the cursor to the durable seq.
    """
    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5, progress_state={"step": 5}),
            _pg_row(status="running", progress_seq=9, progress_state={"step": 9}),
        ]
    )
    pubsub = _StubPubSub([None, _redis_msg(_make_event(seq=9)), _redis_msg(_make_event(seq=10))])

    response = await _open_stream(_stream_endpoint(pool, pubsub))
    frames = await _read_frames(response, limit=3)

    assert _ids(frames) == [5, 9, 10], (
        f"expected the durable snapshot then the live tail: {frames!r}"
    )
    assert json.loads(frames[1].data) == {"step": 9}, (
        "the forwarded frame is the durable snapshot the tick read"
    )
    assert frames[2].event == "progress"


@pytest.mark.parametrize("durable_seq", [5, 4], ids=["unchanged", "older"])
@pytest.mark.asyncio
async def test_unchanged_or_older_durable_row_keeps_the_keepalive_without_rewinding(
    durable_seq: int,
) -> None:
    """A row at or behind the cursor keeps the keepalive and never rewinds it.

    The channel's duplicate ``progress`` at the cursor that follows must still
    be filtered: an older durable row that moved the cursor backwards would
    re-deliver it as new.
    """
    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5, progress_state={"step": 5}),
            _pg_row(status="running", progress_seq=durable_seq, progress_state={"step": 1}),
        ]
    )
    pubsub = _StubPubSub([None, _redis_msg(_make_event(seq=5))])

    response = await _open_stream(_stream_endpoint(pool, pubsub))
    frames = await _read_frames(response, limit=3)

    assert frames[0].event == "progress"
    assert [frame.comment for frame in frames[1:]] == ["keepalive", "keepalive"], (
        f"a row at or behind the cursor must keep the stream on keepalives: {frames!r}"
    )
    assert _ids(frames) == [5], "the cursor must not move, so the duplicate stays filtered"
    assert pool.reads == ["jobs", "jobs", "jobs"], (
        f"each keepalive tick must reconcile against jobs without reading the archive: {pool.reads!r}"
    )


# ── An unanswerable tick ends the stream without ``done`` ─────────────────


@pytest.mark.parametrize(
    ("error", "phase", "expected_type"),
    [
        (
            asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
            "read",
            "QueryCanceledError",
        ),
        (
            HTTPException(status_code=503, detail="no database connection became available"),
            "acquire",
            "HTTPException",
        ),
    ],
    ids=["statement-timeout", "checkout-timeout"],
)
@pytest.mark.asyncio
async def test_reconcile_outage_ends_the_stream_without_done_and_frees_the_slot(
    error: BaseException,
    phase: Literal["acquire", "read"],
    expected_type: str,
) -> None:
    """A tick PostgreSQL cannot answer ends the stream instead of hiding the outage.

    Endless keepalives through an outage are the failure this replaces: the
    browser must reconnect, so the stream closes without ``event: done`` and
    releases its permit and subscription.
    """
    pool = _ScriptedPool(live=[_pg_row(status="running", progress_seq=5)])
    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub)

    def _start_the_outage() -> None:
        pool.fail(error, phase=phase)

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        frames = await _read_frames(response, on_first_frame=_start_the_outage)

    assert [frame.event for frame in frames] == ["progress"], "the outage tick emits no frame"
    assert pubsub.unsubscribed is True and pubsub.closed is True
    unavailable = [
        entry for entry in logs if entry["event"] == "sse-progress-reconcile-unavailable"
    ]
    assert len(unavailable) == 1, f"expected one reconcile-unavailable warning: {logs!r}"
    assert unavailable[0]["error_type"] == expected_type

    await _assert_replacement_stream_is_admitted(endpoint, pool)


@pytest.mark.asyncio
async def test_resolver_reporting_no_live_pool_ends_the_stream_without_done() -> None:
    """A resolver with no pool to report is the same outage as a failed read."""
    opening = _StubPool(_pg_row(status="running", progress_seq=5))
    live: dict[str, Any] = {"pool": opening}

    async def _resolve() -> Any:
        return live["pool"]

    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(opening, pubsub, pg_resolver=_resolve)

    def _retire_the_pool() -> None:
        live["pool"] = None

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        frames = await _read_frames(response, on_first_frame=_retire_the_pool)

    assert [frame.event for frame in frames] == ["progress"]
    unavailable = [
        entry for entry in logs if entry["event"] == "sse-progress-reconcile-unavailable"
    ]
    assert [entry["error_type"] for entry in unavailable] == ["no_live_pool"]

    live["pool"] = opening
    replacement = await _open_stream(endpoint)
    assert replacement.status_code == 200, "the ended stream must release its SSE permit"
    await _read_frames(replacement, limit=1)


@pytest.mark.asyncio
async def test_sql_error_propagates_instead_of_masquerading_as_an_outage() -> None:
    """A SQL error is this code's bug, not an outage: it must not be swallowed.

    The outage classification is deliberately narrow (connection loss,
    cancellation, socket and deadline failures). Anything else propagating out
    of the read is a statement this code got wrong, so it reaches the host
    instead of reading as a database that stopped answering.
    """
    pool = _ScriptedPool(live=[_pg_row(status="running", progress_seq=5)])
    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub)
    syntax_error = asyncpg.exceptions.PostgresSyntaxError('syntax error at or near "SELEC"')

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(asyncpg.exceptions.PostgresSyntaxError),
    ):
        response = await _open_stream(endpoint)
        await _read_frames(response, on_first_frame=lambda: pool.fail(syntax_error))

    assert _reconcile_logs(logs) == [], "a SQL bug must never be reported as an outage"
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_row_in_neither_table_ends_the_stream_without_done() -> None:
    """A row that is in neither table is reported as missing, not as an outage.

    The distinction is what an operator needs: a pruned or purged job is not a
    database that stopped answering.
    """
    pool = _ScriptedPool(live=[_pg_row(status="running", progress_seq=5), None], archived=[None])
    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub)

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        frames = await _read_frames(response)

    assert [frame.event for frame in frames] == ["progress"]
    assert pubsub.closed is True
    missing = [entry for entry in logs if entry["event"] == "sse-progress-reconcile-missing"]
    assert len(missing) == 1, f"expected one reconcile-missing warning: {logs!r}"
    assert missing[0]["job_id"] == str(_JOB_ID)
    assert [entry for entry in logs if entry["event"] == "sse-progress-reconcile-unavailable"] == []

    await _assert_replacement_stream_is_admitted(endpoint, pool)


# ── The PostgreSQL await cannot outlive stream admission ──────────────────


def _assert_stopped_at_admission(
    frames: list[ServerSentEvent], logs: list[dict[str, Any]], *, event: str
) -> dict[str, Any]:
    """The tick produced nothing at all: no frame, no keepalive, no ``done``."""
    assert [frame.event for frame in frames] == ["progress"], (
        f"a denied admission must block the tick's frame and keepalive: {frames!r}"
    )
    denials = [entry for entry in logs if entry["event"] == event]
    assert len(denials) == 1, f"expected exactly one {event}: {logs!r}"
    assert denials[0]["stream_phase"] == "streaming"
    return denials[0]


class _VerifierCrashError(RuntimeError):
    """An unexpected host session-verifier failure."""


@pytest.mark.parametrize(
    ("outcome", "expected_event"),
    [("false", "sse-session-revoked"), ("raises", "sse-session-verifier-error")],
    ids=["revoked", "verifier-crash"],
)
@pytest.mark.asyncio
async def test_session_denied_during_the_reconcile_read_blocks_its_frame(
    outcome: Literal["false", "raises"], expected_event: str
) -> None:
    """A session revoked, or a verifier that crashed, while the read waits sends nothing.

    The gate reports each outcome as itself - ``sse-session-revoked`` for an
    ordinary ``False`` and ``sse-session-verifier-error`` for a raising
    verifier - and neither may leak the terminal frame the read produced.
    """
    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5),
            _pg_row(status="succeeded", progress_seq=5),
        ]
    )
    deny = {"violated": False}

    async def _verifier(request: Request) -> bool:
        if deny["violated"] and outcome == "raises":
            raise _VerifierCrashError("session store unreachable")
        return not (deny["violated"] and outcome == "false")

    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub, session_verifier=_verifier)

    def _deny_during_the_read() -> None:
        pool.on_read = lambda: deny.__setitem__("violated", True)

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        frames = await _read_frames(response, on_first_frame=_deny_during_the_read)

    denial = _assert_stopped_at_admission(frames, logs, event=expected_event)
    if outcome == "raises":
        assert denial["error_type"] == "_VerifierCrashError"
    assert pubsub.closed is True

    deny["violated"] = False
    await _assert_replacement_stream_is_admitted(endpoint, pool)


@pytest.mark.asyncio
async def test_job_authorization_revoked_during_the_reconcile_read_blocks_its_frame(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Authorization revoked while the reconciliation waits gets no terminal frame.

    The heartbeat-bounded re-check only fires once a heartbeat interval has
    passed, so the read itself advances the injected clock: the tick's own
    pre-read check ran before the revocation and must not speak for the frame
    that follows it.
    """
    clock = _ManualClock()
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)
    allow = {"granted": True}

    async def _authorizer(request: Request, job_id: Any) -> bool:
        return allow["granted"]

    def _revoke() -> None:
        allow["granted"] = False
        clock.advance(_HEARTBEAT.total_seconds() * 2)

    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5),
            _pg_row(status="succeeded", progress_seq=5),
        ]
    )
    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub, authorize_job=_authorizer)

    def _revoke_during_the_read() -> None:
        pool.on_read = _revoke

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        frames = await _read_frames(response, on_first_frame=_revoke_during_the_read)

    _assert_stopped_at_admission(frames, logs, event="sse-job-authorization-revoked")
    assert pubsub.closed is True

    allow["granted"] = True
    await _assert_replacement_stream_is_admitted(endpoint, pool)


@pytest.mark.asyncio
async def test_owner_readiness_loss_during_the_reconcile_read_blocks_its_frame() -> None:
    """Owner readiness lost while the reconciliation waits gets no terminal frame."""
    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5),
            _pg_row(status="succeeded", progress_seq=5),
        ]
    )
    ready = {"live": True}

    def _pool_readiness(request: Request) -> bool:
        return ready["live"]

    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub, pool_readiness=_pool_readiness)

    def _lose_readiness_during_the_read() -> None:
        pool.on_read = lambda: ready.__setitem__("live", False)

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        frames = await _read_frames(response, on_first_frame=_lose_readiness_during_the_read)

    _assert_stopped_at_admission(frames, logs, event="sse-pool-unavailable")
    assert pubsub.closed is True

    ready["live"] = True
    await _assert_replacement_stream_is_admitted(endpoint, pool)


@pytest.mark.asyncio
async def test_reconcile_read_is_bounded_by_the_stream_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A database that stops answering ends the stream instead of pinning it."""
    monkeypatch.setattr(progress_mod, "_STREAM_PG_READ_TIMEOUT_SECS", 0.02)
    monkeypatch.setattr(progress_mod._stream_broker, "BROKER_READ_GRACE_SECS", 0.01)

    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5),
            _pg_row(status="succeeded", progress_seq=5),
        ]
    )
    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub)

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        frames = await _read_frames(response, on_first_frame=pool.wedge)

    assert [frame.event for frame in frames] == ["progress"]
    unavailable = [
        entry for entry in logs if entry["event"] == "sse-progress-reconcile-unavailable"
    ]
    assert [entry["error_type"] for entry in unavailable] == ["TimeoutError"]

    await _assert_replacement_stream_is_admitted(endpoint, pool)


@pytest.mark.asyncio
async def test_cancellation_during_the_reconcile_read_propagates_and_releases_resources() -> None:
    """Client cancellation wins over the durable wait and is not an outage.

    The PostgreSQL read is a new suspension point in the stream. Cancelling
    there must propagate unchanged, release the subscription and SSE permit,
    and avoid misreporting the disconnect as a reconciliation failure.
    """
    pool = _ScriptedPool(
        live=[
            _pg_row(status="running", progress_seq=5),
            _pg_row(status="succeeded", progress_seq=5),
        ]
    )
    pubsub = _StubPubSub([None])
    endpoint = _stream_endpoint(pool, pubsub)

    with structlog.testing.capture_logs() as logs:
        response = await _open_stream(endpoint)
        pool.read_started = asyncio.Event()
        reader = asyncio.create_task(_read_frames(response, on_first_frame=pool.wedge))
        await asyncio.wait_for(pool.read_started.wait(), timeout=1.0)
        reader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reader

    assert pubsub.closed is True
    assert pubsub.unsubscribed is True
    assert _reconcile_logs(logs) == []

    await _assert_replacement_stream_is_admitted(endpoint, pool)
