"""The run-stream revision query is shared between a run's viewers.

Every connected viewer of a run page polls ``_RUN_REVISION_SQL`` - a four-leg
aggregate - at the stream cadence. Without sharing, one run watched by N
operators costs N aggregates a second over the same rows for the same answer.
``_RevisionMemo`` shares one answer per ``(schema, run_id)`` for one poll
interval and makes a burst of callers wait on the in-flight query instead of
starting another; the stream generator is wired to it, which is what these pins
prove (a memo nobody uses would leave the production cost unchanged).

The TTL is the poll cadence, so the sharing can delay a frame by at most the
interval the next poll would have waited anyway.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin._wf_actions import _RevisionMemo, _stream_generator
from tests._wf_fixtures import seed_flow, seed_running_node

from . import bounded, revision_memo

pytestmark = pytest.mark.integration

#: The revision statement's own signature: no other query on the run-page
#: paths carries this projection alias, so counting it counts polls.
_REVISION_MARKER = "AS revision"


class _RevisionCountingConn:
    """A real connection behind a counter for the revision statement."""

    def __init__(self, conn: Any, polls: list[str]) -> None:
        self._conn = conn
        self._polls = polls

    async def fetchrow(self, sql: str, *args: object) -> Any:
        if _REVISION_MARKER in sql:
            self._polls.append(sql)
        return await self._conn.fetchrow(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


class _RevisionCountingPool:
    """A real pool whose checkouts expose the counting connection."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.polls: list[str] = []

    @property
    def pool(self) -> asyncpg.Pool:
        """The raw pool the memo keys its entries on."""
        return self._pool

    def acquire(self, timeout: float | None = None) -> Any:
        acquired = self._pool.acquire() if timeout is None else self._pool.acquire(timeout=timeout)
        polls = self.polls

        @asynccontextmanager
        async def checkout() -> AsyncGenerator[Any]:
            async with acquired as conn:
                yield _RevisionCountingConn(conn, polls)

        return checkout()


class _CountingConn:
    """Stand-in connection for the memo's own unit pins."""

    def __init__(self, polls: list[str], revision: str | None = None) -> None:
        self._polls = polls
        self._revision = revision

    async def fetchrow(self, sql: str, *args: object) -> dict[str, str]:
        assert "AS revision" in sql, (
            f"_CountingConn models the run-revision poll only; got {sql[:120]!r}"
        )
        self._polls.append(sql)
        await asyncio.sleep(0)
        if self._revision is not None:
            return {"revision": self._revision}
        return {"revision": f"rev-{len(self._polls)}"}


class _CountingPool:
    """A pool double: it is its own raw pool (the memo keys on ``.pool``)."""

    def __init__(self, revision: str | None = None) -> None:
        self.polls: list[str] = []
        self._revision = revision

    @property
    def pool(self) -> _CountingPool:
        return self

    def acquire(self) -> Any:
        polls = self.polls
        revision = self._revision

        @asynccontextmanager
        async def checkout() -> AsyncGenerator[Any]:
            yield _CountingConn(polls, revision)

        return checkout()


async def _seed_run(pool: asyncpg.Pool, schema: str) -> uuid.UUID:
    async with pool.acquire() as conn:
        flow_id = await seed_flow(conn, schema)
        await seed_running_node(conn, schema, flow_id)
    return uuid.UUID(str(flow_id))


async def test_two_viewers_of_one_run_share_one_revision_query(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The wiring: two streams on one run poll the aggregate once.

    Regression caught: the memo existing but the generator still calling the
    statement per viewer - the cost the sharing exists to remove.
    """
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    counted = _RevisionCountingPool(module_pg_pool)
    memo = revision_memo()

    first = _stream_generator(bounded(counted), schema, run_id, 0, memo=memo)
    second = _stream_generator(bounded(counted), schema, run_id, 0, memo=memo)
    try:
        frames = await asyncio.gather(
            asyncio.wait_for(first.__anext__(), timeout=10.0),
            asyncio.wait_for(second.__anext__(), timeout=10.0),
        )
    finally:
        await first.aclose()
        await second.aclose()

    assert all("event: run_state" in frame for frame in frames)
    assert len(counted.polls) == 1, (
        f"two viewers of one run ran {len(counted.polls)} revision aggregates"
    )


async def test_concurrent_cold_calls_share_one_query() -> None:
    """A burst of reconnects costs one aggregate, not one each: callers that
    arrive while the query is in flight wait for it."""
    pool = _CountingPool()
    memo = _RevisionMemo(ttl=1.0, clock=lambda: 0.0)
    run_id = new_uuid()

    results = await asyncio.gather(
        *(memo.revision(pool, "taskq", run_id) for _ in range(5))  # type: ignore[arg-type]  # Why: the memo only needs the checkout surface.
    )

    assert results == ["rev-1"] * 5
    assert len(pool.polls) == 1


async def test_the_answer_is_repolled_after_the_ttl() -> None:
    """Staleness is bounded by the TTL, and a poll after it is a real one."""
    now = [0.0]
    pool = _CountingPool()
    memo = _RevisionMemo(ttl=1.0, clock=lambda: now[0])
    run_id = new_uuid()

    first = await memo.revision(pool, "taskq", run_id)  # type: ignore[arg-type]  # Why: the memo only needs the checkout surface.
    now[0] = 0.5
    still_cached = await memo.revision(pool, "taskq", run_id)  # type: ignore[arg-type]  # Why: same.
    now[0] = 1.5
    refreshed = await memo.revision(pool, "taskq", run_id)  # type: ignore[arg-type]  # Why: same.

    assert first == still_cached == "rev-1"
    assert refreshed == "rev-2"
    assert len(pool.polls) == 2


async def test_different_runs_do_not_share_an_answer() -> None:
    """The key is ``(schema, run_id)``: one run's revision is not another's."""
    pool = _CountingPool()
    memo = _RevisionMemo(ttl=60.0, clock=lambda: 0.0)

    first = await memo.revision(pool, "taskq", new_uuid())  # type: ignore[arg-type]  # Why: the memo only needs the checkout surface.
    second = await memo.revision(pool, "taskq", new_uuid())  # type: ignore[arg-type]  # Why: same.
    other_schema = await memo.revision(pool, "taskq_other", new_uuid())  # type: ignore[arg-type]  # Why: same.

    assert (first, second, other_schema) == ("rev-1", "rev-2", "rev-3")
    assert len(pool.polls) == 3


async def test_each_router_wires_its_own_revision_memo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two mounted admin apps must not share a revision cache.

    The direct memo tests would also pass if ``register_actions`` went back
    to a process-global singleton. Drive the registered stream endpoint
    twice on one router and once on another, with only the subscribe probe
    doubled, and observe which memo each real route hands its stream.
    """
    from types import SimpleNamespace

    from fastapi import APIRouter, Request
    from fastapi.routing import APIRoute

    import taskq.web.admin._wf_actions as actions

    seen: list[object] = []

    async def fake_stream(
        pool: object,
        schema: str,
        run_id: uuid.UUID,
        cursor: int,
        session_verifier: object = None,
        *,
        memo: object,
        resolve_pool: object = None,
    ) -> AsyncGenerator[str, None]:
        del pool, schema, run_id, cursor, session_verifier, resolve_pool
        seen.append(memo)
        yield ": done\n\n"

    monkeypatch.setattr(actions, "_stream_generator", fake_stream)

    class _SubscribeConn:
        async def fetchval(self, sql: str, *args: object) -> bool:
            return True

    class _SubscribePool:
        @property
        def pool(self) -> _SubscribePool:
            return self

        def acquire(self, timeout: float | None = None) -> Any:
            @asynccontextmanager
            async def checkout() -> AsyncGenerator[Any]:
                yield _SubscribeConn()

            return checkout()

    async def invoke(router: APIRouter) -> None:
        route = next(
            r
            for r in router.routes
            if isinstance(r, APIRoute) and r.path == "/api/runs/{run_id}/stream"
        )
        pool = _SubscribePool()
        settings = SimpleNamespace(admin_max_sse_connections=50, admin_acquire_timeout=5.0)
        app_stub = SimpleNamespace(
            state=SimpleNamespace(taskq_pg_pool=pool, taskq_settings=settings)
        )
        request = Request(
            {"type": "http", "method": "GET", "path": "/", "headers": [], "app": app_stub}
        )
        response = await route.endpoint(
            new_uuid(),
            request,
            bounded(pool),
            "taskq",
            settings,
            None,
            None,
        )
        async for _chunk in response.body_iterator:
            pass

    first_router = APIRouter()
    second_router = APIRouter()
    actions.register_actions(first_router)
    actions.register_actions(second_router)

    await invoke(first_router)
    await invoke(first_router)
    await invoke(second_router)

    assert seen[0] is seen[1], "one router did not share its memo across its viewers"
    assert seen[0] is not seen[2], "two routers shared the process-global memo"


async def test_two_pools_never_share_an_answer_for_the_same_run() -> None:
    """The key is ``(pool, schema, run_id)``, not ``(schema, run_id)``.

    One admin process can front more than one database, and a credential
    rotation swaps ``app.state.taskq_pg_pool`` for a pool that answers from a
    different server. A revision cached against the first pool must never be
    handed to a viewer reading through the second - that stream would then
    hold a revision no row in its own database produces, and the two viewers
    would disagree about the same run id. Both pools here see the same
    ``(schema, run_id)`` and answer differently, which is what a rotation onto
    a failover replica looks like from the memo's side.
    """
    first_pool = _CountingPool(revision="from-pool-a")
    second_pool = _CountingPool(revision="from-pool-b")
    memo = _RevisionMemo(ttl=60.0, clock=lambda: 0.0)
    run_id = new_uuid()

    first = await memo.revision(first_pool, "taskq", run_id)  # type: ignore[arg-type]  # Why: the double is its own raw pool and exposes the bounded checkout surface the memo uses.
    second = await memo.revision(second_pool, "taskq", run_id)  # type: ignore[arg-type]  # Why: same.
    again_first = await memo.revision(first_pool, "taskq", run_id)  # type: ignore[arg-type]  # Why: same.

    assert (first, second, again_first) == ("from-pool-a", "from-pool-b", "from-pool-a")
    # Each pool paid exactly one aggregate: the sharing still works per pool.
    assert (len(first_pool.polls), len(second_pool.polls)) == (1, 1)


async def test_the_memo_is_bounded() -> None:
    """A long-lived process serves many runs; entries are evicted oldest-first
    so the memo cannot grow without limit."""
    pool = _CountingPool()
    memo = _RevisionMemo(ttl=60.0, clock=lambda: 0.0, max_entries=2)
    run_ids = [new_uuid() for _ in range(3)]

    for run_id in run_ids:
        await memo.revision(pool, "taskq", run_id)  # type: ignore[arg-type]  # Why: the memo only needs the checkout surface.

    # The oldest entry is gone: asking for it again is a real poll.
    await memo.revision(pool, "taskq", run_ids[0])  # type: ignore[arg-type]  # Why: same.
    assert len(pool.polls) == 4


class _FailingPool:
    """A database boundary whose cold revision read fails before an answer."""

    @property
    def pool(self) -> _FailingPool:
        return self

    def acquire(self) -> Any:
        @asynccontextmanager
        async def checkout() -> AsyncGenerator[Any]:
            raise OSError("database connection lost")
            yield None  # pragma: no cover

        return checkout()


async def test_failed_cold_queries_leave_no_coordination_state_behind() -> None:
    """A failed or disconnected first poll must not defeat the memo's bound.

    No revision is stored on this path, so entry eviction can never reclaim
    the per-run lock. Viewer disconnects and database failures over many runs
    would otherwise grow that second registry for the process's lifetime.
    """
    memo = _RevisionMemo(ttl=60.0, clock=lambda: 0.0, max_entries=2)

    for _ in range(3):
        with pytest.raises(OSError, match="database connection lost"):
            await memo.revision(_FailingPool(), "taskq", new_uuid())  # type: ignore[arg-type]  # Why: the memo only needs the checkout surface.

    assert memo._entries == {}  # pyright: ignore[reportPrivateUsage]  # Why: the resource-bound contract is the memo's retained state, not a SQL outcome.
    assert memo._locks == {}  # pyright: ignore[reportPrivateUsage]  # Why: failed queries have no cached entry whose eviction could bound this registry.
