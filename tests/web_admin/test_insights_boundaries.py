# ruff: noqa: S608  # Why: schema is a fixture-derived test identifier, not user input; every value is $-bound.
"""Boundary and integration contracts for the ``/insights`` admin page.

The page's behavioural claims: badges render only on the pathological shapes,
the params are locked down, and both storage modes see the same page. This
module complements the happy-path coverage in
``tests/web_admin/test_insights.py``:

* the utilization verdict's BOUNDARY — exactly at capacity, a hair past
  it, the healthy-idle NULL shapes, and a fleet whose liveness died
  mid-window;
* the single-checkout claim — six reads over one pooled connection, the
  slot held across a slow read, exhaustion answering 503 (never a
  hang), and a fetcher raising answering a LOUD failure (never a
  half-rendered page that reads as healthy);
* the render-size bound on a 500-actor fleet (the actors page's
  ``STATS_LIMIT`` discipline is the family precedent);
* byte-identical HTML on plain Postgres and TimescaleDB hypertables
  across every declared window;
* the HTML-escaping discipline against metacharacter-laden queue and
  actor names seeded into the database.
"""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg
import httpx
import pytest

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2", reason="requires taskq[fastapi]")

from fastapi import FastAPI  # Why: importorskip guards the optional extra first.

from taskq._ids import new_uuid
from taskq.insights import INSIGHTS_WINDOWS
from taskq.migrate import apply_pending
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin._actor_stats import STATS_LIMIT
from tests.test_insights import (
    _seed_active_job,
    _seed_config,
    _seed_schedule,
    _seed_terminal_job,
    _seed_worker,
)

from ._fixtures import refresh_insights_live_workers

pytestmark = pytest.mark.integration

_PG_IMAGE = os.environ.get("TASKQ_TEST_PG_IMAGE") or "postgres:18-alpine"
_TIMESCALE_IMAGE_DEFAULT = "timescale/timescaledb:2.32.1-pg18"
_TIMESCALE_IMAGE = os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or _TIMESCALE_IMAGE_DEFAULT

# The badge verdicts render as data-verdict attributes: the stable,
# text-independent hooks every verdict claim is pinned through.
_OVER_CAPACITY = 'data-verdict="over-capacity"'
_UNSERVABLE = 'data-verdict="unservable"'

# The injection surface: metacharacter-laden names seeded into the DB.
_XSS_QUEUE = "<script>alert(1)</script>"
_XSS_QUEUE_ESCAPED = "&lt;script&gt;alert(1)&lt;/script&gt;"
_XSS_ACTOR = "<img src=x onerror=alert(1)>"
_XSS_ACTOR_ESCAPED = "&lt;img src=x onerror=alert(1)&gt;"

# The route module's six fetchers (the single checkout's whole body).
_FETCHER_NAMES = (
    "fetch_wait_distribution",
    "fetch_queue_imbalance",
    "fetch_actor_backlog",
    "fetch_overprovisioning",
    "fetch_drain_estimates",
    "fetch_cron_ledger",
)

_SECTIONS = (
    "Wait distribution",
    "Fleet imbalance",
    "Actor backlog",
    "Drain estimates",
    "Overprovisioning",
    "Cron fan-out ledger",
)


# ── Containers + migrated schemas, one per mode ─────────────────────────


@pytest.fixture(scope="module")
def plain_container() -> Iterator[Any]:
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_PG_IMAGE, username="taskq", password="taskq", dbname="taskq"
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def timescale_container() -> Iterator[Any]:
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_TIMESCALE_IMAGE, username="taskq", password="taskq", dbname="taskq"
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def plain_dsn(plain_container: Any) -> str:
    return plain_container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest.fixture(scope="module")
def timescale_dsn(timescale_container: Any) -> str:
    return timescale_container.get_connection_url().replace(
        "postgresql+psycopg2://", "postgresql://"
    )


async def _migrate(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)


# ── The seeded shapes ────────────────────────────────────────────────────


async def _bulk_pending(
    conn: asyncpg.Connection, schema: str, *, queue: str, actor: str, count: int
) -> None:
    """*count* due-now pending rows in one statement (the near-boundary
    utilization shapes need four-digit depth against four-digit capacity)."""
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at
            )
            SELECT gen_random_uuid(), $2, $3, '{{"v": 1}}'::jsonb, 3, 'transient',
                   'pending'::{schema}.job_status,
                   statement_timestamp() - interval '300 seconds'
            FROM generate_series(1, $1)""",
        count,
        actor,
        queue,
    )


async def _seed_bulk_actors(conn: asyncpg.Connection, schema: str, *, count: int = 500) -> None:
    """A 500-actor fleet on ``bulk_q``: one config row and one clean
    terminal job each — the render-size stress the page must bound."""
    await conn.execute(
        f"""INSERT INTO {schema}.actor_config (actor, max_concurrent, max_pending, queue)
            SELECT 'actor_' || lpad(g::text, 4, '0'), 2, NULL, 'bulk_q'
            FROM generate_series(1, $1) g
            ON CONFLICT (actor) DO NOTHING""",
        count,
    )
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                scheduled_at, started_at, finished_at, snooze_count, rate_limit_blocked_count
            )
            SELECT gen_random_uuid(), 'actor_' || lpad(g::text, 4, '0'), 'bulk_q',
                   '{{"v": 1}}'::jsonb, 3, 'transient', 'succeeded'::{schema}.job_status,
                   statement_timestamp() - interval '120 seconds',
                   statement_timestamp() - interval '115 seconds',
                   statement_timestamp() - interval '60 seconds', 0, 0
            FROM generate_series(1, $1) g""",
        count,
    )


async def _seed_edges_fleet(conn: asyncpg.Connection, schema: str) -> tuple[UUID, ...]:
    """The utilization verdict's boundary shapes, one queue each.

    * ``edge_exact_q``  — 2 due over (cap 2 x 1 worker) = EXACTLY 1.0: the
      documented balanced edge → no badge.
    * ``edge_over_q``   — 1001 ÷ 1000 = 1.001 → the badge, whose rounded
      display also reads "100%".
    * ``edge_under_q``  — 999 ÷ 1000 = 0.999 → no badge, display "100%":
      the badge keys on the true ratio, never the rounded percent.
    * ``edge_idle_q``   — live worker, no actor_config, zero jobs → NULL
      utilization over ZERO due work → no badge (healthy-idle).
    * ``edge_orphan_q`` — actor_config only, no worker, no jobs → same
      NULL-over-zero shape → no badge.
    * ``edge_zero_q``   — worker and capacity and zero due → utilization
      exactly 0.0 → no badge.
    * ``edge_stale_q``  — the worker's liveness died (last_seen 600 s
      ago, outside the 30 s window) with capacity 4 and 3 due: the
      denominator dropped to zero mid-window → the unservable badge.
    * ``edge_fresh_q``  — the identical shape with a LIVE worker → 75%,
      no badge (the contrast that makes the stale verdict honest).
    """
    live_workers: list[UUID] = []
    await _seed_config(conn, schema, actor="edge_exact_a", queue="edge_exact_q", max_concurrent=2)
    live_workers.append(await _seed_worker(conn, schema, queues=["edge_exact_q"]))
    for _ in range(2):
        await _seed_active_job(
            conn,
            schema,
            queue="edge_exact_q",
            actor="edge_exact_a",
            status="pending",
            scheduled_age_s=300.0,
        )

    await _seed_config(conn, schema, actor="edge_over_a", queue="edge_over_q", max_concurrent=500)
    live_workers.append(await _seed_worker(conn, schema, queues=["edge_over_q"]))
    live_workers.append(await _seed_worker(conn, schema, queues=["edge_over_q"]))
    await _bulk_pending(conn, schema, queue="edge_over_q", actor="edge_over_a", count=1001)

    await _seed_config(conn, schema, actor="edge_under_a", queue="edge_under_q", max_concurrent=500)
    live_workers.append(await _seed_worker(conn, schema, queues=["edge_under_q"]))
    live_workers.append(await _seed_worker(conn, schema, queues=["edge_under_q"]))
    await _bulk_pending(conn, schema, queue="edge_under_q", actor="edge_under_a", count=999)

    live_workers.append(await _seed_worker(conn, schema, queues=["edge_idle_q"]))

    await _seed_config(conn, schema, actor="edge_orphan_a", queue="edge_orphan_q", max_concurrent=4)

    await _seed_config(conn, schema, actor="edge_zero_a", queue="edge_zero_q", max_concurrent=4)
    live_workers.append(await _seed_worker(conn, schema, queues=["edge_zero_q"]))

    await _seed_config(conn, schema, actor="edge_stale_a", queue="edge_stale_q", max_concurrent=4)
    # Deliberately excluded from live_workers so refresh_insights_live_workers leaves it stale.
    await _seed_worker(conn, schema, queues=["edge_stale_q"], seen_age_s=600.0)
    for _ in range(3):
        await _seed_active_job(
            conn,
            schema,
            queue="edge_stale_q",
            actor="edge_stale_a",
            status="pending",
            scheduled_age_s=300.0,
        )

    await _seed_config(conn, schema, actor="edge_fresh_a", queue="edge_fresh_q", max_concurrent=4)
    live_workers.append(await _seed_worker(conn, schema, queues=["edge_fresh_q"]))
    for _ in range(3):
        await _seed_active_job(
            conn,
            schema,
            queue="edge_fresh_q",
            actor="edge_fresh_a",
            status="pending",
            scheduled_age_s=300.0,
        )

    # The 500-actor render-size stress rides in the same schema.
    await _seed_bulk_actors(conn, schema)
    return tuple(live_workers)


async def _seed_twin_fleet(conn: asyncpg.Connection, schema: str) -> tuple[UUID, ...]:
    """A deterministic fleet whose every rendered figure is jitter-proof
    (ages sit far from a humanize boundary), seeded IDENTICALLY into both
    engines - the byte-identical HTML claim's input.  The metacharacter
    names ride here too, so both engines' escaping is also compared."""
    await _seed_config(conn, schema, actor="twin_a", queue="twin_q", max_concurrent=4)
    w1 = await _seed_worker(conn, schema, queues=["twin_q"])
    w2 = await _seed_worker(conn, schema, queues=["twin_q"])
    for _ in range(2):
        await _seed_active_job(
            conn,
            schema,
            queue="twin_q",
            actor="twin_a",
            status="pending",
            scheduled_age_s=300.0,
        )
    await _seed_active_job(
        conn, schema, queue="twin_q", actor="twin_a", status="scheduled", scheduled_age_s=None
    )
    for _ in range(5):
        await _seed_terminal_job(
            conn, schema, queue="twin_q", actor="twin_a", wait_s=10.0, finished_age_s=120.0
        )
    sid = await _seed_schedule(conn, schema, actor="twin_sched_a")
    for _ in range(4):
        await _seed_terminal_job(
            conn,
            schema,
            queue="twin_q",
            actor="twin_sched_a",
            wait_s=1.0,
            finished_age_s=60.0,
            schedule_id=sid,
        )
    await _seed_config(conn, schema, actor=_XSS_ACTOR, queue=_XSS_QUEUE, max_concurrent=2)
    await _seed_terminal_job(
        conn, schema, queue=_XSS_QUEUE, actor=_XSS_ACTOR, wait_s=3.0, finished_age_s=90.0
    )
    return (w1, w2)


# ── The lab: two schemas per mode, one pool each ─────────────────────────


@dataclass
class _Mounted:
    schema: str
    app: FastAPI
    pool: asyncpg.Pool
    live_worker_ids: tuple[UUID, ...] = ()


@dataclass
class _Lab:
    plain_edges: _Mounted
    plain_twin: _Mounted
    ts_edges: _Mounted
    ts_twin: _Mounted


def _mount(pool: asyncpg.Pool, schema: str, live_worker_ids: tuple[UUID, ...] = ()) -> _Mounted:
    bundle = create_router(pool, schema=schema, base_path="/admin")
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    return _Mounted(schema=schema, app=app, pool=pool, live_worker_ids=live_worker_ids)


@pytest.fixture(scope="module")
async def lab(plain_dsn: str, timescale_dsn: str) -> AsyncIterator[_Lab]:
    """Both containers; an ``edges`` and a ``twin`` schema per mode."""
    mp = pytest.MonkeyPatch()
    mp.setenv("TASKQ_ENVIRONMENT", "dev")
    mp.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    try:
        run_tag = new_uuid().hex[:10]
        schemas = {
            "plain_edges": f"insights_boundary_van_edges_{run_tag}",
            "plain_twin": f"insights_boundary_van_twin_{run_tag}",
            "ts_edges": f"insights_boundary_ht_edges_{run_tag}",
            "ts_twin": f"insights_boundary_ht_twin_{run_tag}",
        }
        pools: dict[str, asyncpg.Pool] = {}
        live_workers_by_key: dict[str, tuple[UUID, ...]] = {}
        try:
            for dsn_key, dsn in (("plain", plain_dsn), ("ts", timescale_dsn)):
                setup_conn = await asyncpg.connect(dsn)
                try:
                    for suffix, seeder in (
                        ("edges", _seed_edges_fleet),
                        ("twin", _seed_twin_fleet),
                    ):
                        key = f"{dsn_key}_{suffix}"
                        schema = schemas[key]
                        await _migrate(setup_conn, schema)
                        seed_conn = await asyncpg.connect(dsn)
                        try:
                            live_workers_by_key[key] = await seeder(seed_conn, schema)
                        finally:
                            await seed_conn.close()
                finally:
                    await setup_conn.close()
                for suffix in ("edges", "twin"):
                    pools[f"{dsn_key}_{suffix}"] = await asyncpg.create_pool(
                        dsn, min_size=1, max_size=4
                    )
            yield _Lab(
                plain_edges=_mount(
                    pools["plain_edges"],
                    schemas["plain_edges"],
                    live_workers_by_key["plain_edges"],
                ),
                plain_twin=_mount(
                    pools["plain_twin"],
                    schemas["plain_twin"],
                    live_workers_by_key["plain_twin"],
                ),
                ts_edges=_mount(
                    pools["ts_edges"], schemas["ts_edges"], live_workers_by_key["ts_edges"]
                ),
                ts_twin=_mount(
                    pools["ts_twin"], schemas["ts_twin"], live_workers_by_key["ts_twin"]
                ),
            )
        finally:
            for pool in pools.values():
                await pool.close()
            for dsn in (plain_dsn, timescale_dsn):
                conn = await asyncpg.connect(dsn)
                try:
                    for schema in schemas.values():
                        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                finally:
                    await conn.close()
    finally:
        mp.undo()


@pytest.fixture(params=["plain", "timescale"], ids=["plain-pg", "hypertable"])
async def matrix(request: pytest.FixtureRequest, lab: _Lab) -> tuple[_Mounted, _Mounted]:
    """The same test body against both containers: (edges, twin)."""
    mounted = (
        (lab.plain_edges, lab.plain_twin)
        if request.param == "plain"
        else (lab.ts_edges, lab.ts_twin)
    )
    for item in mounted:
        await refresh_insights_live_workers(item.pool, item.schema, item.live_worker_ids)
        item.app.state.taskq_fleet_snapshot_memo.invalidate()
    return mounted


# ── HTTP helpers (the web_admin idiom: httpx ASGI transport) ────────────


async def _get(mounted: _Mounted, path: str) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mounted.app), base_url="http://test"
    ) as client:
        return await client.get(path)


async def _html(mounted: _Mounted, path: str = "/admin/insights") -> str:
    resp = await _get(mounted, path)
    assert resp.status_code == 200, f"{path} -> {resp.status_code}: {resp.text[:400]}"
    return resp.text


def _section(html: str, heading: str) -> str:
    """The rendered ``<section>`` chunk whose heading is *heading*."""
    for chunk in html.split("<section"):
        if heading in chunk:
            return chunk
    raise AssertionError(f"missing section: {heading}")


def _rows_containing(html: str, needle: str) -> list[str]:
    """The rendered ``<tr>`` chunks that mention *needle*."""
    return [chunk for chunk in html.split("<tr") if needle in chunk]


# ── Verdict predicate boundaries ────────────────────────────────────────


async def test_utilization_exactly_at_capacity_is_the_documented_balanced_edge(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """2 due ÷ capacity 2 = EXACTLY 1.0: the docs' balanced edge — the
    row renders "100%" and no badge.  A verdict at exactly-at-capacity
    would cry wolf on the balanced shape the docs define as healthy."""
    edges, _ = matrix
    html = await _html(edges)
    section = _section(html, "Fleet imbalance")
    rows = _rows_containing(section, "edge_exact_q")
    assert rows, "the exactly-at-capacity queue must render"
    for row in rows:
        assert "data-verdict" not in row, f"utilization 1.0 must not badge: {row!r}"
        assert "100%" in row, "utilization 1.0 must render as 100%"


async def test_the_badge_keys_on_the_true_ratio_not_the_rounded_display(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The float-boundary pair: 1.001 and 0.999 both display "100%", but
    only the true-ratio side over the high-water mark earns the badge.
    A verdict computed on the ROUNDED display would badge both."""
    edges, _ = matrix
    html = await _html(edges)
    section = _section(html, "Fleet imbalance")
    over_rows = _rows_containing(section, "edge_over_q")
    assert over_rows, "the just-over-capacity queue must render"
    assert any(_OVER_CAPACITY in r for r in over_rows), (
        "utilization 1.001 (display '100%') must render the over-capacity badge"
    )
    assert any("Over capacity (100%)" in r for r in over_rows), (
        "the badge's own rounded label must still read 100%"
    )
    under_rows = _rows_containing(section, "edge_under_q")
    assert under_rows, "the just-under-capacity queue must render"
    for row in under_rows:
        assert "data-verdict" not in row, f"utilization 0.999 must not badge: {row!r}"
        assert "100%" in row, "utilization 0.999 must ALSO display 100% — same text, no badge"


async def test_null_utilization_over_zero_due_work_is_healthy_idle_never_unservable(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The badge must not fire on an empty idle queue: all three
    NULL-utilization shapes with ZERO due work (no worker and no config;
    config but no worker; worker and config but nothing due) render no
    unservable verdict — unservable means DUE WORK nothing can serve."""
    edges, _ = matrix
    html = await _html(edges)
    section = _section(html, "Fleet imbalance")
    for queue in ("edge_idle_q", "edge_orphan_q", "edge_zero_q"):
        rows = _rows_containing(section, queue)
        assert rows, f"{queue} must render an imbalance row"
        for row in rows:
            assert _UNSERVABLE not in row, f"{queue} (no due work) must not badge: {row!r}"
            assert "&mdash;" in row, f"{queue}'s NULL utilization must render the dash: {row!r}"


async def test_a_worker_dropping_out_of_liveness_turns_a_due_queue_unservable(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The denominator dies mid-window: the only worker's last_seen left
    the 30 s liveness window, effective capacity collapses to zero, and
    the queue's due work is genuinely unservable RIGHT now — the badge
    is the honest verdict.  The identical shape with a live worker is
    75% and badgeless: the liveness bound, not the badge, moved."""
    edges, _ = matrix
    html = await _html(edges)
    section = _section(html, "Fleet imbalance")
    stale_rows = _rows_containing(section, "edge_stale_q")
    assert stale_rows, "the stale-liveness queue must render"
    assert any(_UNSERVABLE in r for r in stale_rows), (
        "due work whose only worker left the liveness window must badge unservable"
    )
    fresh_rows = _rows_containing(section, "edge_fresh_q")
    assert fresh_rows, "the fresh-worker contrast must render"
    for row in fresh_rows:
        assert "data-verdict" not in row, f"a live worker's 75% must not badge: {row!r}"
        assert "75%" in row


# ── Single-pool checkout and failure shape ──────────────────────────────


async def test_six_reads_run_over_one_checkout(
    monkeypatch: pytest.MonkeyPatch, matrix: tuple[_Mounted, _Mounted]
) -> None:
    """The route's claimed shape: all six section reads observe the same
    checked-out connection — one consistent-ish snapshot, one slot."""
    edges, _ = matrix
    import taskq.web.admin.insights as route_mod

    checked_out: list[Any] = []

    def _wrap(name: str) -> Any:
        real = getattr(route_mod, name)

        async def fetched(conn: Any, **kwargs: Any) -> Any:
            checked_out.append(conn)
            return await real(conn, **kwargs)

        return fetched

    for name in _FETCHER_NAMES:
        monkeypatch.setattr(route_mod, name, _wrap(name))
    # The memo's contract is that the page's reads happen once per TTL, so a
    # request served from a warm entry would run none of them: force the read
    # this claim is about.
    edges.app.state.taskq_fleet_snapshot_memo.invalidate()
    await _html(edges)
    assert len(checked_out) == 6, "all six fetchers must run for one render"
    assert len({id(c) for c in checked_out}) == 1, (
        "the six reads must share ONE pooled connection (the single checkout)"
    )


async def test_a_slow_read_holds_the_slot_and_a_competing_read_answers_503_not_a_hang(
    monkeypatch: pytest.MonkeyPatch, plain_dsn: str, lab: _Lab
) -> None:
    """The route holds its one pool slot across ALL six reads: while a slow
    read (the wait percentile over a big archive) holds it, a view that needs
    its OWN snapshot cannot check out, and the bounded pool answers THAT with
    503 + Retry-After, never a hang and never a half page.  This pins the cost
    of the single checkout and its honest exhaustion answer.

    The competing view asks for a different window, so it is a different
    snapshot: viewers of the SAME window and grouping share one in-flight read
    instead of contending for the pool, which is the memo's job and not a pool
    cost at all."""
    import taskq.web.admin.insights as route_mod

    schema = lab.plain_twin.schema
    mp = pytest.MonkeyPatch()
    mp.setenv("TASKQ_ENVIRONMENT", "dev")
    mp.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    mp.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.2")
    pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=1)
    try:
        bundle = create_router(pool, schema=schema, base_path="/admin")
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")

        real = route_mod.fetch_wait_distribution  # pyright: ignore[reportPrivateImportUsage]  # Why: the route module re-imports the insights module's fetchers to bind them; the monkeypatch wraps the route's own binding, which is the point.

        slow_entered = asyncio.Event()
        release_slow = asyncio.Event()

        async def slow_wait(conn: Any, **kwargs: Any) -> Any:
            slow_entered.set()
            await asyncio.wait_for(release_slow.wait(), 10.0)
            return await real(conn, **kwargs)

        monkeypatch.setattr(route_mod, "fetch_wait_distribution", slow_wait)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            first = asyncio.create_task(client.get("/admin/insights"))
            try:
                # Hold the single pool slot with an explicit barrier until the
                # second view has arrived and failed the 0.2s acquire timeout,
                # eliminating wall-clock races under coverage or CPU load.
                await asyncio.wait_for(slow_entered.wait(), 10.0)
                second_resp = await client.get("/admin/insights?window=1h")
            finally:
                release_slow.set()
            first_resp = await first
        assert first_resp.status_code == 200
        assert second_resp.status_code == 503, (
            "a view needing its own snapshot while the slow read holds the only slot "
            "must get the bounded pool's 503, not a hang: " + second_resp.text[:200]
        )
        assert second_resp.headers.get("retry-after") is not None, "the 503 must carry Retry-After"
    finally:
        await pool.close()
        mp.undo()


async def test_a_raising_fetcher_fails_loudly_never_a_healthy_looking_half_page(
    monkeypatch: pytest.MonkeyPatch, matrix: tuple[_Mounted, _Mounted]
) -> None:
    """The honest failure shape: a fetcher raising (a legacy schema's
    archive table missing a column) must blow the request up — the
    operator gets an error, never a 200 page where five sections render
    and the sixth silently vanished (a half-empty insights page reads as
    a healthy fleet).  The route renders only after ALL six reads
    return, so any raise aborts the whole page."""
    edges, _ = matrix
    import taskq.web.admin.insights as route_mod

    async def boom(conn: Any, **kwargs: Any) -> Any:
        raise RuntimeError("simulated legacy-schema drift: archive column missing")

    monkeypatch.setattr(route_mod, "fetch_cron_ledger", boom)
    edges.app.state.taskq_fleet_snapshot_memo.invalidate()
    with pytest.raises(RuntimeError):
        await _get(edges, "/admin/insights")


async def test_a_legacy_schema_missing_column_500s_and_releases_the_pool_slot(
    plain_dsn: str,
) -> None:
    """The concrete legacy-schema shape: the archive table is missing the
    column the wait SQL's UNION arm names.  The page must fail loudly
    (the driver's error propagates — no partial render) and the pool
    slot must come back (the checkout's context manager releases on the
    way out), so the failure costs one request, not the pool."""
    run_tag = new_uuid().hex[:10]
    schema = f"insights_boundary_legacy_{run_tag}"
    setup_conn = await asyncpg.connect(plain_dsn)
    try:
        await _migrate(setup_conn, schema)
        # The legacy drift: the archive predates a column the live table has.
        await setup_conn.execute(f'ALTER TABLE "{schema}".jobs_archive DROP COLUMN snooze_count')
    finally:
        await setup_conn.close()

    pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=2)
    try:
        mp = pytest.MonkeyPatch()
        mp.setenv("TASKQ_ENVIRONMENT", "dev")
        mp.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
        try:
            bundle = create_router(pool, schema=schema, base_path="/admin")
            app = FastAPI()
            setup_admin_state(app, bundle)
            app.include_router(bundle.router, prefix="/admin")
            mounted = _Mounted(schema=schema, app=app, pool=pool)

            with pytest.raises(asyncpg.UndefinedColumnError):
                await _get(mounted, "/admin/insights")

            in_flight = pool.get_size() - pool.get_idle_size()
            assert in_flight == 0, (
                f"the failed request must release its checkout (still {in_flight} held)"
            )
            async with pool.acquire() as conn:
                assert await conn.fetchval("SELECT 1") == 1, "the pool must still serve"
        finally:
            mp.undo()
    finally:
        await pool.close()
        conn = await asyncpg.connect(plain_dsn)
        try:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await conn.close()


# ── Render size and window cycling ──────────────────────────────────────


async def test_per_actor_tables_are_capped_with_an_honest_truncation_note(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """On a 500-actor fleet the per-actor wait grouping and the actor
    backlog table would render 1000+ rows into the operator's browser —
    the actors page caps the same shape at ``STATS_LIMIT`` with a
    visible note, and this page must not be the family's unbounded
    outlier.  The cap is honest: it says what it did."""
    edges, _ = matrix
    html = await _html(edges, "/admin/insights?per_actor=true")
    wait_section = _section(html, "Wait distribution")
    assert f"Showing the first {STATS_LIMIT}" in wait_section, "a capped wait table must say so"
    assert "actor_0200" in wait_section, "the cap keeps the first STATS_LIMIT groups"
    assert "actor_0201" not in wait_section, "groups past the cap are omitted from the page"
    backlog_section = _section(html, "Actor backlog")
    assert f"Showing the first {STATS_LIMIT}" in backlog_section, (
        "a capped backlog table must say so"
    )
    assert "actor_0200" in backlog_section
    assert "actor_0201" not in backlog_section


async def test_sections_below_the_cap_render_no_apology(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The truncation note appears only when a section was actually
    capped — a small fleet's page must not apologize for nothing."""
    _, twin = matrix
    html = await _html(twin)
    assert "Showing the first" not in html


async def test_every_declared_window_renders_the_whole_page(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """All four windows render 200 with all six sections and the picker
    naming the active window — no window degrades the page."""
    edges, _ = matrix
    for window in INSIGHTS_WINDOWS:
        html = await _html(edges, f"/admin/insights?window={window}")
        for heading in _SECTIONS:
            assert heading in html, f"window={window}: missing section: {heading}"
        assert f"?window={window}" in html, f"window={window}: the picker must name the window"


# ── Cross-engine render equivalence ─────────────────────────────────────

_CSRFISH = re.compile(r'value="[0-9a-f]{32,}"')
_SNAPSHOT_FRESHNESS = re.compile(r"Snapshot read <time[^>]*>[^<]*</time>, cached up to [0-9.]+s")


def _normalize(html: str) -> str:
    """The render inputs that may legitimately vary between two requests.

    A per-request token value, if one ever reaches the body, and the snapshot's
    own read instant and cache TTL: metadata about when this request read the
    data, not about the data itself. Everything else must match byte for byte.
    """
    without_snapshot = _SNAPSHOT_FRESHNESS.sub("Snapshot read <snapshot>", html)
    return _CSRFISH.sub('value=""', without_snapshot)


async def test_both_engines_render_the_same_page_byte_for_byte(lab: _Lab) -> None:
    """The admin-on-hypertables differential discipline, page edition:
    the identically-seeded twin schemas must render IDENTICAL HTML on
    plain Postgres and TimescaleDB hypertables, across every declared
    window (minus only a per-request token, if one ever appears)."""
    for window in INSIGHTS_WINDOWS:
        for mounted in (lab.plain_twin, lab.ts_twin):
            await refresh_insights_live_workers(
                mounted.pool, mounted.schema, mounted.live_worker_ids
            )
            mounted.app.state.taskq_fleet_snapshot_memo.invalidate()
        plain = await _html(lab.plain_twin, f"/admin/insights?window={window}")
        ts = await _html(lab.ts_twin, f"/admin/insights?window={window}")
        assert _normalize(plain) == _normalize(ts), (
            f"the engines' renders diverge at window={window}"
        )


# ── The mode badge / refresh story ──────────────────────────────────────


class _HealthyRedis:
    """A redis client stand-in whose ping always answers."""

    async def ping(self) -> bool:
        return True


async def test_the_mode_badge_tells_the_same_truth_as_every_other_page(
    plain_dsn: str, lab: _Lab
) -> None:
    """Every sibling page resolves the deployment's realtime mode and
    renders it (the header badge) and lets ``_base.html`` decide the
    meta-refresh from it.  The insights page must tell the same story:
    a page whose badge says "polling mode" while the rest of the UI says
    real-time, and which therefore keeps meta-refreshing on every interval
    on a healthy realtime deployment, is a page lying at a glance."""
    schema = lab.plain_twin.schema
    pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=2)
    try:
        bundle = create_router(
            pool, schema=schema, base_path="/admin", redis_client=_HealthyRedis()
        )
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")
        mounted = _Mounted(schema=schema, app=app, pool=pool)

        queues_html = await _html(mounted, "/admin/queues")
        insights_html = await _html(mounted, "/admin/insights")

        assert 'data-mode="realtime"' in queues_html, (
            "the control: a healthy redis ping renders the realtime badge"
        )
        assert 'data-mode="realtime"' in insights_html, (
            "the insights page must resolve the deployment's mode, not default it to polling"
        )
        assert "http-equiv" not in insights_html, (
            "a realtime deployment must not meta-refresh the insights page"
        )
    finally:
        await pool.close()


async def test_the_mode_decision_moves_the_transport_not_just_the_badge(
    plain_dsn: str, lab: _Lab
) -> None:
    """The queues page's mode split, insights edition: POLLING mode
    renders the meta refresh and no htmx poll, so a page without JS
    machinery stays live. REALTIME mode renders the htmx poll and no meta
    refresh, so the two transports never run together. An HX-Request poll
    tick returns the body partial alone, never the whole document."""
    schema = lab.plain_twin.schema
    pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=2)
    try:
        polling_bundle = create_router(pool, schema=schema, base_path="/admin")
        polling_app = FastAPI()
        setup_admin_state(polling_app, polling_bundle)
        polling_app.include_router(polling_bundle.router, prefix="/admin")
        polling_mounted = _Mounted(schema=schema, app=polling_app, pool=pool)

        polling_html = await _html(polling_mounted)
        assert 'http-equiv="refresh"' in polling_html, (
            "polling mode's no-JS liveness: the meta refresh is the transport"
        )
        assert "hx-get" not in polling_html, (
            "polling mode runs ONE transport: the htmx poll must be off"
        )

        realtime_bundle = create_router(
            pool, schema=schema, base_path="/admin", redis_client=_HealthyRedis()
        )
        realtime_app = FastAPI()
        setup_admin_state(realtime_app, realtime_bundle)
        realtime_app.include_router(realtime_bundle.router, prefix="/admin")
        realtime_mounted = _Mounted(schema=schema, app=realtime_app, pool=pool)

        realtime_html = await _html(realtime_mounted)
        assert 'http-equiv="refresh"' not in realtime_html, (
            "realtime mode's htmx poll is the page's only refresh: a meta "
            "refresh alongside it re-requests the page every tick (the double-fetch)"
        )
        assert 'hx-trigger="every' in realtime_html, "the htmx poll is realtime's transport"

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=realtime_app), base_url="http://test"
        ) as client:
            tick = await client.get("/admin/insights", headers={"HX-Request": "true"})
        assert tick.status_code == 200
        assert "<html" not in tick.text, "the poll must return the partial, not the full page"
        assert 'id="insights-body"' in tick.text, "the poll swaps the body partial"
    finally:
        await pool.close()


# ── The poll tick's contract: the fragment is the page's body ────────────


async def test_a_parametrised_page_poll_keeps_its_selections_and_its_transport(
    plain_dsn: str, lab: _Lab
) -> None:
    """The partial's contract on a page opened with SELECTIONS: the
    hx-get re-requests the FULL URL, so a ``?window=1h&per_actor=true``
    page's poll must carry both params on every tick — a poll that reset
    to the defaults would render a lying page (an operator reading 1h
    per-actor rows while the URL said 24h queue-grouped). The tick's
    fragment must render the same data the full page would (the route's
    fragment branch binds the identical context), and the fragment must
    carry the poll attributes again — the outerHTML self-replacement
    idiom: the transport survives its own swap, tick after tick."""
    schema = lab.plain_twin.schema
    await refresh_insights_live_workers(lab.plain_twin.pool, schema, lab.plain_twin.live_worker_ids)
    pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=2)
    try:
        bundle = create_router(
            pool, schema=schema, base_path="/admin", redis_client=_HealthyRedis()
        )
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")
        mounted = _Mounted(schema=schema, app=app, pool=pool)

        polled_url = "/admin/insights?window=1h&per_actor=true"
        page = await _html(mounted, polled_url)
        assert 'id="insights-body"' in page
        hx_gets = re.findall(r'hx-get="([^"]+)"', page)
        assert hx_gets == ["/admin/insights?window=1h&amp;per_actor=true"], (
            "the poll must re-request the full URL — window AND per_actor "
            f"ride it (the &amp; is the attribute's escaped &), got {hx_gets!r}"
        )

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            tick = await client.get(polled_url, headers={"HX-Request": "true"})
        assert tick.status_code == 200
        assert "<html" not in tick.text, "the poll must return the partial, not the full page"

        # The fragment is the same data the full page would render: the
        # polled window's label, the per-actor grouping's Actor column,
        # and all six sections.
        assert "trailing <strong>1h</strong>" in tick.text, (
            "the tick must render the POLLED window, not the default"
        )
        assert ">Actor</th>" in tick.text, "the tick must keep the per-actor grouping"
        for heading in _SECTIONS:
            assert heading in tick.text, f"the tick must render every section: missing {heading}"

        # The self-replacement idiom: the swapped-in fragment carries the
        # poll again — identical hx-get (the selections survive the swap)
        # and the same target/selector — so the next tick is the same URL.
        assert re.findall(r'hx-get="([^"]+)"', tick.text) == [
            "/admin/insights?window=1h&amp;per_actor=true"
        ], "the swapped-in fragment must poll the SAME URL (selections survive every tick)"
        for attr in (
            'hx-select="#insights-body"',
            'hx-target="#insights-body"',
            'hx-swap="outerHTML"',
        ):
            assert attr in tick.text, f"the transport must survive the swap: missing {attr}"

        # And the tick's fragment is byte-for-byte (minus the per-request
        # values) the body the full page renders: the fragment branch binds the
        # identical context, never a reduced one.
        body_in_page = page.split('<main class="max-w-7xl mx-auto px-4 py-6">', 1)[1]
        body_in_page = body_in_page.rsplit("</main>", 1)[0].strip()
        page_lines = [
            line.strip() for line in _normalize(body_in_page).splitlines() if line.strip()
        ]
        tick_lines = [line.strip() for line in _normalize(tick.text).splitlines() if line.strip()]
        assert tick_lines == page_lines, (
            "the poll tick must render the same body the full page would: "
            "the fragment branch shares the route's whole context"
        )
    finally:
        await pool.close()


# ── Template injection surface ──────────────────────────────────────────


async def test_metacharacter_names_seed_renders_escaped(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """Queue and actor names with HTML metacharacters, seeded into the
    DB, render ESCAPED — the jobs pages' discipline.  The raw payload
    must appear nowhere in the body, in either grouping."""
    _, twin = matrix
    for path in ("/admin/insights", "/admin/insights?per_actor=true"):
        html = await _html(twin, path)
        assert _XSS_QUEUE_ESCAPED in html, f"{path}: the queue name must render escaped"
        assert _XSS_ACTOR_ESCAPED in html, f"{path}: the actor name must render escaped"
        assert _XSS_QUEUE not in html, f"{path}: the raw queue payload must not survive"
        assert _XSS_ACTOR not in html, f"{path}: the raw actor payload must not survive"
