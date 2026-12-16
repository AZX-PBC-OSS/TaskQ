# ruff: noqa: S608  # Why: every schema interpolation is a fixed per-run test identifier, and every value is $-bound.
"""The assembled Fleet console, end to end, on real PostgreSQL.

Every claim here is made through the production entry point (``create_router``
plus ``setup_admin_state``, httpx ASGI transport, a migrated schema and a real
pool), so it describes the console an operator actually loads:

* ``GET /`` renders and ``GET /api/fleet`` serialises one seeded fleet: failure
  counts across the live table and the archive in both windows, the dense
  failure trend, the worst-queue claim latency, the open dead-letter depth, the
  per-queue census with its stored caps, and the shared triage verdicts.
* On-time armed work earns no verdict where work 400 s overdue is reported as a
  promotion stall, and a paused queue reports only its pause.
* The queue-cap bucket's occupancy is exact, and a per-partition tenant bucket of
  the same queue is not part of it; the stored queue cap and the actor-derived
  effective capacity stay distinct numbers.
* The snapshot's transaction-local ``statement_timeout`` really fires: a read
  blocked past its bound aborts the whole snapshot (a failure is never served as
  a document), the pooled connection keeps no session-wide bound, and the next
  request answers the untouched fleet.
* The console and the insights page share one app-owned snapshot memo without
  colliding: surface, window and per-actor grouping each key their own document,
  and a pool rotation or teardown retires every cached document on both surfaces.
* A lock-induced timeout on ANY bounded surface (the console, the fleet and
  history stats routes, insights, queues, history, and both jobs surfaces)
  answers in that surface's own vocabulary and leaves a production-sized
  (four-connection) pool clean: original session bound, no open transaction,
  every surface answering again at once.
* A dead-letter population past the sample cap is reported as that floor with
  ``depth_capped``, never as an exact count it does not have.
* Past the 200-queue page ceiling the console stays a bounded page and says so,
  while ``/insights`` still renders the queues beyond the cut.
* A saturated pool degrades to a retrying 503 on both surfaces, and both surfaces
  refuse an anonymous caller.

The stub tier's shape and markup contracts live in
``tests/web_admin/test_fleet_render.py``; the ``taskq.insights`` statements are
pinned in ``tests/test_insights.py`` and the ceiling's JSON/insights pair in
``tests/web_admin/test_insights.py``. This module proves the assembled surface
against the database it reads, and seeds its fleet through the shared
``tests.test_insights`` helpers so a seeded shape has one home across the suite.
"""

from __future__ import annotations

import asyncio
import os
import re
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import asyncpg
import httpx
import pytest

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2", reason="requires taskq[fastapi]")

from fastapi import FastAPI, HTTPException  # Why: importorskip guards the optional extra first.

from taskq._humantime import humanize_wait
from taskq._ids import new_uuid
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP, UI_POOL_MAX
from taskq.migrate import apply_pending
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state
from taskq.web.admin import fleet as fleet_mod
from taskq.web.admin._fleet_memo import FLEET_SNAPSHOT_TTL_S
from tests.test_insights import (
    _mark_queue_cap_slots,  # pyright: ignore[reportPrivateUsage]  # Why: one home for the fleet population's seeders, shared with the insights suite.
    _seed_active_job,  # pyright: ignore[reportPrivateUsage]
    _seed_config,  # pyright: ignore[reportPrivateUsage]
    _seed_dead_letter_episode,  # pyright: ignore[reportPrivateUsage]
    _seed_partition_bucket,  # pyright: ignore[reportPrivateUsage]
    _seed_queue_config,  # pyright: ignore[reportPrivateUsage]
    _seed_terminal_job,  # pyright: ignore[reportPrivateUsage]
    _seed_worker,  # pyright: ignore[reportPrivateUsage]
)
from tests.web_admin._fixtures import QUEUE_DRAINING_BADGE_RE, admin_app, set_admin_test_env
from tests.web_admin.test_insights import (
    _seed_queue_page_ceiling_fleet,  # pyright: ignore[reportPrivateUsage]  # Why: the ceiling fleet is one shape, seeded once for both suites.
    _snapshot_read_at,  # pyright: ignore[reportPrivateUsage]  # Why: the freshness disclosure's one parser, shared with the insights suite.
)

pytestmark = pytest.mark.integration

_PG_IMAGE = os.environ.get("TASKQ_TEST_PG_IMAGE") or "postgres:18-alpine"

# The window every assertion reads. The widest preset, because the seeded
# failure population has to reach back past the prior window's edge: at "7d"
# the current window is a week and the prior one is the week before it.
_WINDOW = "7d"
_TREND_BUCKET = timedelta(hours=12)
_TREND_POINTS = 28  # 2 x 7d in 12h buckets: the closed preset pairing.

# The fleet page's queue ceiling (taskq.insights' own hard bound).
_QUEUE_PAGE_CEILING = 200

_QUEUE_LIVE = "fleet_live_q"
_QUEUE_STALLED = "fleet_stalled_q"
_QUEUE_PAUSED = "fleet_paused_q"
_QUEUE_CAP = "fleet_cap_q"
_QUEUE_OVER = "fleet_over_q"
_QUEUE_SLOW = "fleet_slow_q"
_QUEUE_FAILURES = "fleet_failures_q"

# The seeded latency samples, as the fleet's claim-latency card reports them.
_SLOW_QUEUE_WAITS = (60.0, 70.0, 80.0)
_LIVE_QUEUE_WAITS = (10.0, 20.0)
_DEFERRED_WAIT = 5.0
# percentile_cont(0.95) over three samples interpolates nine tenths of the way
# from the middle one to the newest: 70 + 0.9 x (80 - 70).
_SLOW_QUEUE_P95_S = 79.0

# The oldest dead-letter episode the seed plants, in seconds of age.
_OLDEST_DEAD_LETTER_AGE_S = 7200.0

# The failure population, in seconds of age off the fixed seed instant, tier by
# tier. Each age sits thousands of seconds away from a 12h bucket edge and from
# the 7d window edge, so no assertion here turns on the milliseconds between
# two requests.
_FAILURE_SEED: tuple[tuple[str, float, bool], ...] = (
    ("failed", 1_800.0, False),
    ("crashed", 5_400.0, False),
    ("failed", 90_000.0, True),
    ("crashed", 100_000.0, True),
    ("failed", 700_000.0, True),
    ("crashed", 800_000.0, False),
)
# Where the seed lands on the dense 12h series: bucket offsets behind the
# newest one, each carrying the (failed, crashed) pair its ages fall into.
_FAILURE_BUCKETS: tuple[tuple[int, int, int], ...] = (
    (1, 1, 1),
    (3, 1, 1),
    (17, 1, 0),
    (19, 0, 1),
)
_CURRENT_FAILED = 2
_CURRENT_CRASHED = 2
_PRIOR_FAILED = 1
_PRIOR_CRASHED = 1

# The statement bound the fleet snapshot takes per read (the product's own
# constant, restated as the interval this module waits out).
_STATEMENT_TIMEOUT_S = 2.0


# ── The seeded fleet ────────────────────────────────────────────────────


async def _seed_fleet(conn: asyncpg.Connection, schema: str) -> None:
    """The fleet every assertion in this module reads.

    One named shape per claim, each seeded through the operator seam that owns
    it: terminal failures in both retention tiers across both windows, a healthy
    queue with on-time armed work, a queue whose armed work is overdue, a paused
    queue, a queue carrying a stored cap with occupied slots, an over-capacity
    queue, the worst clean latency in the fleet, and an open dead-letter queue.
    """
    for status, age, archived in _FAILURE_SEED:
        # A queue of its own: these rows are failure counts and wait
        # observations, never a queue the console has reason to show.
        await _seed_terminal_job(
            conn,
            schema,
            queue=_QUEUE_FAILURES,
            actor="fleet_failures_a",
            wait_s=1.0,
            finished_age_s=age,
            status=status,
            archived=archived,
        )

    # On time: armed work one hour out, served by a live worker and a capped
    # actor, so the queue is healthy and its verdict list is empty.
    await _seed_config(conn, schema, actor="fleet_live_a", queue=_QUEUE_LIVE, max_concurrent=4)
    await _seed_worker(conn, schema, queues=[_QUEUE_LIVE])
    for age in _LIVE_QUEUE_WAITS:
        await _seed_active_job(
            conn,
            schema,
            queue=_QUEUE_LIVE,
            actor="fleet_live_a",
            status="pending",
            scheduled_age_s=age,
        )
    for _ in range(2):
        await _seed_active_job(
            conn,
            schema,
            queue=_QUEUE_LIVE,
            actor="fleet_live_a",
            status="scheduled",
            scheduled_age_s=None,
        )
    for wait in _LIVE_QUEUE_WAITS:
        await _seed_terminal_job(
            conn,
            schema,
            queue=_QUEUE_LIVE,
            actor="fleet_live_a",
            wait_s=wait,
            finished_age_s=1_200.0,
        )
    await _seed_terminal_job(
        conn,
        schema,
        queue=_QUEUE_LIVE,
        actor="fleet_live_a",
        wait_s=_DEFERRED_WAIT,
        finished_age_s=1_500.0,
        snooze_count=1,
    )

    # Overdue: an armed row whose due time passed well past the five-minute
    # stall bound, with nothing else wrong with the queue.
    await _seed_config(
        conn, schema, actor="fleet_stalled_a", queue=_QUEUE_STALLED, max_concurrent=4
    )
    await _seed_worker(conn, schema, queues=[_QUEUE_STALLED])
    await _seed_active_job(
        conn,
        schema,
        queue=_QUEUE_STALLED,
        actor="fleet_stalled_a",
        status="scheduled",
        scheduled_age_s=400.0,
    )

    # Paused: due work, no live worker, and a paused instant. The pause is the
    # whole verdict, so the capacity fault behind it is never reported.
    await _seed_config(conn, schema, actor="fleet_paused_a", queue=_QUEUE_PAUSED, max_concurrent=4)
    await _seed_queue_config(conn, schema, queue=_QUEUE_PAUSED, paused=True)
    for _ in range(2):
        await _seed_active_job(
            conn,
            schema,
            queue=_QUEUE_PAUSED,
            actor="fleet_paused_a",
            status="pending",
            scheduled_age_s=600.0,
        )

    # The stored cap, its occupied slots, and a tenant partition bucket of the
    # same queue whose live slots belong to that partition's budget instead.
    await _seed_config(conn, schema, actor="fleet_cap_a", queue=_QUEUE_CAP, max_concurrent=8)
    await _seed_worker(conn, schema, queues=[_QUEUE_CAP])
    await _seed_active_job(
        conn, schema, queue=_QUEUE_CAP, actor="fleet_cap_a", status="pending", scheduled_age_s=30.0
    )
    await _seed_queue_config(
        conn,
        schema,
        queue=_QUEUE_CAP,
        mode="round_robin",
        max_concurrent=5,
        max_concurrent_per_key=2,
    )
    await _mark_queue_cap_slots(conn, schema, queue=_QUEUE_CAP, held=2, draining=1)
    await _seed_partition_bucket(conn, schema, queue=_QUEUE_CAP, fairness_key="tenant", held=2)

    # More due work than one full wave of capacity.
    await _seed_config(conn, schema, actor="fleet_over_a", queue=_QUEUE_OVER, max_concurrent=1)
    await _seed_worker(conn, schema, queues=[_QUEUE_OVER])
    for _ in range(3):
        await _seed_active_job(
            conn,
            schema,
            queue=_QUEUE_OVER,
            actor="fleet_over_a",
            status="pending",
            scheduled_age_s=60.0,
        )

    # The fleet's worst clean claim latency: a configured queue with terminal
    # rows and no due work, so its own verdicts stay empty.
    await _seed_queue_config(conn, schema, queue=_QUEUE_SLOW)
    for wait in _SLOW_QUEUE_WAITS:
        await _seed_terminal_job(
            conn,
            schema,
            queue=_QUEUE_SLOW,
            actor="fleet_slow_a",
            wait_s=wait,
            finished_age_s=3_600.0,
        )

    await _seed_dead_letter_episode(conn, schema, entered_age_s=600.0)
    await _seed_dead_letter_episode(conn, schema, entered_age_s=_OLDEST_DEAD_LETTER_AGE_S)
    await _seed_dead_letter_episode(conn, schema, entered_age_s=900.0, state="discarded")


async def _plant_open_dead_letters(conn: asyncpg.Connection, schema: str, count: int) -> None:
    """*count* open episodes older than anything the fleet seed plants.

    Written as one statement rather than *count* round trips: the shape under
    test is "past the sample cap", which needs the population, not the rows.
    """
    await conn.execute(
        f"""INSERT INTO "{schema}".dead_letter_entries (
                source_job_id, source_attempt, actor, queue, original_status,
                dlq_reason, state, entered_at)
            SELECT pg_catalog.uuidv7(), 1, 'fleet_capped_a', 'fleet_capped_dlq_q',
                   'failed', 'failed', 'open',
                   statement_timestamp() - make_interval(secs => $2 + g)
            FROM generate_series(1, $1) g""",
        count,
        _OLDEST_DEAD_LETTER_AGE_S + 600.0,
    )


async def _drop_planted_dead_letters(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(
        f"""DELETE FROM "{schema}".dead_letter_entries WHERE queue = 'fleet_capped_dlq_q'"""
    )


# ── Containers, schemas, pools, apps (one module-wide lab) ──────────────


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
def plain_dsn(plain_container: Any) -> str:
    return plain_container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


def _refuse() -> None:
    """An auth dependency that denies every caller."""
    raise HTTPException(status_code=401, detail="Unauthorized")


@dataclass(frozen=True, slots=True)
class _FleetLab:
    """One migrated schema, its seeded fleet, and the assembled apps over it."""

    dsn: str
    schema: str
    app: FastAPI
    stall_app: FastAPI
    stall_pool: asyncpg.Pool
    saturated_app: FastAPI
    saturated_pool: asyncpg.Pool
    denied_app: FastAPI
    ceiling_app: FastAPI
    hygiene_app: FastAPI
    hygiene_pool: asyncpg.Pool


@pytest.fixture(scope="module")
async def lab(plain_dsn: str) -> AsyncIterator[_FleetLab]:
    """Migrate two schemas, seed both fleets, and mount five real admin apps.

    The dev environment is set here (not only through the per-test autouse
    fixture) because ``create_router`` resolves its settings at module-fixture
    time, before a function-scoped fixture would have run.

    The worker liveness window is widened from its 30 s default to an hour: the
    seeded workers must stay live for the whole module run, or a verdict that
    depends on a live subscriber would flip between two tests that read the same
    unchanged fleet.
    """
    mp = pytest.MonkeyPatch()
    set_admin_test_env(mp)
    run_tag = new_uuid().hex[:10]
    schema = f"fleetsnap_{run_tag}"
    ceiling_schema = f"fleetsnap_ceiling_{run_tag}"
    pools: list[asyncpg.Pool] = []
    apps: list[FastAPI] = []
    try:
        setup_conn = await asyncpg.connect(plain_dsn)
        try:
            for name in (schema, ceiling_schema):
                await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')
                await apply_pending(setup_conn, schema=name)
            await _seed_fleet(setup_conn, schema)
            await _seed_queue_page_ceiling_fleet(setup_conn, ceiling_schema)
        finally:
            await setup_conn.close()

        fleet_settings: dict[str, str] = {"admin_worker_liveness_seconds": "3600"}
        main_pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=6)
        pools.append(main_pool)
        stall_pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=1)
        pools.append(stall_pool)
        saturated_pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=1)
        pools.append(saturated_pool)
        ceiling_pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=2)
        pools.append(ceiling_pool)
        # The production-sized pool: ``UI_POOL_MAX`` connections, the ceiling
        # a served UI actually runs (docs/guides/admin-ui.md), over the seeded
        # fleet, so the bounded surfaces' timeout hygiene is proven pool-wide
        # and not on a single-connection lab pool.
        hygiene_pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=UI_POOL_MAX)
        pools.append(hygiene_pool)

        app = admin_app(main_pool, schema, base_path="/admin", settings=fleet_settings)
        apps.append(app)
        stall_app = admin_app(stall_pool, schema, base_path="/admin", settings=fleet_settings)
        apps.append(stall_app)
        saturated_app = admin_app(
            saturated_pool,
            schema,
            base_path="/admin",
            settings={**fleet_settings, "admin_acquire_timeout": "0.2"},
        )
        apps.append(saturated_app)
        denied_app = admin_app(main_pool, schema, base_path="/admin", auth_dependency=_refuse)
        apps.append(denied_app)
        ceiling_app = admin_app(
            ceiling_pool, ceiling_schema, base_path="/admin", settings=fleet_settings
        )
        apps.append(ceiling_app)
        hygiene_app = admin_app(hygiene_pool, schema, base_path="/admin", settings=fleet_settings)
        apps.append(hygiene_app)
        # Pre-warm the clock-offset measurement for the saturation app: these
        # tests count checkouts, and that measurement's own checkout would spend
        # the bounded wait such a test means to attribute to the snapshot.
        saturated_app.state.taskq_db_clock_offset.expires_at = float("inf")

        yield _FleetLab(
            dsn=plain_dsn,
            schema=schema,
            app=app,
            stall_app=stall_app,
            stall_pool=stall_pool,
            saturated_app=saturated_app,
            saturated_pool=saturated_pool,
            denied_app=denied_app,
            ceiling_app=ceiling_app,
            hygiene_app=hygiene_app,
            hygiene_pool=hygiene_pool,
        )
    finally:
        try:
            for admin in apps:
                teardown_admin_state(admin)
            for pool in pools:
                await pool.close()
            cleanup_conn = await asyncpg.connect(plain_dsn)
            try:
                for name in (schema, ceiling_schema):
                    await cleanup_conn.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')
            finally:
                await cleanup_conn.close()
        finally:
            mp.undo()


# ── HTTP helpers (the web_admin idiom: httpx ASGI transport) ────────────


async def _get(
    app: FastAPI,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    raise_app_exceptions: bool = True,
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions),
        base_url="http://test",
    ) as client:
        return await client.get(path, headers=headers)


async def _json(app: FastAPI, path: str) -> dict[str, Any]:
    response = await _get(app, path)
    assert response.status_code == 200, f"{path} -> {response.status_code}: {response.text[:400]}"
    body: dict[str, Any] = response.json()
    return body


async def _html(app: FastAPI, path: str) -> str:
    response = await _get(app, path)
    assert response.status_code == 200, f"{path} -> {response.status_code}: {response.text[:400]}"
    return response.text


async def _navigate(app: FastAPI, path: str) -> httpx.Response:
    """A browser navigation: the ``Accept`` header load of a page sends.

    The admin answers a refusal in the caller's own vocabulary, so a client
    that asked for anything gets the machine envelope and only a navigation
    gets the page.
    """
    return await _get(app, path, headers={"accept": "text/html,application/xhtml+xml"})


async def _partial(app: FastAPI, path: str) -> httpx.Response:
    """An htmx poll of a page route: the same URL a live page re-fetches."""
    return await _get(app, path, headers={"hx-request": "true"})


def _invalidate_snapshot(app: FastAPI) -> None:
    """Drop the app's cached snapshot so the next request reads the database.

    The memo serves one document for five seconds by design; a test that seeds
    between two reads drops it deliberately instead of sleeping out the TTL.
    """
    memo = app.state.taskq_fleet_snapshot_memo
    memo.invalidate()


# ── Rendered-markup helpers ─────────────────────────────────────────────


def _card(html: str, heading_id: str) -> str:
    """The indicator card whose heading carries *heading_id*."""
    chunk = html.split(f'id="{heading_id}"', 1)
    assert len(chunk) == 2, f"the page must render the {heading_id} card"
    return chunk[1].split("</section>", 1)[0]


def _fleet_queue_rows(html: str) -> list[str]:
    """The console's queue table body rows, in render order."""
    table = html.split('id="fleet-queue-table"', 1)
    assert len(table) == 2, "the console must render the queue table"
    return [row for row in table[1].split("</table>", 1)[0].split("<tr") if "<td" in row]


def _queue_row(html: str, queue: str) -> str:
    """The console's row for *queue*."""
    marker = f'<div class="font-medium">{queue}</div>'
    rows = [row for row in _fleet_queue_rows(html) if marker in row]
    assert len(rows) == 1, f"the console must render exactly one row for {queue}"
    return rows[0]


def _fleet_trend_rows(html: str) -> list[tuple[datetime, int, int]]:
    """The accessible trend table's rows: (bucket start, failed, crashed)."""
    table = html.split('id="fleet-trend-table"', 1)
    assert len(table) == 2, "the console must render the trend data table"
    rows: list[tuple[datetime, int, int]] = []
    for chunk in table[1].split("</table>", 1)[0].split("<tr"):
        if "<td" not in chunk:
            continue
        stamp = re.search(r'<time datetime="([^"]+)"', chunk)
        counts = re.findall(r">(\d+)<", chunk)
        assert stamp is not None and len(counts) == 2, chunk
        rows.append((datetime.fromisoformat(stamp.group(1)), int(counts[0]), int(counts[1])))
    return rows


# ── The snapshot over the seeded fleet ──────────────────────────────────


async def test_the_json_snapshot_reports_the_seeded_fleet(lab: _FleetLab) -> None:
    """One snapshot, every documented key, the seeded numbers in each.

    The failure counts cross both retention tiers in both windows, the trend is
    the dense series the preset pairing promises, the claim latency is the worst
    queue's own p95 rather than an average of percentiles, and the dead-letter
    card is the open population's exact depth and age.
    """
    document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")

    assert document["window"] == _WINDOW
    assert document["cache_ttl_s"] == FLEET_SNAPSHOT_TTL_S
    assert 0.0 <= document["cache_age_s"] < FLEET_SNAPSHOT_TTL_S
    assert datetime.fromisoformat(document["as_of"]).tzinfo is not None

    assert document["failures"]["current"] == {
        "failed": _CURRENT_FAILED,
        "crashed": _CURRENT_CRASHED,
    }
    assert document["failures"]["prior"] == {
        "failed": _PRIOR_FAILED,
        "crashed": _PRIOR_CRASHED,
    }
    trend = document["failures"]["trend"]
    assert len(trend) == _TREND_POINTS, "2 x 7d in 12h buckets is a dense 28-point series"
    assert sum(bucket["failed"] for bucket in trend) == _CURRENT_FAILED + _PRIOR_FAILED
    assert sum(bucket["crashed"] for bucket in trend) == _CURRENT_CRASHED + _PRIOR_CRASHED
    # Newest bucket first, so a step index is "how many buckets behind the
    # snapshot this bucket starts", the same numbering the seed's ages use.
    newest_first = list(reversed(trend))
    assert [
        (step, bucket["failed"], bucket["crashed"])
        for step, bucket in enumerate(newest_first, start=1)
        if bucket["failed"] or bucket["crashed"]
    ] == list(_FAILURE_BUCKETS), (
        "each seeded failure must land in its own bucket of the dense series"
    )
    # The grid is anchored on the snapshot's own instant, so every bucket start
    # is a whole number of buckets behind it (the trend read takes its own
    # statement instant, so its anchor is microseconds off the summary's).
    as_of = datetime.fromisoformat(document["as_of"])
    for step, bucket in enumerate(newest_first, start=1):
        offset = as_of - datetime.fromisoformat(bucket["bucket_start"])
        assert abs(offset - _TREND_BUCKET * step) < timedelta(seconds=5), (
            "the dense series must be one contiguous bucket grid anchored on the snapshot instant"
        )

    assert document["claim_latency"]["worst_clean_p95_queue"] == _QUEUE_SLOW
    assert document["claim_latency"]["worst_clean_p95_s"] == pytest.approx(
        _SLOW_QUEUE_P95_S, abs=1e-6
    )
    assert document["claim_latency"]["clean_count"] == len(_SLOW_QUEUE_WAITS) + len(
        _LIVE_QUEUE_WAITS
    )
    assert document["claim_latency"]["deferred_count"] == 1

    assert document["dead_letters"]["open_count"] == 2
    assert document["dead_letters"]["depth_capped"] is False
    assert document["dead_letters"]["oldest_open_at"] is not None
    assert _OLDEST_DEAD_LETTER_AGE_S < document["dead_letters"]["oldest_open_age_s"] < 8_000.0

    assert document["queues_truncated"] is False
    assert [queue["queue"] for queue in document["queues"]] == [
        _QUEUE_PAUSED,
        _QUEUE_CAP,
        _QUEUE_LIVE,
        _QUEUE_OVER,
        _QUEUE_STALLED,
        _QUEUE_SLOW,
    ], "paused first, then queues carrying work, then idle ones by name"


async def test_the_page_renders_the_snapshot_the_json_serves(lab: _FleetLab) -> None:
    """The console HTML carries the same document the API serialises.

    Read from one memo entry, so the snapshot instant, the dense trend table,
    the claim-latency card, the dead-letter card and the queue table's numbers
    are the JSON body's own values rather than a second read's.
    """
    _invalidate_snapshot(lab.app)
    document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    html = await _html(lab.app, f"/admin/?window={_WINDOW}")
    as_of = datetime.fromisoformat(document["as_of"])

    assert as_of in [
        datetime.fromisoformat(stamp) for stamp in re.findall(r'<time datetime="([^"]+)"', html)
    ], "the page must date itself with the snapshot's own database instant"
    assert "cached up to 5s" in html
    assert _fleet_trend_rows(html) == [
        (datetime.fromisoformat(bucket["bucket_start"]), bucket["failed"], bucket["crashed"])
        for bucket in document["failures"]["trend"]
    ]

    failures = _card(html, "fleet-failures-heading")
    assert f"Prior {_WINDOW}: {_PRIOR_FAILED} failed, {_PRIOR_CRASHED} crashed" in failures
    assert re.search(rf">\s*{_CURRENT_FAILED}<span[^>]*> failed", failures) is not None

    latency = _card(html, "fleet-latency-heading")
    assert _QUEUE_SLOW in latency, "the claim-latency card must name the queue it reports"
    assert f">{humanize_wait(_SLOW_QUEUE_P95_S)}<" in latency, (
        "the worst clean p95 must render as the human duration of that percentile"
    )
    assert "5 clean, 1 deferred samples" in latency

    dead_letters = _card(html, "fleet-dlq-heading")
    oldest_open = datetime.fromisoformat(document["dead_letters"]["oldest_open_at"])
    assert any(
        datetime.fromisoformat(stamp) == oldest_open
        for stamp in re.findall(r'<time datetime="([^"]+)"', dead_letters)
    ), "the dead-letter card must date its oldest episode from the snapshot's own read"
    assert "No open episodes" not in dead_letters

    assert ">6<" in _card(html, "fleet-queues-heading")
    assert len(_fleet_queue_rows(html)) == len(document["queues"])

    polled = await _partial(lab.app, f"/admin/?window={_WINDOW}")
    assert polled.status_code == 200, polled.text[:400]
    assert "<html" not in polled.text, "an htmx poll must answer the body fragment alone"
    assert [(failed, crashed) for _, failed, crashed in _fleet_trend_rows(polled.text)] == [
        (failed, crashed) for _, failed, crashed in _fleet_trend_rows(html)
    ], "the polled fragment must carry the same trend the page did"
    assert len(_fleet_queue_rows(polled.text)) == len(document["queues"])


async def test_on_time_armed_work_is_healthy_where_overdue_work_is_a_stall(
    lab: _FleetLab,
) -> None:
    """The two armed shapes side by side, on the queue page and in the JSON.

    ``fleet_live_q`` holds two rows armed an hour out: armed depth is not a
    stall, so it renders no verdict at all. ``fleet_stalled_q`` holds one row
    whose due time passed 400 s ago, past the five-minute bound, so it reports
    the promotion stall and nothing else.
    """
    document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    by_queue = {queue["queue"]: queue for queue in document["queues"]}

    on_time = by_queue[_QUEUE_LIVE]
    assert on_time["scheduled_count"] == 2
    assert on_time["due_scheduled_count"] == 0
    assert on_time["oldest_due_scheduled_age_s"] is None
    assert on_time["verdicts"] == [], "on-time armed work is a scheduled wave, not a stall"

    overdue = by_queue[_QUEUE_STALLED]
    assert overdue["due_scheduled_count"] == 1
    assert overdue["oldest_due_scheduled_age_s"] > 300.0
    assert overdue["verdicts"] == ["promotion-stalled"]

    html = await _html(lab.app, f"/admin/?window={_WINDOW}")
    assert "data-verdict" not in _queue_row(html, _QUEUE_LIVE)
    assert 'data-verdict="promotion-stalled"' in _queue_row(html, _QUEUE_STALLED)


async def test_a_paused_queue_reports_only_its_pause(lab: _FleetLab) -> None:
    """A pause suppresses the capacity fault its own depth would otherwise earn.

    The queue has due work and no live worker: unpaused that is unservable, and
    the whole point of the pause verdict is that an operator who stopped the
    queue is not shown a starvation alarm for stopping it.
    """
    document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    paused = next(queue for queue in document["queues"] if queue["queue"] == _QUEUE_PAUSED)

    assert paused["verdicts"] == ["paused"]
    assert paused["paused_at"] is not None
    assert 0.0 <= paused["paused_age_s"] < 300.0
    assert paused["due_pending_count"] == 2
    assert paused["live_workers"] == 0, "the fault behind the pause is still the fault"

    html = await _html(lab.app, f"/admin/?window={_WINDOW}")
    row = _queue_row(html, _QUEUE_PAUSED)
    assert 'data-verdict="paused"' in row
    assert 'data-verdict="unservable"' not in row


async def test_the_queue_cap_and_per_key_limit_render_with_exact_slot_occupancy(
    lab: _FleetLab,
) -> None:
    """The stored cap and the actor-derived capacity are different numbers.

    The queue's own row carries ``max_concurrent`` 5 with a 2-per-key budget,
    while the capacity that can serve it is the routed actor's cap times the
    live workers. Its occupied slots are the queue-cap bucket's alone: the
    tenant partition bucket of the same queue holds two more and must not be
    counted as queue-cap occupancy.
    """
    document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    cap = next(queue for queue in document["queues"] if queue["queue"] == _QUEUE_CAP)

    assert cap["mode"] == "round_robin"
    assert cap["max_concurrent"] == 5
    assert cap["max_concurrent_per_key"] == 2
    assert cap["actor_capacity"] == 8
    assert cap["effective_capacity"] == 8
    assert cap["held_slots"] == 3, (
        "two held slots plus the one the cap retired; the tenant partition "
        "bucket's two live slots belong to that partition's budget"
    )
    assert cap["draining_slots"] == 1
    assert cap["paused_at"] is None

    html = await _html(lab.app, f"/admin/?window={_WINDOW}")
    row = _queue_row(html, _QUEUE_CAP)
    assert "cap 5, 2 per key" in row
    assert "8 effective" in row
    assert ">3 / 1<" in row

    queues_html = await _html(lab.app, "/admin/queues")
    queue_rows = [chunk for chunk in queues_html.split("<tr") if f">{_QUEUE_CAP}</a>" in chunk]
    assert len(queue_rows) == 1, f"/admin/queues must render exactly one row for {_QUEUE_CAP}"
    held_match = re.search(r">(\d+) held</span>", queue_rows[0])
    draining_match = QUEUE_DRAINING_BADGE_RE.search(queue_rows[0])
    assert held_match is not None and draining_match is not None, queue_rows[0]
    assert int(held_match.group(1)) == cap["held_slots"], (
        "/admin/queues and /admin/api/fleet must report identical held slot counts"
    )
    assert int(draining_match.group(1)) == cap["draining_slots"], (
        "/admin/queues and /admin/api/fleet must report identical draining slot counts"
    )


async def test_due_work_beyond_one_wave_is_reported_as_over_capacity(lab: _FleetLab) -> None:
    """Three due rows behind one worker's single slot is utilization 3."""
    document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    over = next(queue for queue in document["queues"] if queue["queue"] == _QUEUE_OVER)

    assert over["due_pending_count"] == 3
    assert over["effective_capacity"] == 1
    assert over["utilization"] == pytest.approx(3.0)
    assert over["verdicts"] == ["over-capacity"]


async def test_an_idle_uncapped_queue_does_not_fabricate_zero_actor_counts(
    lab: _FleetLab,
) -> None:
    """No imbalance row means unknown actor counts, not zero routed actors.

    The imbalance read deliberately omits an idle queue routed only by uncapped
    actors, while the status census includes its stored queue configuration.
    The API must preserve that absent measurement as null rather than claiming
    that no actors route to the queue.
    """
    queue = "fleet_idle_uncapped_q"
    conn = await asyncpg.connect(lab.dsn)
    try:
        await _seed_config(
            conn, lab.schema, actor="fleet_idle_uncapped_a", queue=queue, max_concurrent=None
        )
        await _seed_queue_config(conn, lab.schema, queue=queue)
        _invalidate_snapshot(lab.app)

        document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
        idle = next(row for row in document["queues"] if row["queue"] == queue)

        assert idle["live_workers"] == 0
        assert idle["actor_capacity"] is None
        assert idle["routed_actor_count"] is None
        assert idle["uncapped_actor_count"] is None
        assert idle["verdicts"] == []
    finally:
        try:
            await conn.execute(f'DELETE FROM "{lab.schema}".actor_config WHERE queue = $1', queue)
            await conn.execute(f'DELETE FROM "{lab.schema}".queues WHERE name = $1', queue)
        finally:
            _invalidate_snapshot(lab.app)
            await conn.close()


# ── The dead-letter depth cap ───────────────────────────────────────────


async def test_an_oversized_dead_letter_queue_reports_its_floor_and_says_so(
    lab: _FleetLab,
) -> None:
    """Past the sample cap the depth is the floor, flagged, with an exact age.

    The read stops at its cap, so the honest answer is "at least this deep":
    a fabricated exact count and a truncated one that does not say so both read
    as a healthy queue when the queue is not.
    """
    conn = await asyncpg.connect(lab.dsn)
    try:
        await _plant_open_dead_letters(conn, lab.schema, DEAD_LETTER_DEPTH_SAMPLE_CAP + 1)
        _invalidate_snapshot(lab.app)

        document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
        dead_letters = document["dead_letters"]
        assert dead_letters["depth_capped"] is True
        assert dead_letters["open_count"] == DEAD_LETTER_DEPTH_SAMPLE_CAP
        assert dead_letters["oldest_open_age_s"] is not None
        assert dead_letters["oldest_open_age_s"] > _OLDEST_DEAD_LETTER_AGE_S + 600.0, (
            "the age is exact even when the depth is truncated: it is its own index read"
        )

        card = _card(await _html(lab.app, f"/admin/?window={_WINDOW}"), "fleet-dlq-heading")
        assert "a sampled floor" in card
    finally:
        try:
            await _drop_planted_dead_letters(conn, lab.schema)
        finally:
            _invalidate_snapshot(lab.app)
            await conn.close()


# ── Assembled composition: one memo and one pool across every surface ──


async def test_fleet_and_insights_share_one_memo_without_cross_surface_collisions(
    lab: _FleetLab,
) -> None:
    """Both fleet-wide surfaces resolve one app-owned memo, never each other's
    document.

    The console and the insights page read overlapping aggregates, so the
    composition claim is the one the unit tiers cannot make: the fleet entry,
    the insights entry and each per-actor grouping are distinct documents of
    one memo, each served to its own surface inside the TTL and none leaked
    across a surface or a toggle.
    """
    _invalidate_snapshot(lab.app)

    fleet = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    page = await _html(lab.app, f"/admin/insights?window={_WINDOW}")
    ungrouped_at = _snapshot_read_at(page)

    # A different surface's document would not even render: the insights page
    # renders its own six-read snapshot, and a fleet document's keys would
    # fail the render outright.
    assert "Wait distribution" in page, "the insights page must render its own sections"

    grouped_at = _snapshot_read_at(
        await _html(lab.app, f"/admin/insights?window={_WINDOW}&per_actor=true")
    )
    assert grouped_at > ungrouped_at, "the per-actor grouping is its own snapshot, not a shared one"

    # Toggling back serves the ungrouped entry, and the fleet entry survived
    # both insights reads: the surface and the toggle each key the cache.
    assert _snapshot_read_at(await _html(lab.app, f"/admin/insights?window={_WINDOW}")) == (
        ungrouped_at
    )
    fleet_again = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    assert fleet_again["as_of"] == fleet["as_of"], (
        "the insights reads must not evict or overwrite the fleet's cached snapshot"
    )


async def test_pool_rotation_and_teardown_retire_cached_snapshots_on_both_surfaces(
    lab: _FleetLab,
) -> None:
    """A rotated pool and an ended lifespan both leave neither surface a stale
    document.

    The rotation leg is ``TaskQ.reload_credentials()``'s shape (the host swaps
    ``app.state.taskq_pg_pool`` under a running app); the teardown leg is the
    lifespan ending and a new bundle being published. After each, both surfaces
    read fresh documents through the new pool, and the new memo serves its own
    entries inside the TTL.
    """
    fleet_settings = {"admin_worker_liveness_seconds": "3600"}
    pool_a = await asyncpg.create_pool(lab.dsn, min_size=1, max_size=2)
    pool_b = await asyncpg.create_pool(lab.dsn, min_size=1, max_size=2)
    app = FastAPI()
    try:
        bundle = create_router(
            pool_a, schema=lab.schema, base_path="/admin", settings=fleet_settings
        )
        setup_admin_state(app, bundle)
        app.include_router(bundle.router, prefix="/admin")
        memo = app.state.taskq_fleet_snapshot_memo

        fleet_a = await _json(app, f"/admin/api/fleet?window={_WINDOW}")
        page_a = _snapshot_read_at(await _html(app, f"/admin/insights?window={_WINDOW}"))

        # Mid-lifespan rotation: both surfaces re-read through the new pool.
        app.state.taskq_pg_pool = pool_b
        fleet_b = await _json(app, f"/admin/api/fleet?window={_WINDOW}")
        page_b = _snapshot_read_at(await _html(app, f"/admin/insights?window={_WINDOW}"))
        assert datetime.fromisoformat(fleet_b["as_of"]) > datetime.fromisoformat(fleet_a["as_of"])
        assert page_b > page_a, "the rotation must retire the cached insights document too"
        assert (await _json(app, f"/admin/api/fleet?window={_WINDOW}"))["as_of"] == fleet_b[
            "as_of"
        ], "the new pool's own entries are served inside the TTL"

        # Teardown: the lifespan's memo is retired, and the next one reads fresh.
        teardown_admin_state(app)
        reborn = create_router(
            pool_b, schema=lab.schema, base_path="/admin", settings=fleet_settings
        )
        setup_admin_state(app, reborn)
        assert app.state.taskq_fleet_snapshot_memo is not memo, (
            "a new lifespan publishes its own memo"
        )
        fleet_c = await _json(app, f"/admin/api/fleet?window={_WINDOW}")
        assert datetime.fromisoformat(fleet_c["as_of"]) > datetime.fromisoformat(fleet_b["as_of"])
        page_c = _snapshot_read_at(await _html(app, f"/admin/insights?window={_WINDOW}"))
        assert page_c > page_b, "teardown must retire the cached insights document too"
    finally:
        await pool_a.close()
        await pool_b.close()


# ── The bounded read: a real statement timeout ─────────────────────────


async def test_a_stalled_read_times_out_without_caching_or_leaking_the_bound(
    lab: _FleetLab,
) -> None:
    """The transaction-local 2 s bound really fires, and leaves nothing behind.

    A second session holds ``jobs`` under an ACCESS EXCLUSIVE lock, so the
    snapshot's first read cannot complete while the request is in flight: the
    only way the request can answer is its own statement timeout cancelling the
    read. The failure maps to the admin 503 outage surface on both ``/api/fleet``
    and ``/`` rather than serving a document, nothing is cached (the next
    request re-reads and answers the untouched fleet), and the pooled connection
    keeps no session-wide bound.
    """
    async with lab.stall_pool.acquire() as conn:
        session_bound = await conn.fetchval("SHOW statement_timeout")

    locker = await asyncpg.connect(lab.dsn)
    try:
        await locker.execute("BEGIN")
        await locker.execute(f'LOCK TABLE "{lab.schema}".jobs IN ACCESS EXCLUSIVE MODE')

        started = time.monotonic()
        response = await _get(
            lab.stall_app,
            f"/admin/api/fleet?window={_WINDOW}",
            raise_app_exceptions=False,
        )
        elapsed = time.monotonic() - started

        assert response.status_code == 503, (
            f"a stalled read must answer 503 rather than a document: {response.status_code}"
        )
        assert response.headers["retry-after"] == "5"
        assert response.json() == {"detail": "postgres_timeout"}
        assert (
            await locker.fetchval(
                "SELECT count(*) FROM pg_locks WHERE relation = $1::regclass "
                "AND mode = 'AccessExclusiveLock' AND granted",
                f'"{lab.schema}".jobs',
            )
            == 1
        ), "the response arrived while the read was still blocked"
        assert elapsed >= _STATEMENT_TIMEOUT_S, (
            "the request answered while the lock was still held, so only its own "
            f"statement timeout can have ended the read (elapsed {elapsed:.1f}s)"
        )
        assert elapsed < 60.0

        page = await _navigate(lab.stall_app, f"/admin/?window={_WINDOW}")
        assert page.status_code == 503, (
            f"the HTML console must render its branded 503 timeout page: {page.status_code}"
        )
        assert page.headers["retry-after"] == "5"
        assert "text/html" in page.headers["content-type"]
        assert "The database query timed out" in page.text
        assert '<meta http-equiv="refresh"' not in page.text
    finally:
        await locker.execute("ROLLBACK")
        await locker.close()

    async with lab.stall_pool.acquire() as conn:
        assert await conn.fetchval("SHOW statement_timeout") == session_bound, (
            "SET LOCAL must end with its transaction, never become the session's bound"
        )

    document = await _json(lab.stall_app, f"/admin/api/fleet?window={_WINDOW}")
    assert document["cache_age_s"] < FLEET_SNAPSHOT_TTL_S, (
        "the next request must read the fleet, not reuse the aborted snapshot"
    )
    assert document["failures"]["current"] == {
        "failed": _CURRENT_FAILED,
        "crashed": _CURRENT_CRASHED,
    }


async def test_an_aggregate_deadline_times_out_at_the_driver_and_is_not_cached(
    lab: _FleetLab,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A zero aggregate deadline cancels a real asyncpg read, maps to the
    timeout envelope, and leaves the next request free to read and cache a
    complete snapshot rather than reusing a failure."""
    _invalidate_snapshot(lab.app)
    original_deadline = fleet_mod.PAGE_READ_DEADLINE_S
    monkeypatch.setattr(fleet_mod, "PAGE_READ_DEADLINE_S", 0.0)

    response = await _get(
        lab.app,
        f"/admin/api/fleet?window={_WINDOW}",
        raise_app_exceptions=False,
    )

    assert response.status_code == 503, response.text[:400]
    assert response.headers["retry-after"] == "5"
    assert response.json() == {"detail": "postgres_timeout"}

    monkeypatch.setattr(fleet_mod, "PAGE_READ_DEADLINE_S", original_deadline)
    document = await _json(lab.app, f"/admin/api/fleet?window={_WINDOW}")
    assert document["failures"]["current"] == {
        "failed": _CURRENT_FAILED,
        "crashed": _CURRENT_CRASHED,
    }


#: Every bounded surface, as one parametrized case: the URL, the request kind
#: a real client sends (browser navigation, htmx poll tick, or the default
#: machine call), and the fragment root a poll must NOT find in a 503 body.
_TIMEOUT_CASES: tuple[tuple[str, str, dict[str, str], str | None], ...] = (
    (f"/admin/?window={_WINDOW}", "navigation", {"accept": "text/html"}, None),
    (f"/admin/?window={_WINDOW}", "htmx", {"hx-request": "true"}, "fleet-body"),
    (f"/admin/api/fleet?window={_WINDOW}", "machine", {}, None),
    (f"/admin/insights?window={_WINDOW}", "navigation", {"accept": "text/html"}, None),
    (f"/admin/insights?window={_WINDOW}", "htmx", {"hx-request": "true"}, "insights-body"),
    ("/admin/queues", "navigation", {"accept": "text/html"}, None),
    ("/admin/queues", "htmx", {"hx-request": "true"}, "queue-table-wrap"),
    ("/admin/history", "navigation", {"accept": "text/html"}, None),
    ("/admin/api/history/stats", "machine", {}, None),
    ("/admin/jobs", "navigation", {"accept": "text/html"}, None),
    ("/admin/jobs/count", "machine", {}, None),
)


@pytest.mark.parametrize(
    ("path", "kind", "headers", "fragment_id"),
    _TIMEOUT_CASES,
    ids=[f"{path}-{kind}" for path, kind, _, _ in _TIMEOUT_CASES],
)
async def test_a_locked_read_times_out_with_the_surfaces_own_envelope(
    lab: _FleetLab,
    path: str,
    kind: str,
    headers: dict[str, str],
    fragment_id: str | None,
) -> None:
    """A lock-induced statement timeout answers every bounded surface in that
    surface's own vocabulary, and the pool answers the next surface at once.

    Each case locks ``jobs`` (every bounded surface's first statement reads
    it), fires the request, and asserts the surface-appropriate 503 envelope:
    the JSON ``postgres_timeout`` body on machine routes, the branded non-
    retrying timeout page on a navigation, and on an htmx poll tick a 503 that
    carries no fragment to swap. The lock then releases and an immediate
    follow-up to a different admin surface answers 200, so the timed-out read
    cached nothing and stranded no connection.
    """
    _invalidate_snapshot(lab.hygiene_app)
    locker = await asyncpg.connect(lab.dsn)
    try:
        await locker.execute("BEGIN")
        await locker.execute(f'LOCK TABLE "{lab.schema}".jobs IN ACCESS EXCLUSIVE MODE')

        response = await _get(lab.hygiene_app, path, headers=headers, raise_app_exceptions=False)

        assert response.status_code == 503, f"{path} ({kind}): {response.text[:300]}"
        assert response.headers["retry-after"] == "5"
        if kind == "machine":
            assert response.json() == {"detail": "postgres_timeout"}
        else:
            assert "text/html" in response.headers["content-type"]
            assert "The database query timed out" in response.text
            assert '<meta http-equiv="refresh"' not in response.text
            if fragment_id is not None:
                assert f'id="{fragment_id}"' not in response.text, (
                    "the 503 body must carry no polled fragment for htmx to swap"
                )
    finally:
        await locker.execute("ROLLBACK")
        await locker.close()

    # The other surfaces answer immediately: no failed entry is cached, and
    # the read's connection came back clean.
    follow_path, follow_headers = next(
        (case_path, case_headers)
        for case_path, case_kind, case_headers, _ in _TIMEOUT_CASES
        if case_path != path and case_kind == "navigation"
    )
    follow = await _get(
        lab.hygiene_app, follow_path, headers=follow_headers, raise_app_exceptions=False
    )
    assert follow.status_code == 200, (
        f"{follow_path} must answer at once after {path}'s timeout: {follow.text[:300]}"
    )


async def test_a_timeout_storm_leaves_every_pool_connection_clean(lab: _FleetLab) -> None:
    """Four concurrent timed-out reads across four surfaces leave the whole
    production-sized pool ready for the next request.

    Four operators watching four surfaces while a lock stalls the reads is the
    production shape of the outage: each of the pool's four connections takes
    its own statement timeout. Afterwards every connection reports the original
    session bound, holds no open transaction, and every admin surface answers
    200 again on the first try.
    """
    bound_probe = await asyncpg.connect(lab.dsn)
    try:
        default_bound = await bound_probe.fetchval("SHOW statement_timeout")
    finally:
        await bound_probe.close()

    _invalidate_snapshot(lab.hygiene_app)
    locker = await asyncpg.connect(lab.dsn)
    try:
        await locker.execute("BEGIN")
        await locker.execute(f'LOCK TABLE "{lab.schema}".jobs IN ACCESS EXCLUSIVE MODE')

        # Four distinct surfaces at once: four checkouts, four cancelled reads.
        responses = list(
            await asyncio.gather(
                *(
                    _get(lab.hygiene_app, path, raise_app_exceptions=False)
                    for path in (
                        f"/admin/api/fleet?window={_WINDOW}",
                        f"/admin/insights?window={_WINDOW}",
                        "/admin/queues",
                        "/admin/jobs",
                    )
                )
            )
        )
        assert [response.status_code for response in responses] == [503, 503, 503, 503]
        assert lab.hygiene_pool.get_size() == UI_POOL_MAX, (
            "the storm must have opened the whole pool"
        )
    finally:
        await locker.execute("ROLLBACK")
        await locker.close()

    # Every connection the pool now holds: the session bound is untouched and
    # no transaction survived its cancelled statement.
    holders = [await lab.hygiene_pool.acquire() for _ in range(UI_POOL_MAX)]
    try:
        pids: list[int] = []
        for holder in holders:
            assert await holder.fetchval("SHOW statement_timeout") == default_bound, (
                "SET LOCAL must end with its transaction, never become the session's bound"
            )
            pids.append(await holder.fetchval("SELECT pg_backend_pid()"))
    finally:
        for holder in holders:
            await lab.hygiene_pool.release(holder)

    auditor = await asyncpg.connect(lab.dsn)
    try:
        dirty = await auditor.fetch(
            "SELECT pid, state, xact_start FROM pg_stat_activity WHERE pid = ANY($1) "
            "AND (state <> 'idle' OR xact_start IS NOT NULL)",
            pids,
        )
        assert dirty == [], "a cancelled read left its transaction open on the pool"
    finally:
        await auditor.close()

    # And every admin surface answers 200 on the first try after the storm.
    for path, kind, _, _ in _TIMEOUT_CASES:
        response = await _get(lab.hygiene_app, path, raise_app_exceptions=False)
        assert response.status_code == 200, f"{path} ({kind}): {response.text[:300]}"


# ── Degradation at the pool and at the door ────────────────────────────


async def test_a_saturated_pool_degrades_to_a_retrying_503_on_both_surfaces(
    lab: _FleetLab,
) -> None:
    """With the only connection taken, the console answers 503, not a hang.

    The JSON surface's refusal stays machine-readable and carries the retry
    hint; the page renders the same reason; and the moment the connection comes
    back both answer normally, so the degradation is the saturation and not a
    misconfiguration.
    """
    holder = await lab.saturated_pool.acquire()
    try:
        api = await _get(lab.saturated_app, "/admin/api/fleet")
        assert api.status_code == 503
        assert api.headers["retry-after"] == "2"
        assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in api.json()["detail"]

        page = await _navigate(lab.saturated_app, "/admin/")
        assert page.status_code == 503
        assert "text/html" in page.headers["content-type"]
        assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in page.text
    finally:
        await lab.saturated_pool.release(holder)

    document = await _json(lab.saturated_app, f"/admin/api/fleet?window={_WINDOW}")
    assert document["window"] == _WINDOW


async def test_both_fleet_surfaces_refuse_an_anonymous_caller(lab: _FleetLab) -> None:
    """The router's auth dependency gates the console and its JSON alike.

    The page answers a rendered refusal and the machine route a JSON envelope,
    so a script's refusal stays parseable while an operator gets a page.
    """
    api = await _get(lab.denied_app, "/admin/api/fleet")
    assert api.status_code == 401
    assert api.json() == {"detail": "Unauthorized"}

    page = await _navigate(lab.denied_app, "/admin/")
    assert page.status_code == 401
    assert "text/html" in page.headers["content-type"]
    assert "Sign in required" in page.text


# ── The queue page ceiling ─────────────────────────────────────────────


async def test_the_console_is_bounded_at_the_queue_ceiling_that_insights_ignores(
    lab: _FleetLab,
) -> None:
    """Past 200 queues the console is a bounded page and says so; insights is not.

    The ceiling fleet puts a paused queue first, so the cap always keeps the one
    state an operator must be able to act on, and two faulting queues past the
    cut. The console reports the truncation on both surfaces; ``/insights`` is
    uncapped, so those queues still render there with their own verdicts (the
    JSON's rows and the insights table's verdicts are proven read by read in
    ``tests/web_admin/test_insights.py``; this proves the assembled page).
    """
    document = await _json(lab.ceiling_app, "/admin/api/fleet")
    assert document["queues_truncated"] is True
    assert len(document["queues"]) == _QUEUE_PAGE_CEILING
    assert document["queues"][0]["queue"] == "zz_paused_q"

    html = await _html(lab.ceiling_app, "/admin/")
    rows = _fleet_queue_rows(html)
    assert len(rows) == _QUEUE_PAGE_CEILING
    assert "zz_paused_q" in rows[0]
    assert all("zz_stalled_q" not in row and "zz_uncapped_q" not in row for row in rows)
    assert "the rest of the fleet is cut at 200 rows" in html

    insights = await _html(lab.ceiling_app, "/admin/insights")
    assert "page_q_201" in insights
    assert 'data-verdict="paused"' in insights
    assert 'data-verdict="promotion-stalled"' in insights
