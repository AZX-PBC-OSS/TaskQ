# ruff: noqa: S608  # Why: schema is a fixture-derived test identifier, not user input; every value is $-bound.
"""The ``/insights`` admin page against real containers, both storage modes.

The page renders the already-merged :mod:`taskq.insights` surfaces — the
wait distribution (clean vs deferred SEPARATED, the confound labeled),
the fleet-imbalance table with its utilization verdict badges, the
overprovisioning flags, the drain estimates with their ``has_traffic``
honesty, and the cron fan-out ledger — through the admin router on a
plain Postgres 18 container and a TimescaleDB 2.32.1 (PG18) hypertable
conversion, the same both-modes matrix ``tests/test_insights.py`` runs
for the SQL layer itself.

The badge claims are the behavioral ones and are pinned a
healthy fleet renders no verdict badge anywhere on the page; a verdict
badge renders only on the pathological shape that earns it
(over-capacity utilization, an unservable queue, an idle fleet, a
runaway schedule).
"""

from __future__ import annotations

import os
import re
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

import asyncpg
import httpx
import pytest
import structlog.types

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2", reason="requires taskq[fastapi]")

from fastapi import FastAPI, HTTPException  # Why: importorskip guards the optional extra first.

from taskq._ids import new_uuid
from taskq.insights import INSIGHTS_WINDOWS
from taskq.migrate import apply_pending
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin import insights as insights_route
from taskq.web.admin._bounded_read import PAGE_READ_DEADLINE_S
from taskq.web.admin._fleet_memo import FLEET_SNAPSHOT_TTL_S
from tests.test_insights import (
    _seed_active_job,
    _seed_config,
    _seed_schedule,
    _seed_terminal_job,
    _seed_worker,
)

from ._fixtures import count_granted_access_exclusive_locks, refresh_insights_live_workers

pytestmark = pytest.mark.integration

_PG_IMAGE = os.environ.get("TASKQ_TEST_PG_IMAGE") or "postgres:18-alpine"
_TIMESCALE_IMAGE_DEFAULT = "timescale/timescaledb:2.32.1-pg18"
_TIMESCALE_IMAGE = os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or _TIMESCALE_IMAGE_DEFAULT

# The badge verdicts render as data-verdict attributes: the stable,
# text-independent hooks the badge claims are pinned through.
_OVER_CAPACITY = 'data-verdict="over-capacity"'
_UNSERVABLE = 'data-verdict="unservable"'
_IDLE_FLEET = 'data-verdict="idle-fleet"'
_RUNAWAY = 'data-verdict="runaway"'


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
#
# two schemas per mode. The mixed schema carries every pathological shape
# beside a healthy queue; the healthy schema carries only the healthy
# fleet, so "the healthy fleet renders no badges" is a whole-page claim,
# not a row-scoped one.


async def _seed_healthy_fleet(conn: asyncpg.Connection, schema: str) -> tuple[UUID, ...]:
    """One balanced queue + one clearing-on-schedule cron schedule.

    * 2 workers on ``healthy_q``, per-actor capacity 4 -> effective
      capacity 8; 2 due pending -> utilization 0.25 (no badge).
    * 5 clean terminal jobs + 4 schedule fires, all terminalised inside
      the window -> the drain estimate HAS traffic (eta 2 / (9/3600) =
      800 s -> "13m") and the queue is not overprovisioned (9 >= 2).
    * The schedule's fires == clearance in the current window and its
      prior is empty -> ``runaway_trending`` false.
    """
    await _seed_config(conn, schema, actor="healthy_a", queue="healthy_q", max_concurrent=4)
    w1 = await _seed_worker(conn, schema, queues=["healthy_q"])
    w2 = await _seed_worker(conn, schema, queues=["healthy_q"])
    for _ in range(2):
        await _seed_active_job(
            conn,
            schema,
            queue="healthy_q",
            actor="healthy_a",
            status="pending",
            scheduled_age_s=30.0,
        )
    await _seed_active_job(
        conn, schema, queue="healthy_q", actor="healthy_a", status="scheduled", scheduled_age_s=None
    )
    for _ in range(5):
        await _seed_terminal_job(
            conn, schema, queue="healthy_q", actor="healthy_a", wait_s=10.0, finished_age_s=120.0
        )
    sid = await _seed_schedule(conn, schema, actor="healthy_sched_a")
    for _ in range(2):
        await _seed_terminal_job(
            conn,
            schema,
            queue="healthy_q",
            actor="healthy_sched_a",
            wait_s=1.0,
            finished_age_s=60.0,
            schedule_id=sid,
        )
    for _ in range(2):
        await _seed_terminal_job(
            conn,
            schema,
            queue="healthy_q",
            actor="healthy_sched_a",
            wait_s=1.0,
            finished_age_s=5400.0,
            schedule_id=sid,
        )
    return (w1, w2)


async def _seed_mixed_fleet(conn: asyncpg.Connection, schema: str) -> tuple[UUID, ...]:
    """Every pathological shape beside the healthy queue of the same name.

    * ``starve_q``  - due work, no live worker -> utilization NULL -> the
      unservable badge.
    * ``overcap_q`` - 5 due jobs behind capacity 1 x 1 -> utilization 5.0 ->
      the over-capacity badge.
    * ``idle_q``    - 2 live workers, zero due depth, zero
      terminalisations in the window -> the idle-fleet badge.
    * ``quiet_q``   - due depth, no window traffic -> the drain section
      must say so, never render an eta.
    * ``runaway_a`` - 6 fires this window (1 cleared) and 3 in the prior
      hour (0 cleared): fires > cleared in both windows -> the runaway
      badge renders at the 1h window (at the 24h default the prior
      window is empty, so the verdict is honestly false - pinned too).
    * The healthy queue carries a deferred (snoozed) row and a second
      actor's rows so the wait table's clean/deferred separation and the
      per-actor x queue toggle both have something honest to show.
    """
    live_workers: list[UUID] = list(await _seed_healthy_fleet(conn, schema))

    # A deferred row: snooze_count > 0 → the deferred segment, wait = final leg only.
    await _seed_terminal_job(
        conn,
        schema,
        queue="healthy_q",
        actor="healthy_a",
        wait_s=5.0,
        finished_age_s=150.0,
        snooze_count=1,
    )
    # A second actor whose only trace is wait rows: visible only when the
    # per-actor x queue toggle groups the wait table by (actor, queue).
    for _ in range(2):
        await _seed_terminal_job(
            conn, schema, queue="healthy_q", actor="wait_only_a", wait_s=20.0, finished_age_s=180.0
        )

    await _seed_config(conn, schema, actor="starve_a", queue="starve_q", max_concurrent=4)
    for _ in range(5):
        await _seed_active_job(
            conn, schema, queue="starve_q", actor="starve_a", status="pending", scheduled_age_s=60.0
        )

    await _seed_config(conn, schema, actor="overcap_a", queue="overcap_q", max_concurrent=1)
    live_workers.append(await _seed_worker(conn, schema, queues=["overcap_q"]))
    for _ in range(5):
        await _seed_active_job(
            conn,
            schema,
            queue="overcap_q",
            actor="overcap_a",
            status="pending",
            scheduled_age_s=30.0,
        )

    live_workers.append(await _seed_worker(conn, schema, queues=["idle_q"]))
    live_workers.append(await _seed_worker(conn, schema, queues=["idle_q"]))

    await _seed_config(conn, schema, actor="quiet_a", queue="quiet_q", max_concurrent=4)
    for _ in range(4):
        await _seed_active_job(
            conn, schema, queue="quiet_q", actor="quiet_a", status="pending", scheduled_age_s=30.0
        )

    sid = await _seed_schedule(conn, schema, actor="runaway_a")
    for i in range(6):
        await _seed_terminal_job(
            conn,
            schema,
            queue="ledger_q",
            actor="runaway_a",
            wait_s=1.0,
            finished_age_s=60.0,
            status="succeeded" if i == 0 else "pending",
            schedule_id=sid,
        )
    for _ in range(3):
        await _seed_terminal_job(
            conn,
            schema,
            queue="ledger_q",
            actor="runaway_a",
            wait_s=1.0,
            finished_age_s=5400.0,  # created ~90 min ago: the prior 1h window
            status="pending",
            schedule_id=sid,
        )
    return tuple(live_workers)


# ── The lab: two apps per mode, one pool each ────────────────────────────


@dataclass
class _Mounted:
    schema: str
    app: FastAPI
    live_worker_ids: tuple[UUID, ...] = ()


@dataclass
class _Lab:
    plain_mixed: _Mounted
    plain_healthy: _Mounted
    ts_mixed: _Mounted
    ts_healthy: _Mounted


def _mount(pool: asyncpg.Pool, schema: str, live_worker_ids: tuple[UUID, ...] = ()) -> _Mounted:
    bundle = create_router(pool, schema=schema, base_path="/admin")
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    return _Mounted(schema=schema, app=app, live_worker_ids=live_worker_ids)


@pytest.fixture(scope="module")
async def lab(plain_dsn: str, timescale_dsn: str) -> AsyncIterator[_Lab]:
    """Both containers, four schemas (mixed + healthy per mode), four apps.

    The dev-env trio is set here because ``create_router`` loads settings
    at module-fixture time, before the function-scoped autouse fixture
    would have run (the hypertables suite's idiom).
    """
    mp = pytest.MonkeyPatch()
    mp.setenv("TASKQ_ENVIRONMENT", "dev")
    mp.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    try:
        run_tag = new_uuid().hex[:10]
        schemas = {
            "plain_mixed": f"insdash_van_mix_{run_tag}",
            "plain_healthy": f"insdash_van_ok_{run_tag}",
            "ts_mixed": f"insdash_ht_mix_{run_tag}",
            "ts_healthy": f"insdash_ht_ok_{run_tag}",
        }
        pools: dict[str, asyncpg.Pool] = {}
        live_workers_by_key: dict[str, tuple[UUID, ...]] = {}
        try:
            for dsn_key, dsn in (("plain", plain_dsn), ("ts", timescale_dsn)):
                setup_conn = await asyncpg.connect(dsn)
                try:
                    for suffix in ("mixed", "healthy"):
                        key = f"{dsn_key}_{suffix}"
                        schema = schemas[key]
                        await _migrate(setup_conn, schema)
                        seeder = _seed_mixed_fleet if suffix == "mixed" else _seed_healthy_fleet
                        seed_conn = await asyncpg.connect(dsn)
                        try:
                            live_workers_by_key[key] = await seeder(seed_conn, schema)
                        finally:
                            await seed_conn.close()
                finally:
                    await setup_conn.close()
                for suffix in ("mixed", "healthy"):
                    pools[f"{dsn_key}_{suffix}"] = await asyncpg.create_pool(
                        dsn, min_size=1, max_size=4
                    )
            yield _Lab(
                plain_mixed=_mount(
                    pools["plain_mixed"],
                    schemas["plain_mixed"],
                    live_workers_by_key["plain_mixed"],
                ),
                plain_healthy=_mount(
                    pools["plain_healthy"],
                    schemas["plain_healthy"],
                    live_workers_by_key["plain_healthy"],
                ),
                ts_mixed=_mount(
                    pools["ts_mixed"], schemas["ts_mixed"], live_workers_by_key["ts_mixed"]
                ),
                ts_healthy=_mount(
                    pools["ts_healthy"],
                    schemas["ts_healthy"],
                    live_workers_by_key["ts_healthy"],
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
    """The same test body against both containers: (mixed, healthy)."""
    mounted = (
        (lab.plain_mixed, lab.plain_healthy)
        if request.param == "plain"
        else (lab.ts_mixed, lab.ts_healthy)
    )
    for item in mounted:
        await refresh_insights_live_workers(
            item.app.state.taskq_pg_pool, item.schema, item.live_worker_ids
        )
        item.app.state.taskq_fleet_snapshot_memo.invalidate()
    return mounted


# ── HTTP helpers (the web_admin idiom: httpx ASGI transport) ────────────

#: The freshness disclosure's machine-readable read instant (the `<time>`
#: element's ``datetime`` attribute).
_SNAPSHOT_READ_AT = re.compile(r'Snapshot read <time datetime="([^"]+)"')

#: A browser navigation's Accept header: the admin error boundary renders a page
#: for it rather than the machine JSON envelope.
_NAVIGATION: dict[str, str] = {"accept": "text/html"}


async def _get(
    mounted: _Mounted, path: str, *, headers: dict[str, str] | None = None
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mounted.app), base_url="http://test"
    ) as client:
        return await client.get(path, headers=headers)


async def _html(mounted: _Mounted, path: str = "/admin/insights", *, htmx: bool = False) -> str:
    # A navigation asks for HTML the way a browser does, so an error answers a
    # page rather than the machine envelope an ``*/*`` caller gets.
    headers = {"HX-Request": "true"} if htmx else {"accept": "text/html"}
    resp = await _get(mounted, path, headers=headers)
    assert resp.status_code == 200, f"{path} -> {resp.status_code}: {resp.text[:400]}"
    return resp.text


def _snapshot_read_at(html: str) -> datetime:
    """The snapshot read instant the page disclosed."""
    match = _SNAPSHOT_READ_AT.search(html)
    assert match is not None, "the page must disclose the instant its snapshot was read"
    return datetime.fromisoformat(match.group(1))


def _rows_containing(html: str, needle: str) -> list[str]:
    """The rendered ``<tr>`` chunks that mention *needle*."""
    return [chunk for chunk in html.split("<tr") if needle in chunk]


# ── The sections render from the seeded shapes ──────────────────────────


async def test_page_renders_every_section_from_the_seeded_shapes(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The mixed page carries all six surfaces, each naming its queues."""
    mixed, _ = matrix
    html = await _html(mixed)
    for heading in (
        "Wait distribution",
        "Fleet imbalance",
        "Actor backlog",
        "Overprovisioning",
        "Drain estimates",
        "Cron fan-out ledger",
    ):
        assert heading in html, f"missing section: {heading}"
    # The wait table shows the queue, the imbalance table the starved queue,
    # the backlog table the configured actor, overprovisioning the idle
    # queue, drain the quiet queue, and the ledger the runaway schedule.
    for needle in (
        "healthy_q",
        "starve_q",
        "overcap_q",
        "idle_q",
        "quiet_q",
        "healthy_a",
        "runaway_a",
    ):
        assert needle in html, f"missing seeded shape: {needle}"


async def test_wait_distribution_separates_clean_from_deferred(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The confound is the point: the two segments render SEPARATED, and
    the page says honestly what the deferred segment's wait measures."""
    mixed, _ = matrix
    html = await _html(mixed)
    assert "clean" in html
    assert "deferred" in html
    # The honest labeling: deferred rows measure the final leg only (the
    # deferral moved scheduled_at forward), never the operator's own
    # snooze choice folded into queue latency.
    assert "final leg" in html
    # The segments are separate rows for the same queue, not a blend:
    # the healthy queue has both a clean and a deferred row.
    wait_rows = [r for r in _rows_containing(html, "healthy_q") if "deferred" in r or "clean" in r]
    assert any("clean" in r and "deferred" not in r for r in wait_rows), (
        "the clean segment must render as its own row"
    )
    assert any("deferred" in r and "clean" not in r for r in wait_rows), (
        "the deferred segment must render as its own row"
    )


async def test_per_actor_toggle_groups_the_wait_table_by_actor_and_queue(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """``per_actor=true`` adds the (actor, queue) grouping; the default
    per-queue grouping never renders an actor the queue grouping hides."""
    mixed, _ = matrix
    default_html = await _html(mixed)
    assert "wait_only_a" not in default_html, (
        "the per-queue grouping must not render a per-actor row"
    )
    per_actor_html = await _html(mixed, "/admin/insights?per_actor=true")
    assert "wait_only_a" in per_actor_html, "the per-actor grouping must render the actor's row"


async def test_imbalance_badges_render_only_on_pathological_shapes(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """Utilization past the high-water mark (> 1) renders the
    over-capacity badge; NULL utilization over due work renders the
    unservable badge; the healthy queue's rows render neither."""
    mixed, _ = matrix
    html = await _html(mixed)
    assert _OVER_CAPACITY in html, "overcap_q (utilization 5.0) must render the badge"
    assert _UNSERVABLE in html, "starve_q (due work, nothing to serve it) must render the badge"
    # The visual verdict sits on the pathological queue's row only.
    healthy_rows = _rows_containing(html, "healthy_q")
    assert healthy_rows, "the healthy queue must render at all"
    for row in healthy_rows:
        assert "data-verdict" not in row, f"the healthy queue must carry no verdict badge: {row!r}"


async def test_overprovisioning_flags_the_idle_fleet_with_the_window_named(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """idle_q (live workers, zero due, zero completions in the window)
    renders the idle-fleet badge WITH the window named beside it."""
    mixed, _ = matrix
    html = await _html(mixed)
    assert _IDLE_FLEET in html, "idle_q must render the idle-fleet badge"
    assert "Idle fleet" in html
    # The window the verdict was computed over is named on the badge:
    # a single-window true is a hypothesis, and the page says which
    # window the hypothesis is about.
    badge_rows = [r for r in _rows_containing(html, "idle_q") if _IDLE_FLEET in r]
    assert badge_rows and "24h" in badge_rows[0], "the idle-fleet badge must name its window"


async def test_drain_eta_renders_humanly_and_no_traffic_is_honest(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The healthy queue's eta renders as a human duration (2 due ÷
    (9 completions / 3600 s) = 800 s → "13m"); the quiet queue — due
    depth, no window traffic — says so explicitly and never renders an
    eta, because eta=0 would read as 'already drained'."""
    mixed, _ = matrix
    html = await _html(mixed)
    # healthy_q: 2 due ÷ (12 completions / 86400 s) = 14400 s → "4h".
    assert "4h" in html, "the drain eta must render as a human duration"
    quiet_rows = [r for r in _rows_containing(html, "quiet_q") if "no traffic" in r]
    assert quiet_rows, "an empty-traffic queue must say so"
    for row in quiet_rows:
        assert "4h" not in row and "0s" not in row, "a no-traffic queue must never render an eta"


async def test_cron_ledger_renders_counts_and_the_runaway_badge(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The ledger shows fires/cleared/outstanding per schedule; the
    schedule whose fires outrun clearance in both 1h windows renders the
    runaway badge — at the 24h default the prior window is empty, so the
    verdict is honestly false and no badge renders (the window
    dependency is part of the claim)."""
    mixed, _ = matrix
    default_html = await _html(mixed)
    assert _RUNAWAY not in default_html, (
        "at the 24h window the prior window is empty: no runaway verdict"
    )
    hour_html = await _html(mixed, "/admin/insights?window=1h")
    assert _RUNAWAY in hour_html, "the two-window runaway shape must render the badge"
    runaway_rows = [r for r in _rows_containing(hour_html, "runaway_a") if _RUNAWAY in r]
    assert runaway_rows, "the badge sits on the runaway schedule's row"
    row = runaway_rows[0]
    for needle in (
        "6",
        "1",
        "3",
        "0",
        "8",
    ):  # fires, cleared, prior fires, prior cleared, outstanding
        assert f">{needle}<" in row, f"the ledger must render the {needle} count"


async def test_healthy_fleet_renders_no_badges(matrix: tuple[_Mounted, _Mounted]) -> None:
    """The behavioral claim: the healthy fleet's page renders
    no verdict badge anywhere — no over-capacity, no unservable, no
    idle fleet, no runaway."""
    _, healthy = matrix
    html = await _html(healthy)
    assert "data-verdict" not in html, "a healthy fleet must render no verdict badge: " + next(
        (line for line in html.splitlines() if "data-verdict" in line), ""
    )
    # And the healthy queue's drain eta renders humanly: 2 due ÷
    # (9 completions / 86400 s) = 19200 s → "5h 20m". The rate is the
    # window's own length, not an hour: 24h of traffic spread thin.
    assert "5h 20m" in html


async def test_window_picker_lists_the_declared_windows(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """The picker offers exactly INSIGHTS_WINDOWS' keys — no all-time
    entry the archive retention would silently shrink."""
    _, healthy = matrix
    html = await _html(healthy)
    for key in INSIGHTS_WINDOWS:
        assert f"/admin/insights?window={key}" in html, f"missing picker entry: {key}"
    assert "All time" not in html


# ── The parameter contract ──────────────────────────────────────────────


async def test_unknown_query_param_is_400(matrix: tuple[_Mounted, _Mounted]) -> None:
    """An undeclared param is refused, never silently dropped."""
    mixed, _ = matrix
    resp = await _get(mixed, "/admin/insights?window=1h&actr=x")
    assert resp.status_code == 400


async def test_unknown_window_is_400(matrix: tuple[_Mounted, _Mounted]) -> None:
    """A window outside the closed set is a clean 400, never a silent
    fallback to some default (the actors page's contract)."""
    mixed, _ = matrix
    resp = await _get(mixed, "/admin/insights?window=42h")
    assert resp.status_code == 400


async def test_invalid_per_actor_value_is_400(matrix: tuple[_Mounted, _Mounted]) -> None:
    """The toggle's value space is closed too."""
    mixed, _ = matrix
    resp = await _get(mixed, "/admin/insights?per_actor=yes")
    assert resp.status_code == 400


# ── Auth ────────────────────────────────────────────────────────────────


@pytest.mark.fastapi
def test_insights_route_is_behind_the_auth_dependency(
    monkeypatch: pytest.MonkeyPatch, make_app: Any
) -> None:
    """The insights page rides the same router-level auth dependency as
    every other page: a denying auth dependency denies THIS route too."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    def deny_auth() -> None:
        raise HTTPException(status_code=401, detail="Unauthorized")

    client = make_app(auth_dependency=deny_auth)
    response = client.get("/insights")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    assert response.status_code == 401  # pyright: ignore[reportUnknownVariableType]


# ── The queue page ceiling: uncapped insights against the bounded snapshot ──
#
# One deliberate shape proves the pair of claims at once. The fleet's queue page
# (the status census the /api/fleet snapshot carries) is bounded at the insights
# layer's 200-queue ceiling and ranks paused queues first; the /insights imbalance
# table reads the uncapped per-queue facts with no ceiling at all. A fleet larger
# than the ceiling, whose paused, stalled, and uncapped-actor queues sort past it,
# therefore has to render every one of those verdicts on /insights while the
# snapshot's page drops all but the paused one (which its ranking lifts to the
# front).

_BULK_QUEUES = 202
_PAGE_CEILING = 200

_PAUSED = 'data-verdict="paused"'
_PROMOTION_STALLED = 'data-verdict="promotion-stalled"'


async def _seed_queue_page_ceiling_fleet(conn: asyncpg.Connection, schema: str) -> tuple[UUID, ...]:
    """A healthy fleet past the ceiling, plus the three queues that sort after it.

    * ``page_q_000`` .. ``page_q_201``: one live worker subscribed to every one
      of them, one capped actor each, one due job each, so every bulk queue is
      balanced (utilization 0.25) and earns no badge.
    * ``zz_paused_q``: paused, with due work and no live subscriber: unservable
      if the pause did not suppress the capacity fault.
    * ``zz_stalled_q``: a live worker and a cap, with a scheduled row whose due
      time passed 400 s ago: a promotion stall.
    * ``zz_uncapped_q``: a live worker and due work served by an actor with no
      cap, so its utilization is undefined: an uncapped queue, never unservable.
    """
    await conn.execute(
        f"""INSERT INTO {schema}.actor_config (actor, max_concurrent, max_pending, queue)
            SELECT 'page_a_' || lpad(g::text, 3, '0'), 4, NULL,
                   'page_q_' || lpad((g - 1)::text, 3, '0')
            FROM generate_series(1, $1) g""",
        _BULK_QUEUES,
    )
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at
            )
            SELECT gen_random_uuid(), 'page_a_' || lpad(g::text, 3, '0'),
                   'page_q_' || lpad((g - 1)::text, 3, '0'),
                   '{{"v": 1}}'::jsonb, 3, 'transient', 'pending'::{schema}.job_status,
                   statement_timestamp() - interval '600 seconds'
            FROM generate_series(1, $1) g""",
        _BULK_QUEUES,
    )
    subscribed = [f"page_q_{index:03d}" for index in range(_BULK_QUEUES)]
    subscribed += ["zz_stalled_q", "zz_uncapped_q"]

    await _seed_config(conn, schema, actor="zz_paused_a", queue="zz_paused_q", max_concurrent=4)
    for _ in range(2):
        await _seed_active_job(
            conn,
            schema,
            queue="zz_paused_q",
            actor="zz_paused_a",
            status="pending",
            scheduled_age_s=600.0,
        )
    await conn.execute(
        f"""INSERT INTO {schema}.queues (name, paused_at)
            VALUES ('zz_paused_q', statement_timestamp() - interval '30 minutes')"""
    )

    await _seed_config(conn, schema, actor="zz_stalled_a", queue="zz_stalled_q", max_concurrent=4)
    await _seed_active_job(
        conn,
        schema,
        queue="zz_stalled_q",
        actor="zz_stalled_a",
        status="scheduled",
        scheduled_age_s=400.0,
    )

    await _seed_config(
        conn, schema, actor="zz_uncapped_a", queue="zz_uncapped_q", max_concurrent=None
    )
    for _ in range(3):
        await _seed_active_job(
            conn,
            schema,
            queue="zz_uncapped_q",
            actor="zz_uncapped_a",
            status="pending",
            scheduled_age_s=600.0,
        )

    worker_id = new_uuid()
    await conn.execute(
        f"""INSERT INTO {schema}.workers (id, hostname, pid, queues, started_at, last_seen_at)
            VALUES ($1, 'ceiling-host', 4242, $2,
                    statement_timestamp() - interval '1 hour',
                    statement_timestamp() - interval '5 seconds')""",
        worker_id,
        subscribed,
    )
    return (worker_id,)


@pytest.fixture(scope="module")
async def ceiling_lab(plain_dsn: str) -> AsyncIterator[_Mounted]:
    """One migrated plain-PostgreSQL schema holding the ceiling fleet.

    Plain PostgreSQL only: the ceiling is a property of the bounded read and its
    ranking, not of the storage engine, and the hypertable matrix above already
    proves both engines answer the same aggregates.
    """
    mp = pytest.MonkeyPatch()
    mp.setenv("TASKQ_ENVIRONMENT", "dev")
    mp.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    schema = f"insdash_ceiling_{new_uuid().hex[:10]}"
    pool: asyncpg.Pool | None = None
    try:
        setup_conn = await asyncpg.connect(plain_dsn)
        try:
            await _migrate(setup_conn, schema)
            live_worker_ids = await _seed_queue_page_ceiling_fleet(setup_conn, schema)
        finally:
            await setup_conn.close()
        pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=1)
        yield _mount(pool, schema, live_worker_ids)
    finally:
        if pool is not None:
            await pool.close()
        cleanup_conn = await asyncpg.connect(plain_dsn)
        try:
            await cleanup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup_conn.close()
        mp.undo()


async def test_insights_renders_the_verdicts_of_queues_past_the_page_ceiling(
    ceiling_lab: _Mounted,
) -> None:
    """``/insights`` is uncapped: queues past the fleet page's 200-row ceiling
    still render, each with the verdict its own facts earn."""
    await refresh_insights_live_workers(
        ceiling_lab.app.state.taskq_pg_pool, ceiling_lab.schema, ceiling_lab.live_worker_ids
    )
    ceiling_lab.app.state.taskq_fleet_snapshot_memo.invalidate()
    html = await _html(ceiling_lab)

    # The paused queue beyond the ceiling: its pause suppresses the capacity
    # fault its zero live workers would otherwise earn.
    paused_rows = [row for row in _rows_containing(html, "zz_paused_q") if _PAUSED in row]
    assert paused_rows, "a paused queue past the page ceiling must render its pause"
    for row in paused_rows:
        assert _UNSERVABLE not in row, "a paused queue's depth is expected, never unservable"
        assert _OVER_CAPACITY not in row

    # The stalled queue beyond the ceiling: due scheduled work the promotion
    # sweep has not picked up.
    stalled_rows = [
        row for row in _rows_containing(html, "zz_stalled_q") if _PROMOTION_STALLED in row
    ]
    assert stalled_rows, "a promotion stall past the page ceiling must render its verdict"

    # The uncapped-actor queue: unbounded, which is not the same as unservable.
    uncapped_rows = _rows_containing(html, "zz_uncapped_q")
    assert uncapped_rows, "an uncapped queue with due work must still render"
    for row in uncapped_rows:
        assert "data-verdict" not in row, (
            "a queue served by an uncapped actor is unbounded, never unservable"
        )

    # And the far end of the fleet renders too: the table is uncapped, not a page.
    assert _rows_containing(html, "page_q_201"), (
        "the last bulk queue must render: the imbalance table is uncapped"
    )


async def test_the_fleet_endpoint_carries_the_bounded_queue_page(
    ceiling_lab: _Mounted,
) -> None:
    """``/api/fleet`` answers the bounded page: exactly the ceiling's worth of
    queues, the truncation flag, and only the paused queue of the three that
    sort past it."""
    await refresh_insights_live_workers(
        ceiling_lab.app.state.taskq_pg_pool, ceiling_lab.schema, ceiling_lab.live_worker_ids
    )
    ceiling_lab.app.state.taskq_fleet_snapshot_memo.invalidate()
    response = await _get(ceiling_lab, "/admin/api/fleet")
    assert response.status_code == 200, response.text[:400]
    body = response.json()

    assert body["window"] == "24h"
    assert body["queues_truncated"] is True
    assert len(body["queues"]) == _PAGE_CEILING
    names = [queue["queue"] for queue in body["queues"]]
    assert names[0] == "zz_paused_q", "the census ranks paused queues ahead of the page cut"
    assert "zz_stalled_q" not in names
    assert "zz_uncapped_q" not in names

    paused = body["queues"][0]
    assert paused["verdicts"] == ["paused"]
    assert paused["paused_age_s"] >= 1800.0
    assert paused["live_workers"] == 0
    assert paused["actor_capacity"] == 4
    assert paused["effective_capacity"] == 0
    assert paused["utilization"] is None, "no capacity serves it, so the ratio is undefined"
    assert paused["clean_latency"] == {
        "count": 0,
        "p50_s": None,
        "p95_s": None,
        "max_s": None,
    }
    assert body["claim_latency"]["worst_clean_p95_s"] is None
    assert body["claim_latency"]["clean_count"] == 0
    assert body["dead_letters"]["open_count"] == 0
    assert body["dead_letters"]["depth_capped"] is False
    assert body["dead_letters"]["oldest_open_at"] is None


async def test_the_snapshot_statement_timeout_is_transaction_local(
    ceiling_lab: _Mounted,
) -> None:
    """The per-statement bound applies inside each read's own transaction and is
    gone afterwards: the checkout the fleet used must not carry a 2 s timeout
    into whatever borrows it next.

    The fixture's pool holds exactly one connection, so the value read before and
    after the request comes from the same physical session that served it.
    """
    pool = ceiling_lab.app.state.taskq_pg_pool
    assert pool.get_max_size() == 1
    async with pool.acquire() as conn:
        before = await conn.fetchval("SHOW statement_timeout")

    # A warm memo would answer without executing any statement, proving nothing
    # about the connection's post-transaction state. Force this request to read.
    ceiling_lab.app.state.taskq_fleet_snapshot_memo.invalidate()
    response = await _get(ceiling_lab, "/admin/api/fleet")
    assert response.status_code == 200

    async with pool.acquire() as conn:
        after = await conn.fetchval("SHOW statement_timeout")
        assert after == before, "SET LOCAL must not leak past the transaction"
        assert after != "2s", "the snapshot's 2000ms bound must not become the session default"


# ── The snapshot: one bounded read shared by the page and its poll tick ──


async def test_the_page_and_its_poll_tick_render_one_snapshot(
    matrix: tuple[_Mounted, _Mounted],
) -> None:
    """A page render and the poll tick after it re-render the same snapshot.

    The six reads are archive-UNION aggregates, so the poll that re-renders the
    body must not re-run them while the TTL holds: both responses disclose the
    same read instant, and that instant is the TTL window's own evidence. The
    tick is the body fragment alone, a different wait grouping is a different
    snapshot (a later instant), and an invalidated memo reads again.
    """
    mixed, _ = matrix
    mixed.app.state.taskq_fleet_snapshot_memo.invalidate()

    page = await _html(mixed, "/admin/insights?window=1h")
    read_at = _snapshot_read_at(page)
    ttl_label = f"cached up to {FLEET_SNAPSHOT_TTL_S:g}s"
    assert ttl_label in page, "the page must disclose the TTL its snapshot is served under"
    assert "<html" in page

    tick = await _html(mixed, "/admin/insights?window=1h", htmx=True)

    assert "<html" not in tick, "the tick renders the body fragment alone"
    assert ttl_label in tick
    assert _snapshot_read_at(tick) == read_at, (
        "the poll tick must re-render the page's snapshot, not read the archive again"
    )

    grouped = await _html(mixed, "/admin/insights?window=1h&per_actor=true")

    assert ">Actor</th>" in grouped, "the grouped snapshot must render the actor column"
    assert _snapshot_read_at(grouped) > read_at, (
        "the per-actor grouping is its own snapshot, never the queue-grouped one"
    )

    mixed.app.state.taskq_fleet_snapshot_memo.invalidate()
    refreshed = await _html(mixed, "/admin/insights?window=1h")

    assert _snapshot_read_at(refreshed) > read_at, "an invalidated memo must read again"


# ── The bounded read: real statement and aggregate timeouts ─────────────


@dataclass
class _StallLab:
    mounted: _Mounted
    dsn: str


@pytest.fixture(scope="module")
async def stall_lab(plain_dsn: str) -> AsyncIterator[_StallLab]:
    """One migrated plain-PostgreSQL schema behind a single-connection pool.

    Exactly one connection, so the session state a cancelled read leaves behind
    is read back off the same physical session that served the request.
    """
    mp = pytest.MonkeyPatch()
    mp.setenv("TASKQ_ENVIRONMENT", "dev")
    mp.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    schema = f"insdash_stall_{new_uuid().hex[:10]}"
    pool: asyncpg.Pool | None = None
    try:
        setup_conn = await asyncpg.connect(plain_dsn)
        try:
            await _migrate(setup_conn, schema)
        finally:
            await setup_conn.close()
        pool = await asyncpg.create_pool(plain_dsn, min_size=1, max_size=1)
        yield _StallLab(mounted=_mount(pool, schema), dsn=plain_dsn)
    finally:
        if pool is not None:
            await pool.close()
        cleanup_conn = await asyncpg.connect(plain_dsn)
        try:
            await cleanup_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup_conn.close()
        mp.undo()


async def test_a_stalled_read_times_out_without_caching_or_leaking_the_bound(
    stall_lab: _StallLab,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The per-statement 2 s bound really ends a stalled snapshot read.

    A second session holds ``jobs`` under an ACCESS EXCLUSIVE lock, so the first
    of the six reads cannot complete while the request is in flight: only its own
    statement timeout can end it. The failure answers the branded 503 timeout
    page with no partial snapshot, nothing is cached, the pooled session keeps no
    bound of its own, and the next request reads and answers the untouched page.
    """
    mounted = stall_lab.mounted
    pool = mounted.app.state.taskq_pg_pool
    assert pool.get_max_size() == 1
    async with pool.acquire() as conn:
        session_bound = await conn.fetchval("SHOW statement_timeout")
    mounted.app.state.taskq_fleet_snapshot_memo.invalidate()

    locker = await asyncpg.connect(stall_lab.dsn)
    try:
        await locker.execute("BEGIN")
        await locker.execute(f'LOCK TABLE "{mounted.schema}".jobs IN ACCESS EXCLUSIVE MODE')

        response = await _get(mounted, "/admin/insights?window=1h", headers=_NAVIGATION)

        assert response.status_code == 503, response.text[:400]
        assert response.headers["retry-after"] == "5"
        assert "text/html" in response.headers["content-type"]
        assert "The database query timed out" in response.text
        assert 'id="insights-body"' not in response.text, (
            "a timed-out request must never render a partial snapshot"
        )
        assert (
            await count_granted_access_exclusive_locks(locker, f'"{mounted.schema}".jobs') == 1
        ), "only the locker may hold jobs ACCESS EXCLUSIVE when the timeout 503 is answered"
        timeout_events = [
            event for event in structlog_capture if event.get("event") == "admin-postgres-timeout"
        ]
        assert len(timeout_events) == 1, structlog_capture
        assert timeout_events[0]["error_type"] == "QueryCanceledError", (
            "Postgres's statement bound, not the application's aggregate deadline, "
            "must cancel the blocked read"
        )
        assert timeout_events[0]["path"] == "/admin/insights"
        assert timeout_events[0]["operation"] == "insights-snapshot"
        assert timeout_events[0]["timeout_kind"] == "statement"
        assert timeout_events[0]["schema"] == mounted.schema
        assert timeout_events[0]["window"] == "1h"
        assert timeout_events[0]["per_actor"] is False
    finally:
        await locker.execute("ROLLBACK")
        await locker.close()

    async with pool.acquire() as conn:
        assert await conn.fetchval("SHOW statement_timeout") == session_bound, (
            "SET LOCAL must end with its transaction, never become the session's bound"
        )

    recovered = await _get(mounted, "/admin/insights?window=1h")
    assert recovered.status_code == 200, (
        "a timed-out snapshot must not be cached: the next request reads fresh: "
        + recovered.text[:400]
    )
    assert 'id="insights-body"' in recovered.text


async def test_an_aggregate_deadline_times_out_and_caches_no_failure(
    stall_lab: _StallLab,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Exceeding the aggregate deadline answers the same 503 boundary, logs the
    deadline once with request path and read context, and caches nothing, so
    the next request reads a whole snapshot instead of the failure."""
    mounted = stall_lab.mounted
    mounted.app.state.taskq_fleet_snapshot_memo.invalidate()
    monkeypatch.setattr(insights_route, "PAGE_READ_DEADLINE_S", 0.0)

    response = await _get(mounted, "/admin/insights?window=1h", headers=_NAVIGATION)

    assert response.status_code == 503, response.text[:400]
    assert response.headers["retry-after"] == "5"
    assert 'id="insights-body"' not in response.text
    timeouts = [
        event for event in structlog_capture if event.get("event") == "admin-postgres-timeout"
    ]
    assert len(timeouts) == 1, structlog_capture
    assert timeouts[0]["error_type"] == "TimeoutError"
    assert timeouts[0]["path"] == "/admin/insights"
    assert timeouts[0]["operation"] == "insights-snapshot"
    assert timeouts[0]["timeout_kind"] == "deadline"
    assert timeouts[0]["schema"] == mounted.schema
    assert timeouts[0]["window"] == "1h"
    assert timeouts[0]["per_actor"] is False

    monkeypatch.setattr(insights_route, "PAGE_READ_DEADLINE_S", PAGE_READ_DEADLINE_S)
    recovered = await _get(mounted, "/admin/insights?window=1h")

    assert recovered.status_code == 200, recovered.text[:400]
    assert 'id="insights-body"' in recovered.text


async def test_a_poll_tick_that_times_out_answers_the_timeout_boundary(
    stall_lab: _StallLab, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An HX-Request tick whose read times out answers the branded 503, never a
    200 fragment.

    The shared chrome hook reacts to that 5xx by refusing the swap and showing a
    visible notice above ``<main>``, so the last good snapshot stays on screen
    labelled stale. The page loads that hook, so the degradation is wired on this
    surface rather than assumed, and the 503 body carries no polled fragment to
    swap in.
    """
    mounted = stall_lab.mounted
    page = await _html(mounted)
    assert "static/chrome.js" in page, "the page must load the shared poll-failure hook"

    mounted.app.state.taskq_fleet_snapshot_memo.invalidate()
    monkeypatch.setattr(insights_route, "PAGE_READ_DEADLINE_S", 0.0)

    tick = await _get(mounted, "/admin/insights", headers={"HX-Request": "true"})

    assert tick.status_code == 503, tick.text[:400]
    assert tick.headers["retry-after"] == "5"
    assert "text/html" in tick.headers["content-type"]
    assert "The database query timed out" in tick.text
    assert 'id="insights-body"' not in tick.text, (
        "the 503 must not carry the polled fragment: htmx keeps the last good snapshot"
    )
