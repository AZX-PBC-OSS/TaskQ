"""The Fleet console at ``GET /``, ``GET /api/fleet``, and the snapshot memo.

Unit tier, driven through the real router (auth, bootstrap, JSON and HTML
responses, error boundary) over the fail-closed pool stub: the six
``taskq.insights`` reads are scripted at the driver seam, so the page's and the
document's shape, the pause/resume markup, the trend's accessible equivalent,
the per-statement read-only transactions, the queue-page cap, the memo's reuse,
and every refusal are asserted as the caller observes them.

The memo's own lifecycle is exercised directly: TTL, the entry bound, a
rotated pool, teardown invalidation, single-flight coalescing, and the rule
that a failure or cancellation is never cached. The real-PostgreSQL half of
the endpoint lives in ``tests/web_admin/test_insights.py`` (the fleet snapshot
over a seeded fleet, including the >200-queue page cap) and
``tests/web_admin/test_fleet_pg.py`` (the assembled console end to end: the
seeded document and page, a real statement timeout, pool saturation, auth, and
the page ceiling against uncapped ``/insights``).
"""

from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2", reason="requires taskq[fastapi]")

import structlog.types
from fastapi import FastAPI, HTTPException  # Why: importorskip guards the optional extra first.
from fastapi.testclient import TestClient

from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.insights import INSIGHTS_WINDOWS
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin import fleet as fleet_mod
from taskq.web.admin._factory import get_fleet_snapshot_memo
from taskq.web.admin._fleet_memo import (
    FLEET_SNAPSHOT_MAX_ENTRIES,
    FLEET_SNAPSHOT_TTL_S,
    FleetSnapshotMemo,
    SnapshotSurface,
)
from taskq.web.admin._verdicts import (
    OVER_CAPACITY,
    PAUSED,
    PROMOTION_STALLED,
    UNSERVABLE,
    queue_verdicts,
)
from tests.web_admin._fixtures import legacy_wired_admin_app, request_for

from . import (
    RedisProbe,
    StubAcquireContext,
    StubConnection,
    StubPool,
    StubRecord,
    bounded,
)

pytestmark = [pytest.mark.fastapi]

_SCHEMA = "fleet"
_AS_OF = datetime(2026, 12, 15, 7, 30, 24, tzinfo=UTC)

# The statement fragments the six reads and their per-read ``set_config`` calls
# are scripted by. Each is distinctive of exactly one statement, so an
# unscripted read still fails closed in the stub.
_SUMMARY_FRAGMENT = "AS current_failed"
_TREND_FRAGMENT = "FROM series s"
_CENSUS_FRAGMENT = "AS draining_slots"
_IMBALANCE_FRAGMENT = "AS routed_actor_count"
_WAIT_FRAGMENT = "AS p50_wait_s"
_DEAD_LETTER_FRAGMENT = "AS oldest_age_seconds"
_STATEMENT_TIMEOUT_FRAGMENT = "set_config('statement_timeout'"
_PLAN_CONTROLS_FRAGMENT = "set_config('plan_cache_mode'"


# ── Scripted rows ───────────────────────────────────────────────────────


def _summary_row(
    *,
    as_of: datetime = _AS_OF,
    current_failed: int = 0,
    current_crashed: int = 0,
    prior_failed: int = 0,
    prior_crashed: int = 0,
) -> StubRecord:
    return StubRecord(
        as_of=as_of,
        current_failed=current_failed,
        current_crashed=current_crashed,
        prior_failed=prior_failed,
        prior_crashed=prior_crashed,
    )


def _bucket_row(start: datetime, failed: int, crashed: int) -> StubRecord:
    return StubRecord(bucket_start=start, failed_count=failed, crashed_count=crashed)


def _census_row(queue: str, **overrides: Any) -> StubRecord:
    """One ``fetch_queue_status_counts`` row: configuration and status census."""
    row: dict[str, Any] = {
        "queue": queue,
        "pending_count": 0,
        "due_pending_count": 0,
        "oldest_due_pending_age_s": None,
        "scheduled_count": 0,
        "due_scheduled_count": 0,
        "oldest_due_scheduled_age_s": None,
        "running_count": 0,
        "mode": None,
        "paused_at": None,
        "paused_age_s": None,
        "max_concurrent": None,
        "max_concurrent_per_key": None,
        "held_slots": 0,
        "draining_slots": 0,
    }
    row.update(overrides)
    return StubRecord(row)


def _imbalance_row(queue: str, **overrides: Any) -> StubRecord:
    """One ``fetch_queue_imbalance`` row: the actor-derived capacity facts."""
    row: dict[str, Any] = {
        "queue": queue,
        "depth": 0,
        "oldest_due_at": None,
        "oldest_due_age_s": None,
        "scheduled_depth": 0,
        "wave_min_scheduled_at": None,
        "wave_max_scheduled_at": None,
        "live_workers": 0,
        "actor_capacity": None,
        "effective_capacity": 0,
        "utilization": None,
        "routed_actor_count": 0,
        "uncapped_actor_count": 0,
        "paused_at": None,
        "due_scheduled_count": 0,
        "oldest_due_scheduled_age_s": None,
    }
    row.update(overrides)
    return StubRecord(row)


def _wait_row(
    queue: str,
    segment: str,
    *,
    count: int,
    p50: float | None,
    p95: float | None,
    max_wait: float | None,
) -> StubRecord:
    return StubRecord(
        queue=queue,
        segment=segment,
        count=count,
        p50_wait_s=p50,
        p95_wait_s=p95,
        max_wait_s=max_wait,
    )


def _dead_letter_row(
    *,
    depth: int = 0,
    oldest_open_at: datetime | None = None,
    oldest_age_seconds: float | None = None,
) -> StubRecord:
    """The shared open-episode sample statement's own row shape."""
    return StubRecord(
        depth=depth,
        oldest_open_at=oldest_open_at,
        oldest_age_seconds=oldest_age_seconds,
    )


class _FailingReadConnection(StubConnection):
    """A connection whose named read fails, as a statement timeout does."""

    def __init__(
        self,
        *,
        scripts: dict[str, object],
        failing_fragment: str,
        failure: type[Exception] = asyncpg.exceptions.QueryCanceledError,
    ) -> None:
        super().__init__(scripts=scripts)
        self._failing_fragment = failing_fragment
        self._failure = failure

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        if self._failing_fragment in query:
            raise self._failure(f"{self._failure.__name__} on {self._failing_fragment}")
        return await super().fetch(query, *args)


class _FailingReadAcquire(StubAcquireContext):
    def __init__(
        self,
        scripts: dict[str, object],
        connections: list[StubConnection],
        failing_fragment: str,
        failure: type[Exception],
    ) -> None:
        super().__init__(scripts=scripts, connections=connections)
        self._failing_fragment = failing_fragment
        self._failure = failure

    async def __aenter__(self) -> StubConnection:
        connection = _FailingReadConnection(
            scripts=self._scripts, failing_fragment=self._failing_fragment, failure=self._failure
        )
        self._connections.append(connection)
        return connection


class _FailingReadPool(StubPool):
    """A pool whose every checkout fails one named read."""

    def __init__(
        self,
        *,
        scripts: dict[str, object],
        failing_fragment: str,
        failure: type[Exception],
    ) -> None:
        super().__init__(scripts=scripts)
        self._failing_fragment = failing_fragment
        self._failure = failure

    def acquire(self, *, timeout: float | None = None) -> StubAcquireContext:
        return _FailingReadAcquire(
            self.scripts, self.connections, self._failing_fragment, self._failure
        )


def _fleet_pool(
    *,
    summary: StubRecord | None = None,
    trend: list[StubRecord] | None = None,
    census: list[StubRecord] | None = None,
    imbalance: list[StubRecord] | None = None,
    waits: list[StubRecord] | None = None,
    dead_letters: StubRecord | None = None,
    failing_fragment: str | None = None,
    failure: type[Exception] = asyncpg.exceptions.QueryCanceledError,
) -> StubPool:
    """A pool answering the six fleet reads (empty fleet by default)."""
    scripts: dict[str, object] = {
        _STATEMENT_TIMEOUT_FRAGMENT: "SELECT 1",
        _PLAN_CONTROLS_FRAGMENT: "SELECT 1",
        _SUMMARY_FRAGMENT: summary if summary is not None else _summary_row(),
        _TREND_FRAGMENT: trend if trend is not None else [],
        _CENSUS_FRAGMENT: census if census is not None else [],
        _IMBALANCE_FRAGMENT: imbalance if imbalance is not None else [],
        _WAIT_FRAGMENT: waits if waits is not None else [],
        _DEAD_LETTER_FRAGMENT: dead_letters if dead_letters is not None else _dead_letter_row(),
    }
    if failing_fragment is None:
        return StubPool(scripts=scripts)
    return _FailingReadPool(scripts=scripts, failing_fragment=failing_fragment, failure=failure)


class _Mounted:
    """One admin app serving the endpoint over a scripted pool."""

    def __init__(self, pool: StubPool, **router_kwargs: Any) -> None:
        self.pool = pool
        self.base_path = str(router_kwargs.get("base_path", ""))
        bundle = create_router(pool, schema=_SCHEMA, **router_kwargs)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
        self.bundle = bundle
        self.app = FastAPI()
        setup_admin_state(self.app, bundle)
        self.app.include_router(bundle.router, prefix=self.base_path)
        # Pre-warm the router-level clock probe (its own 30 s TTL): these tests
        # count checkouts, so an extra probe checkout per fresh app would be
        # noise attributed to the snapshot.
        self.app.state.taskq_db_clock_offset.expires_at = float("inf")
        self.client = TestClient(self.app, raise_server_exceptions=False)

    def fleet(self, query: str = "") -> Any:
        return self.client.get(f"{self.base_path}/api/fleet{query}")

    def page(self, query: str = "") -> Any:
        return self.client.get(f"{self.base_path}/{query}")

    def document(self, query: str = "") -> dict[str, Any]:
        response = self.fleet(query)
        assert response.status_code == 200, response.text[:400]
        body: dict[str, Any] = response.json()
        return body

    def served_connection(self) -> StubConnection:
        """The connection one request checked out (there is one per request)."""
        assert self.pool.connections, "the snapshot must check out a connection"
        return self.pool.connections[-1]


# ── The document ────────────────────────────────────────────────────────


def test_the_endpoint_serves_the_documented_document() -> None:
    """Every key is present with the seeded fleet's exact values, and the
    per-queue page carries the census, capacity, latency and verdicts.

    The document carries real datetimes (``as_of``, ``paused_at``,
    ``oldest_open_at``), which stdlib ``json`` cannot encode: a 200 here is also
    the proof that the body was rendered by ``taskq._json``.
    """
    mounted = _Mounted(
        _fleet_pool(
            summary=_summary_row(
                current_failed=3, current_crashed=1, prior_failed=5, prior_crashed=0
            ),
            trend=[
                _bucket_row(_AS_OF - timedelta(hours=22), 1, 0),
                _bucket_row(_AS_OF - timedelta(hours=2), 2, 1),
            ],
            census=[
                _census_row(
                    "email_q",
                    pending_count=4,
                    due_pending_count=3,
                    oldest_due_pending_age_s=12.5,
                    scheduled_count=2,
                    running_count=1,
                    mode="round_robin",
                    max_concurrent=8,
                    max_concurrent_per_key=2,
                    held_slots=2,
                    draining_slots=1,
                )
            ],
            imbalance=[
                _imbalance_row(
                    "email_q",
                    depth=3,
                    live_workers=2,
                    actor_capacity=8,
                    effective_capacity=16,
                    utilization=0.1875,
                    routed_actor_count=1,
                )
            ],
            waits=[
                _wait_row("email_q", "clean", count=10, p50=1.0, p95=4.0, max_wait=9.0),
                _wait_row("email_q", "deferred", count=2, p50=2.0, p95=3.0, max_wait=3.0),
            ],
            dead_letters=_dead_letter_row(
                depth=2,
                oldest_open_at=_AS_OF - timedelta(minutes=5),
                oldest_age_seconds=300.0,
            ),
        )
    )

    body = mounted.document()

    assert set(body) == {
        "window",
        "as_of",
        "cache_age_s",
        "cache_ttl_s",
        "failures",
        "claim_latency",
        "dead_letters",
        "queues_truncated",
        "queues",
    }
    assert body["window"] == "24h"
    assert datetime.fromisoformat(body["as_of"]) == _AS_OF
    assert body["cache_ttl_s"] == FLEET_SNAPSHOT_TTL_S
    assert isinstance(body["cache_age_s"], float)
    assert body["cache_age_s"] >= 0.0
    assert body["failures"]["current"] == {"failed": 3, "crashed": 1}
    assert body["failures"]["prior"] == {"failed": 5, "crashed": 0}
    assert [bucket["failed"] for bucket in body["failures"]["trend"]] == [1, 2]
    assert [bucket["crashed"] for bucket in body["failures"]["trend"]] == [0, 1]
    assert body["claim_latency"] == {
        "worst_clean_p95_queue": "email_q",
        "worst_clean_p95_s": 4.0,
        "clean_count": 10,
        "deferred_count": 2,
    }
    assert body["dead_letters"]["open_count"] == 2
    assert body["dead_letters"]["depth_capped"] is False
    assert body["dead_letters"]["oldest_open_at"] is not None
    assert datetime.fromisoformat(body["dead_letters"]["oldest_open_at"]) == (
        _AS_OF - timedelta(minutes=5)
    )
    assert body["dead_letters"]["oldest_open_age_s"] == 300.0
    assert body["queues_truncated"] is False
    assert body["queues"] == [
        {
            "queue": "email_q",
            "mode": "round_robin",
            "paused_at": None,
            "paused_age_s": None,
            "max_concurrent": 8,
            "max_concurrent_per_key": 2,
            "held_slots": 2,
            "draining_slots": 1,
            "pending_count": 4,
            "due_pending_count": 3,
            "oldest_due_pending_age_s": 12.5,
            "scheduled_count": 2,
            "due_scheduled_count": 0,
            "oldest_due_scheduled_age_s": None,
            "running_count": 1,
            "live_workers": 2,
            "actor_capacity": 8,
            "effective_capacity": 16,
            "utilization": 0.1875,
            "routed_actor_count": 1,
            "uncapped_actor_count": 0,
            "clean_latency": {"count": 10, "p50_s": 1.0, "p95_s": 4.0, "max_s": 9.0},
            "deferred_latency": {"count": 2, "p50_s": 2.0, "p95_s": 3.0, "max_s": 3.0},
            "verdicts": [],
        }
    ]


def test_claim_latency_names_the_worst_queue_and_sums_both_segments() -> None:
    """The card takes the maximum per-queue p95 rather than averaging
    percentiles, while its sample counts add across every returned queue."""
    mounted = _Mounted(
        _fleet_pool(
            census=[_census_row("alpha_q"), _census_row("beta_q")],
            waits=[
                _wait_row("alpha_q", "clean", count=2, p50=1.0, p95=4.0, max_wait=5.0),
                _wait_row("alpha_q", "deferred", count=1, p50=1.0, p95=2.0, max_wait=2.0),
                _wait_row("beta_q", "clean", count=3, p50=2.0, p95=9.0, max_wait=10.0),
                _wait_row("beta_q", "deferred", count=2, p50=2.0, p95=3.0, max_wait=4.0),
            ],
        )
    )

    assert mounted.document()["claim_latency"] == {
        "worst_clean_p95_queue": "beta_q",
        "worst_clean_p95_s": 9.0,
        "clean_count": 5,
        "deferred_count": 3,
    }


def test_the_dead_letter_card_preserves_the_capped_sample_signal() -> None:
    """The look-ahead row becomes a sampled floor plus an explicit cap flag,
    not an exact-looking count of an open population the read did not count."""
    mounted = _Mounted(
        _fleet_pool(dead_letters=_dead_letter_row(depth=DEAD_LETTER_DEPTH_SAMPLE_CAP + 1))
    )

    dead_letters = mounted.document()["dead_letters"]
    assert dead_letters["open_count"] == DEAD_LETTER_DEPTH_SAMPLE_CAP
    assert dead_letters["depth_capped"] is True


def test_an_empty_fleet_reports_explicit_nulls_rather_than_omitted_metrics() -> None:
    """A queue with no stored configuration and no completed attempts still
    renders every key: a null percentile says "no samples", never a zero that
    would read as an instant claim."""
    mounted = _Mounted(_fleet_pool(census=[_census_row("quiet_q")]))

    body = mounted.document()

    queue = body["queues"][0]
    assert queue["queue"] == "quiet_q"
    assert queue["max_concurrent"] is None
    assert queue["max_concurrent_per_key"] is None
    assert queue["paused_at"] is None
    assert queue["actor_capacity"] is None
    assert queue["utilization"] is None
    assert queue["clean_latency"] == {"count": 0, "p50_s": None, "p95_s": None, "max_s": None}
    assert queue["deferred_latency"] == {"count": 0, "p50_s": None, "p95_s": None, "max_s": None}
    assert queue["verdicts"] == []
    assert body["claim_latency"] == {
        "worst_clean_p95_queue": None,
        "worst_clean_p95_s": None,
        "clean_count": 0,
        "deferred_count": 0,
    }
    assert body["dead_letters"]["oldest_open_at"] is None
    assert body["dead_letters"]["oldest_open_age_s"] is None


def test_a_queue_without_imbalance_facts_marks_actor_counts_as_unknown() -> None:
    """The census lists configured queues that hold no work. The imbalance read
    omits an idle queue served only by uncapped actors as well as one with no
    actors, so absence proves no live worker or capped actor, but cannot prove
    zero routed actors. The document keeps those counts explicitly unknown."""
    mounted = _Mounted(_fleet_pool(census=[_census_row("configured_q", max_concurrent=4)]))

    queue = mounted.document()["queues"][0]

    assert queue["live_workers"] == 0
    assert queue["routed_actor_count"] is None
    assert queue["uncapped_actor_count"] is None
    assert queue["effective_capacity"] == 0
    assert queue["actor_capacity"] is None


def test_a_queue_outside_the_census_page_is_not_invented_from_other_reads() -> None:
    """The census is the page boundary: a capacity or latency row for a queue
    beyond it never adds a queue the page did not carry."""
    mounted = _Mounted(
        _fleet_pool(
            census=[_census_row("page_q")],
            imbalance=[_imbalance_row("page_q"), _imbalance_row("beyond_q", depth=4)],
            waits=[_wait_row("beyond_q", "clean", count=3, p50=1.0, p95=2.0, max_wait=2.0)],
        )
    )

    body = mounted.document()

    assert [queue["queue"] for queue in body["queues"]] == ["page_q"]
    assert body["claim_latency"]["clean_count"] == 0


# ── The verdicts the page carries ───────────────────────────────────────


def test_an_uncapped_actor_queue_is_healthy_rather_than_unservable() -> None:
    """A queue whose routed actors carry no cap has an UNDEFINED utilization,
    not an unservable one: a live worker serves it, so no badge renders."""
    mounted = _Mounted(
        _fleet_pool(
            census=[_census_row("uncapped_q", due_pending_count=3)],
            imbalance=[
                _imbalance_row(
                    "uncapped_q",
                    depth=3,
                    live_workers=1,
                    actor_capacity=None,
                    effective_capacity=0,
                    utilization=None,
                    routed_actor_count=1,
                    uncapped_actor_count=1,
                )
            ],
        )
    )

    queue = mounted.document()["queues"][0]

    assert queue["verdicts"] == []


def test_a_paused_queue_shows_only_its_pause() -> None:
    """Pausing suppresses the capacity and fault noise: a paused queue's depth
    growth is expected, so it must not read as starvation."""
    paused_at = _AS_OF - timedelta(hours=1)
    mounted = _Mounted(
        _fleet_pool(
            census=[
                _census_row(
                    "paused_q",
                    due_pending_count=5,
                    paused_at=paused_at,
                    paused_age_s=3600.0,
                )
            ],
            imbalance=[_imbalance_row("paused_q", depth=5)],
        )
    )

    body = mounted.document()

    queue = body["queues"][0]
    assert datetime.fromisoformat(queue["paused_at"]) == paused_at
    assert queue["verdicts"] == [PAUSED]


def test_a_stalled_promotion_queue_renders_the_promotion_verdict() -> None:
    """Scheduled work past its due time by more than the runbook bound is a
    promotion stall, reported beside any capacity fault."""
    mounted = _Mounted(
        _fleet_pool(
            census=[
                _census_row(
                    "stalled_q",
                    scheduled_count=2,
                    due_scheduled_count=2,
                    oldest_due_scheduled_age_s=301.0,
                )
            ]
        )
    )

    assert mounted.document()["queues"][0]["verdicts"] == [PROMOTION_STALLED]


def test_an_over_capacity_queue_renders_the_capacity_verdict() -> None:
    """More due work than one full wave of capacity is over capacity."""
    mounted = _Mounted(
        _fleet_pool(
            census=[_census_row("hot_q", due_pending_count=5)],
            imbalance=[
                _imbalance_row(
                    "hot_q",
                    depth=5,
                    live_workers=1,
                    actor_capacity=1,
                    effective_capacity=1,
                    utilization=5.0,
                    routed_actor_count=1,
                )
            ],
        )
    )

    assert mounted.document()["queues"][0]["verdicts"] == [OVER_CAPACITY]


def test_a_due_queue_with_no_live_worker_renders_the_unservable_verdict() -> None:
    """Due work and nothing subscribed to serve it is unservable."""
    mounted = _Mounted(_fleet_pool(census=[_census_row("orphan_q", due_pending_count=2)]))

    assert mounted.document()["queues"][0]["verdicts"] == [UNSERVABLE]


@pytest.mark.parametrize(
    ("facts", "expected"),
    [
        pytest.param({}, [], id="healthy"),
        pytest.param(
            {"paused_at": _AS_OF, "due_pending_count": 9, "live_workers": 0},
            [PAUSED],
            id="paused-suppresses-faults",
        ),
        pytest.param(
            {"due_scheduled_count": 1, "oldest_due_scheduled_age_s": 300.0},
            [],
            id="stall-boundary-not-over",
        ),
        pytest.param(
            {"due_scheduled_count": 1, "oldest_due_scheduled_age_s": 300.1},
            [PROMOTION_STALLED],
            id="stall-over-bound",
        ),
        pytest.param(
            {"due_scheduled_count": 0, "oldest_due_scheduled_age_s": 900.0},
            [],
            id="age-without-due-rows-is-not-a-stall",
        ),
        pytest.param(
            {"due_pending_count": 1, "live_workers": 1, "routed_actor_count": 1},
            [],
            id="capped-actor-served",
        ),
        pytest.param(
            {"due_pending_count": 1, "live_workers": 0},
            [UNSERVABLE],
            id="no-live-worker",
        ),
        pytest.param(
            {"due_pending_count": 1, "live_workers": 1, "routed_actor_count": 0},
            [UNSERVABLE],
            id="no-routed-actor",
        ),
        pytest.param(
            {
                "due_pending_count": 1,
                "live_workers": 1,
                "routed_actor_count": 1,
                "uncapped_actor_count": 0,
                "actor_capacity": 0,
            },
            [UNSERVABLE],
            id="every-routed-actor-capped-at-zero",
        ),
        pytest.param(
            {
                "due_pending_count": 1,
                "live_workers": 1,
                "routed_actor_count": 1,
                "uncapped_actor_count": 1,
                "actor_capacity": None,
                "utilization": None,
            },
            [],
            id="uncapped-actor-is-unbounded-not-unservable",
        ),
        pytest.param(
            {
                "due_pending_count": 1,
                "live_workers": 0,
                "routed_actor_count": 1,
                "uncapped_actor_count": 1,
                "actor_capacity": None,
                "utilization": None,
            },
            [UNSERVABLE],
            id="uncapped-actor-without-a-live-worker",
        ),
        pytest.param(
            {"due_pending_count": 0, "live_workers": 0},
            [],
            id="no-due-work-is-never-unservable",
        ),
        pytest.param(
            {"utilization": 1.0},
            [],
            id="exactly-balanced-not-over-capacity",
        ),
        pytest.param(
            {"utilization": 1.001},
            [OVER_CAPACITY],
            id="over-the-high-water-mark",
        ),
        pytest.param(
            {
                "due_pending_count": 4,
                "live_workers": 1,
                "routed_actor_count": 1,
                "actor_capacity": 2,
                "utilization": 2.0,
                "due_scheduled_count": 1,
                "oldest_due_scheduled_age_s": 400.0,
            },
            [PROMOTION_STALLED, OVER_CAPACITY],
            id="faults-in-triage-order",
        ),
    ],
)
def test_the_verdict_matrix(facts: dict[str, Any], expected: list[str]) -> None:
    """The shared helper's whole decision table, including the boundary shapes
    the operator reads (exactly 1.0 utilization, exactly the stall bound).

    Every case is one healthy served queue (a capped actor, a live worker, due
    work inside capacity) with the named facts overridden.
    """
    baseline: dict[str, Any] = {
        "paused_at": None,
        "due_pending_count": 1,
        "due_scheduled_count": 0,
        "oldest_due_scheduled_age_s": None,
        "live_workers": 1,
        "routed_actor_count": 1,
        "uncapped_actor_count": 0,
        "actor_capacity": 4,
        "utilization": 0.25,
    }
    assert queue_verdicts(**{**baseline, **facts}) == expected


# ── The bounded reads ───────────────────────────────────────────────────


def test_each_read_runs_in_its_own_read_only_transaction() -> None:
    """Six statements, six READ ONLY transactions, each preceded by a
    transaction-local statement timeout: the snapshot never holds one long
    transaction over the fleet."""
    mounted = _Mounted(_fleet_pool())

    mounted.document()

    connection = mounted.served_connection()
    assert len(connection.transactions) == 7, (
        "one READ ONLY transaction per statement read, plus the shared dead-letter "
        "sample's own transaction nested inside its read"
    )
    assert all(transaction.readonly for transaction in connection.transactions)
    assert [transaction.exits for transaction in connection.transactions] == [1] * 7
    timeouts = [
        args for query, args in connection.executed_calls if _STATEMENT_TIMEOUT_FRAGMENT in query
    ]
    assert timeouts == [("2000ms",)] * 6


def test_a_failing_read_fails_the_whole_request_and_is_not_cached() -> None:
    """A statement-timeout cancellation maps to the admin 503 timeout envelope,
    and the next request reads again rather than caching a partial snapshot."""
    mounted = _Mounted(_fleet_pool(failing_fragment=_TREND_FRAGMENT))

    first = mounted.fleet()
    assert first.status_code == 503, first.text[:200]
    assert first.headers["retry-after"] == "5"
    assert first.json() == {"detail": "postgres_timeout"}

    second = mounted.fleet()
    assert second.status_code == 503, second.text[:200]
    assert second.headers["retry-after"] == "5"
    assert second.json() == {"detail": "postgres_timeout"}
    assert len(mounted.pool.connections) == 2, (
        "a failed snapshot must not be cached: the second request reads again"
    )


def test_a_failing_read_renders_the_branded_503_page_and_is_not_cached() -> None:
    """On the HTML console, a statement-timeout cancellation renders the
    non-retrying branded 503 timeout page with Retry-After and caches nothing."""
    mounted = _Mounted(_fleet_pool(failing_fragment=_TREND_FRAGMENT))

    first = mounted.client.get("/", headers={"accept": "text/html"})
    assert first.status_code == 503, first.text[:200]
    assert first.headers["retry-after"] == "5"
    assert first.headers["content-type"].startswith("text/html")
    assert "The database query timed out" in first.text
    assert '<meta http-equiv="refresh"' not in first.text

    second = mounted.client.get("/", headers={"accept": "text/html"})
    assert second.status_code == 503, second.text[:200]
    assert len(mounted.pool.connections) == 2, (
        "a failed HTML snapshot must not be cached: the second request reads again"
    )


def test_an_ordinary_sql_error_stays_a_500_rather_than_an_outage() -> None:
    """A missing table is a bug, not a Postgres outage or a timeout: it is in
    neither 503 family, so the request fails as a 500 and the failure is not
    cached as if it were an answer."""
    mounted = _Mounted(
        _fleet_pool(
            failing_fragment=_TREND_FRAGMENT,
            failure=asyncpg.exceptions.UndefinedTableError,
        )
    )

    first = mounted.fleet()
    assert first.status_code == 500, first.text[:200]
    assert "postgres_timeout" not in first.text
    assert "postgres_unavailable" not in first.text

    second = mounted.fleet()
    assert second.status_code == 500, second.text[:200]
    assert len(mounted.pool.connections) == 2, "a failed snapshot is never cached"


def test_an_hx_poll_of_a_timed_out_read_answers_the_branded_503() -> None:
    """An htmx poll whose read timed out still gets the 503 page, not a 200 with
    an error body: htmx swaps only a 2xx, so the polled fragment keeps the last
    good data and the page's own failure notice (driven by the htmx error event)
    is what tells the operator. Proven against real htmx in
    ``test_csp_runtime.py``."""
    mounted = _Mounted(_fleet_pool(failing_fragment=_TREND_FRAGMENT))

    poll = mounted.client.get("/", headers={"HX-Request": "true", "accept": "text/html"})

    assert poll.status_code == 503, poll.text[:200]
    assert poll.headers["retry-after"] == "5"
    assert "The database query timed out" in poll.text


def test_an_aggregate_snapshot_deadline_returns_503_without_caching(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Six sequential reads that overrun the aggregate snapshot deadline return
    503 postgres_timeout with Retry-After, log the snapshot context, cache
    nothing, and allow the next request to succeed."""

    class _BlockedOnceConnection(StubConnection):
        def __init__(self, *, scripts: dict[str, object], block: bool) -> None:
            super().__init__(scripts=scripts)
            self._block = block

        async def fetch(self, query: str, *args: object) -> list[StubRecord]:
            if self._block and _TREND_FRAGMENT in query:
                # Yield once so the zero aggregate deadline fires. Without it
                # the snapshot completes and the 503 assertion fails cleanly.
                await asyncio.sleep(0)
            return await super().fetch(query, *args)

    class _BlockedOncePool(StubPool):
        def __init__(self, *, scripts: dict[str, object]) -> None:
            super().__init__(scripts=scripts)
            self._checkouts = 0
            self.releases = 0

        def acquire(self, *, timeout: float | None = None) -> StubAcquireContext:
            self._checkouts += 1
            block = self._checkouts == 1
            scripts = self.scripts
            connections = self.connections
            pool = self

            class _Acquire(StubAcquireContext):
                async def __aenter__(self) -> StubConnection:
                    conn = _BlockedOnceConnection(scripts=scripts, block=block)
                    connections.append(conn)
                    return conn

                async def __aexit__(self, *args: object) -> None:
                    pool.releases += 1

            return _Acquire(scripts=scripts, connections=connections)

    monkeypatch.setattr(fleet_mod, "PAGE_READ_DEADLINE_S", 0.0)
    base_pool = _fleet_pool()
    blocked_pool = _BlockedOncePool(scripts=base_pool.scripts)
    mounted = _Mounted(blocked_pool)

    timed_out = mounted.fleet()
    assert timed_out.status_code == 503, timed_out.text[:200]
    assert timed_out.headers["retry-after"] == "5"
    assert timed_out.json() == {"detail": "postgres_timeout"}

    admin_timeout_logs = [
        e for e in structlog_capture if e.get("event") == "admin-postgres-timeout"
    ]
    assert len(admin_timeout_logs) == 1, structlog_capture
    assert admin_timeout_logs[0]["path"] == "/api/fleet"
    assert admin_timeout_logs[0]["operation"] == "fleet-snapshot"
    assert admin_timeout_logs[0]["timeout_kind"] == "deadline"
    assert admin_timeout_logs[0]["schema"] == _SCHEMA
    assert admin_timeout_logs[0]["window"] == "24h"
    assert admin_timeout_logs[0]["deadline_s"] == 0.0
    assert admin_timeout_logs[0]["error_type"] == "TimeoutError"
    assert "0s" in str(admin_timeout_logs[0]["error"])
    assert blocked_pool.releases == 1, "the timed-out read returned its checkout"

    recovered = mounted.fleet()
    assert recovered.status_code == 200, recovered.text[:400]
    assert recovered.json()["window"] == "24h"
    assert len(mounted.pool.connections) == 2, (
        "a timed-out snapshot must not be cached: the next request reads fresh"
    )
    assert blocked_pool.releases == 2, "the recovered read returned its checkout too"


@pytest.mark.parametrize(
    ("ttl_seconds", "expected_label"),
    [(12.0, "12s"), (4.9, "4.9s")],
    ids=["whole-seconds", "fractional-seconds"],
)
def test_the_snapshot_reports_the_memos_configured_ttl(
    ttl_seconds: float, expected_label: str
) -> None:
    """``cache_ttl_s`` reflects the active memo's configured TTL, and the HTML
    label preserves fractional seconds without truncating to an integer."""
    mounted = _Mounted(_fleet_pool())
    mounted.app.state.taskq_fleet_snapshot_memo = FleetSnapshotMemo(
        ttl_seconds=ttl_seconds, clock=_ManualClock()
    )

    body = mounted.document()
    assert body["cache_ttl_s"] == ttl_seconds
    assert f"cached up to {expected_label}" in mounted.page().text


# ── The queue page cap ──────────────────────────────────────────────────


def test_the_queue_page_is_capped_and_says_so() -> None:
    """More than the ceiling's worth of queues: the page carries exactly the
    ceiling, the flag says it was cut, and the dropped queue is absent."""
    census = [_census_row(f"queue_{index:03d}") for index in range(201)]

    mounted = _Mounted(_fleet_pool(census=census))

    body = mounted.document()

    assert body["queues_truncated"] is True
    assert len(body["queues"]) == 200
    assert body["queues"][0]["queue"] == "queue_000"
    assert "queue_200" not in {queue["queue"] for queue in body["queues"]}


def test_exactly_the_ceiling_is_not_truncated() -> None:
    """The boundary: 200 queues is a complete page, not a cut one."""
    census = [_census_row(f"queue_{index:03d}") for index in range(200)]

    body = _Mounted(_fleet_pool(census=census)).document()

    assert body["queues_truncated"] is False
    assert len(body["queues"]) == 200


# ── Parameters, refusals, auth ──────────────────────────────────────────


def test_the_window_and_worker_liveness_reach_their_reads() -> None:
    """The selected window bounds every windowed read, its trend bucket comes
    from the preset map, and the configured liveness bound reaches the capacity
    read rather than merely appearing beside the response's other facts."""
    mounted = _Mounted(
        _fleet_pool(),
        settings=TaskQSettings.load(
            read_dotfiles=False,
            overrides={"environment": "dev", "admin_worker_liveness_seconds": 47},
        ),
    )

    assert mounted.document("?window=1h")["window"] == "1h"

    connection = mounted.served_connection()
    fetch_args = {
        fragment: args
        for query, args in connection.fetch_calls
        for fragment in (_TREND_FRAGMENT, _CENSUS_FRAGMENT, _IMBALANCE_FRAGMENT, _WAIT_FRAGMENT)
        if fragment in query
    }
    assert fetch_args[_TREND_FRAGMENT] == (
        timedelta(hours=1),
        timedelta(minutes=5),
        24,
    )
    assert fetch_args[_CENSUS_FRAGMENT] == (201,)
    assert fetch_args[_IMBALANCE_FRAGMENT] == (47,)
    assert fetch_args[_WAIT_FRAGMENT] == (timedelta(hours=1),)
    summary_args = [args for query, args in connection.fetchrow_calls if _SUMMARY_FRAGMENT in query]
    assert summary_args == [(timedelta(hours=1),)]


def test_an_unknown_window_is_refused() -> None:
    """A window outside the closed set is a clean 400, never a silent default."""
    mounted = _Mounted(_fleet_pool())

    response = mounted.fleet("?window=42h")

    assert response.status_code == 400
    assert "unknown insights window" in response.json()["detail"]


def test_an_undeclared_query_parameter_is_refused_as_json() -> None:
    """The endpoint declares exactly ``window``: a mistyped parameter is
    refused, and because the route is machine-readable the refusal is a JSON
    envelope even for a caller that asks for HTML."""
    mounted = _Mounted(_fleet_pool())

    response = mounted.client.get("/api/fleet?live=off", headers={"accept": "text/html"})

    assert response.status_code == 400
    assert response.headers["content-type"].startswith("application/json")
    assert "unknown filter parameter" in response.json()["detail"]


def test_the_endpoint_is_behind_the_auth_dependency(stub_pool: StubPool) -> None:
    """The snapshot rides the router-level auth dependency: a denying
    dependency denies this route too, before any database checkout."""

    def deny_auth() -> None:
        raise HTTPException(status_code=401, detail="Unauthorized")

    mounted = _Mounted(stub_pool, auth_dependency=deny_auth)

    assert mounted.fleet().status_code == 401
    assert mounted.pool.connections == [], "a refused caller must not reach the database"


def test_the_snapshot_memo_dependency_fails_closed_without_the_router() -> None:
    """A route that resolved the memo without the router's cache dependency
    would build one no other request shares and no lifespan owns; the getter
    refuses instead of silently manufacturing it."""
    with pytest.raises(RuntimeError, match="admin app caches are not published"):
        get_fleet_snapshot_memo(request_for(FastAPI()))


def test_the_endpoint_fails_closed_when_the_published_memo_is_missing() -> None:
    """Once TaskQ state is installed, losing its published memo is a wiring
    failure, not a reason to continue on the router's captured fallback."""
    mounted = _Mounted(_fleet_pool())
    del mounted.app.state.taskq_fleet_snapshot_memo

    response = mounted.fleet()

    assert response.status_code == 500
    assert mounted.pool.connections == [], "the snapshot must not run without its owned memo"


def test_legacy_manual_wiring_still_uses_its_bundle_memo() -> None:
    """A host on the supported pre-setup wiring has no namespaced memo to
    publish, so its own bundle remains the shared, lifecycle-owning instance."""
    pool = _fleet_pool()
    app, bundle = legacy_wired_admin_app(pool, schema=_SCHEMA)
    bundle.db_clock_offset.expires_at = float("inf")
    client = TestClient(app, raise_server_exceptions=False)

    first = client.get("/api/fleet")
    second = client.get("/api/fleet")

    assert first.status_code == 200, first.text[:400]
    assert second.status_code == 200, second.text[:400]
    assert len(pool.connections) == 1, "legacy requests must share the bundle's memo"


def test_a_rebuilt_bundle_republishes_its_memo_on_the_existing_router() -> None:
    """The already-included router must stop using the inactive bundle's warm
    memo as soon as setup publishes a rebuilt bundle's state."""
    mounted = _Mounted(_fleet_pool())
    assert mounted.document()["window"] == "24h"
    assert len(mounted.pool.connections) == 1

    rebuilt = create_router(mounted.pool, schema=_SCHEMA)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(mounted.app, rebuilt)
    rebuilt.db_clock_offset.expires_at = float("inf")

    mounted.document()
    assert len(mounted.pool.connections) == 2, "the rebuilt memo starts without old entries"
    mounted.document()
    assert len(mounted.pool.connections) == 2, "the rebuilt memo owns the new cache hit"


async def test_a_rebuilt_bundle_invalidates_the_retired_memo() -> None:
    """Replacing a bundle retires its memo's documents and pool references.

    The already-included router keeps the old bundle's dependency closure alive,
    so merely publishing the replacement memo would otherwise leave the old
    memo's strongly-held pool and snapshots reachable for the router's lifetime.
    """
    mounted = _Mounted(_fleet_pool())
    retired_memo = mounted.bundle.fleet_snapshot_memo
    pool = bounded(mounted.pool)
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    first, _ = await retired_memo.snapshot(
        pool, schema=_SCHEMA, window="24h", worker_liveness_seconds=30, load=load
    )
    assert first == {"read": 1}

    rebuilt = create_router(mounted.pool, schema=_SCHEMA)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    setup_admin_state(mounted.app, rebuilt)
    assert mounted.app.state.taskq_fleet_snapshot_memo is rebuilt.fleet_snapshot_memo

    second, _ = await retired_memo.snapshot(
        pool, schema=_SCHEMA, window="24h", worker_liveness_seconds=30, load=load
    )
    assert second == {"read": 2}, "the retired memo must not serve its old document"


# ── The memo: sharing one read ──────────────────────────────────────────


class _ManualClock:
    """A monotonic clock the test advances."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _memo(clock: _ManualClock, *, max_entries: int = 16) -> FleetSnapshotMemo:
    return FleetSnapshotMemo(clock=clock, max_entries=max_entries)


async def _snapshot(
    memo: FleetSnapshotMemo,
    pool: BoundedPool,
    load: Any,
    *,
    schema: str = _SCHEMA,
    window: str = "24h",
    worker_liveness_seconds: int = 30,
    surface: SnapshotSurface = "fleet",
    per_actor: bool = False,
) -> tuple[dict[str, Any], float]:
    return await memo.snapshot(
        pool,
        surface=surface,
        schema=schema,
        window=window,
        worker_liveness_seconds=worker_liveness_seconds,
        per_actor=per_actor,
        load=load,
    )


def _two_pools() -> tuple[BoundedPool, BoundedPool]:
    """Two distinct raw pools behind the per-request bounded wrappers."""
    return bounded(object()), bounded(object())


async def test_a_fresh_document_is_served_without_a_second_read() -> None:
    clock = _ManualClock()
    memo = _memo(clock)
    first_pool, _ = _two_pools()
    loads = 0

    async def load(pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    document, age = await _snapshot(memo, first_pool, load)
    assert document == {"read": 1}
    assert age == 0.0

    clock.now = 4.5
    document, age = await _snapshot(memo, first_pool, load)

    assert loads == 1, "a fresh document must not trigger another read"
    assert document == {"read": 1}
    assert age == pytest.approx(4.5), "the age is derived from the stored instant"


async def test_schema_and_worker_liveness_have_distinct_documents() -> None:
    """Facts that change the SQL answer are cache keys: neither another schema
    nor another liveness bound may inherit the first document."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    first, _ = await _snapshot(memo, pool, load)
    other_schema, _ = await _snapshot(memo, pool, load, schema="other")
    other_liveness, _ = await _snapshot(memo, pool, load, worker_liveness_seconds=47)

    assert (first, other_schema, other_liveness) == ({"read": 1}, {"read": 2}, {"read": 3})
    assert loads == 3

    assert (await _snapshot(memo, pool, load))[0] == first
    assert (await _snapshot(memo, pool, load, schema="other"))[0] == other_schema
    assert (await _snapshot(memo, pool, load, worker_liveness_seconds=47))[0] == other_liveness
    assert loads == 3, "each fact set must reuse its own document"


async def test_each_surface_and_wait_grouping_has_its_own_document() -> None:
    """The insights page's document is never the fleet console's, and the two
    wait groupings are different reads.

    The two surfaces answer different documents from overlapping tables, and the
    per-actor toggle changes the wait SQL, so a document read for one fact set
    must never be served for another: a shared entry would render the fleet's
    card data into the insights tables, or one grouping's rows under the other's
    header.
    """
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    fleet_document, _ = await _snapshot(memo, pool, load)
    queue_grouped, _ = await _snapshot(memo, pool, load, surface="insights")
    actor_grouped, _ = await _snapshot(memo, pool, load, surface="insights", per_actor=True)

    assert (fleet_document, queue_grouped, actor_grouped) == (
        {"read": 1},
        {"read": 2},
        {"read": 3},
    )
    assert loads == 3

    assert (await _snapshot(memo, pool, load))[0] == fleet_document
    assert (await _snapshot(memo, pool, load, surface="insights"))[0] == queue_grouped
    assert (await _snapshot(memo, pool, load, surface="insights", per_actor=True))[0] == (
        actor_grouped
    )
    assert loads == 3, "each surface and grouping must reuse only its own document"


async def test_every_window_and_grouping_the_admin_offers_fits_the_entry_bound() -> None:
    """The entry bound covers the whole key space both surfaces can ask for.

    The fleet console asks for one document per window and the insights page for
    one per window in each wait grouping. A viewer cycling all of them must be
    served from cache on the second pass: an eviction here costs a fresh
    six-read archive-union snapshot for a document another viewer is about to
    ask for.
    """
    memo = FleetSnapshotMemo(clock=_ManualClock())
    pool, _ = _two_pools()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    key_space: list[tuple[SnapshotSurface, bool, str]] = [
        *(("fleet", False, window) for window in INSIGHTS_WINDOWS),
        *(
            ("insights", per_actor, window)
            for window in INSIGHTS_WINDOWS
            for per_actor in (False, True)
        ),
    ]
    assert len(key_space) <= FLEET_SNAPSHOT_MAX_ENTRIES, (
        "the declared key space must fit the memo's bound"
    )

    for _pass in range(2):
        for surface, per_actor, window in key_space:
            await _snapshot(
                memo,
                pool,
                load,
                surface=surface,
                per_actor=per_actor,
                window=window,
            )

    assert loads == len(key_space), "the second pass must be served entirely from cache"


async def test_a_document_expires_after_its_ttl() -> None:
    clock = _ManualClock()
    memo = _memo(clock)
    pool, _ = _two_pools()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    await _snapshot(memo, pool, load)
    clock.now = FLEET_SNAPSHOT_TTL_S - 0.1
    await _snapshot(memo, pool, load)
    assert loads == 1

    clock.now = FLEET_SNAPSHOT_TTL_S
    document, _age = await _snapshot(memo, pool, load)

    assert loads == 2, "a document at its TTL is stale"
    assert document == {"read": 2}


async def test_concurrent_callers_share_one_in_flight_read() -> None:
    """Three viewers arriving during one read wait for it: one aggregate runs."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    release = asyncio.Event()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        await release.wait()
        return {"shared": True}

    waiters = [asyncio.create_task(_snapshot(memo, pool, load)) for _ in range(3)]
    await asyncio.sleep(0)
    release.set()
    results = await asyncio.gather(*waiters)

    assert loads == 1
    assert [document for document, _age in results] == [{"shared": True}] * 3


async def test_one_disconnected_waiter_does_not_cancel_the_read_the_others_await() -> None:
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    release = asyncio.Event()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        await release.wait()
        return {"shared": True}

    abandoning = asyncio.create_task(_snapshot(memo, pool, load))
    staying = asyncio.create_task(_snapshot(memo, pool, load))
    await asyncio.sleep(0)
    abandoning.cancel()
    with pytest.raises(asyncio.CancelledError):
        await abandoning
    release.set()

    document, _age = await asyncio.wait_for(staying, timeout=1.0)

    assert loads == 1
    assert document == {"shared": True}


async def test_the_last_waiter_leaving_cancels_the_read_and_caches_nothing() -> None:
    """Nobody wants the answer any more, so the read stops; and because it was
    cancelled it is never cached, so the next viewer reads fresh."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    release = asyncio.Event()
    cancelled = asyncio.Event()
    loads = 0
    stop_second = False

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        if stop_second:
            return {"read": loads}
        try:
            await release.wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return {"read": loads}

    waiter = asyncio.create_task(_snapshot(memo, pool, load))
    await asyncio.sleep(0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    await asyncio.wait_for(cancelled.wait(), timeout=1.0)

    stop_second = True
    document, _age = await _snapshot(memo, pool, load)

    assert loads == 2, "a cancelled read is never cached"
    assert document == {"read": 2}


async def test_a_cancelled_read_is_not_advertised_to_the_next_caller() -> None:
    """A read whose last waiter left is cancelled, and a caller arriving before
    that cancellation lands must not inherit it.

    The flight is de-registered when it is cancelled rather than when the
    cancellation is delivered, so the next viewer starts its own read instead of
    joining a task that is already doomed and getting a cancellation nobody
    asked it for.
    """
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    started = asyncio.Event()
    release = asyncio.Event()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        if loads == 1:
            started.set()
            await release.wait()
        return {"read": loads}

    abandoning = asyncio.create_task(_snapshot(memo, pool, load))
    await started.wait()
    abandoning.cancel()
    with pytest.raises(asyncio.CancelledError):
        await abandoning
    # One turn of the loop: the abandoning waiter's finally has run and asked the
    # read to stop, but the cancellation has not been delivered to it yet.
    await asyncio.sleep(0)

    document, _age = await _snapshot(memo, pool, load)

    assert document == {"read": 2}, "the new caller must get its own read, not the failed one"
    assert loads == 2
    release.set()


@pytest.mark.parametrize("failure", ["error", "cancel"], ids=["error", "cancellation"])
async def test_a_failed_read_is_never_cached(failure: str) -> None:
    """A raising or cancelled load is the caller's error; the next viewer
    retries rather than serving the failure for the TTL."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    loads = 0
    fail_next = True

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads, fail_next
        loads += 1
        if fail_next:
            fail_next = False
            if failure == "error":
                raise RuntimeError("read failed")
            raise asyncio.CancelledError
        return {"read": loads}

    expected_exception = RuntimeError if failure == "error" else asyncio.CancelledError
    with pytest.raises(expected_exception):
        await _snapshot(memo, pool, load)

    document, _age = await _snapshot(memo, pool, load)

    assert loads == 2
    assert document == {"read": 2}


async def test_an_abandoned_failing_flight_logs_once(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """When every waiter cancels and the abandoned read fails, the failure is
    retrieved and logged once instead of being silently dropped."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    started = asyncio.Event()
    cleanup_failed = asyncio.Event()

    async def failing_on_cancel(_pool: BoundedPool) -> dict[str, Any]:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cleanup_failed.set()
            raise RuntimeError("abandoned cleanup error") from None
        raise AssertionError("unreachable")

    waiter = asyncio.create_task(_snapshot(memo, pool, failing_on_cancel))
    await asyncio.wait_for(started.wait(), timeout=1.0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    await asyncio.wait_for(cleanup_failed.wait(), timeout=1.0)
    await asyncio.sleep(0)

    abandoned = [
        event
        for event in structlog_capture
        if event.get("event") == "fleet-snapshot-abandoned-read-failed"
    ]
    assert len(abandoned) == 1
    assert abandoned[0]["schema"] == _SCHEMA
    assert abandoned[0]["window"] == "24h"
    assert abandoned[0]["error_type"] == "RuntimeError"
    assert "abandoned cleanup error" in str(abandoned[0]["error"])


async def test_an_already_failed_flight_abandoned_before_delivery_logs_once(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """If the flight finishes with an exception on the same turn its sole
    waiter is cancelled before resuming, the failure is still logged once."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    started = asyncio.Event()
    fail_now = asyncio.Event()

    async def fail_when_released(_pool: BoundedPool) -> dict[str, Any]:
        started.set()
        await fail_now.wait()
        raise RuntimeError("already failed before waiter resumed")

    waiter = asyncio.create_task(_snapshot(memo, pool, fail_when_released))
    await asyncio.wait_for(started.wait(), timeout=1.0)
    fail_now.set()
    # One turn lets the inner flight finish and fail while the waiter's own
    # resumption is still queued; cancelling the waiter now makes it observe
    # CancelledError instead of the RuntimeError.
    await asyncio.sleep(0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    abandoned = [
        event
        for event in structlog_capture
        if event.get("event") == "fleet-snapshot-abandoned-read-failed"
    ]
    assert len(abandoned) == 1
    assert abandoned[0]["schema"] == _SCHEMA
    assert abandoned[0]["window"] == "24h"
    assert abandoned[0]["error_type"] == "RuntimeError"
    assert "already failed before waiter resumed" in str(abandoned[0]["error"])


async def test_an_abandoned_cleanly_cancelled_flight_emits_no_failure_log(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """When the sole waiter disconnects cleanly and the abandoned flight
    cancels without raising another error, no abandoned-read warning is logged."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def wait_until_cancelled(_pool: BoundedPool) -> dict[str, Any]:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        raise AssertionError("unreachable")

    waiter = asyncio.create_task(_snapshot(memo, pool, wait_until_cancelled))
    await asyncio.wait_for(started.wait(), timeout=1.0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    await asyncio.wait_for(cancelled.wait(), timeout=1.0)
    await asyncio.sleep(0)

    abandoned = [
        event
        for event in structlog_capture
        if event.get("event") == "fleet-snapshot-abandoned-read-failed"
    ]
    assert abandoned == []


async def test_a_waiter_delivered_failure_is_not_logged_as_abandoned(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """When a waiter receives the flight's exception directly, the memo does
    not emit an abandoned-read warning."""
    memo = _memo(_ManualClock())
    pool, _ = _two_pools()

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        raise RuntimeError("delivered to waiter")

    with pytest.raises(RuntimeError, match="delivered to waiter"):
        await _snapshot(memo, pool, load)
    await asyncio.sleep(0)

    abandoned = [
        event
        for event in structlog_capture
        if event.get("event") == "fleet-snapshot-abandoned-read-failed"
    ]
    assert abandoned == []


async def test_a_rotated_pool_drops_the_cached_document_at_once() -> None:
    """A document read through one pool is never served to a viewer on another,
    and the first lookup through the new pool clears the stale set."""
    memo = _memo(_ManualClock())
    original, rotated = _two_pools()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    await _snapshot(memo, original, load)
    await _snapshot(memo, original, load)
    assert loads == 1

    document, _age = await _snapshot(memo, rotated, load)
    assert document == {"read": 2}, "another pool's answer must never be served"

    document, _age = await _snapshot(memo, original, load)
    assert document == {"read": 3}, "the rotated lookup cleared the previous pool's entries"


async def test_rotation_is_noticed_even_when_the_requested_window_was_not_cached() -> None:
    """The first request through a rotated pool drops every old-pool entry,
    including entries for windows that request did not ask for. Otherwise stale
    entries survive beside new ones and a later lookup evicts a valid new-pool
    document, causing another six-read snapshot."""
    memo = _memo(_ManualClock())
    original, rotated = _two_pools()
    loads = 0

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        return {"read": loads}

    await _snapshot(memo, original, load, window="1h")
    await _snapshot(memo, original, load, window="6h")
    rotated_document, _ = await _snapshot(memo, rotated, load, window="24h")
    assert rotated_document == {"read": 3}

    await _snapshot(memo, rotated, load, window="1h")
    document, _ = await _snapshot(memo, rotated, load, window="24h")

    assert document == rotated_document, "the valid rotated-pool document was evicted"
    assert loads == 4, "the first rotated lookup must clear all original-pool entries"


async def test_a_rotated_pool_starts_its_own_read_while_the_old_one_is_in_flight() -> None:
    """A viewer arriving through a rotated pool while the old pool's read is
    still in flight never joins it: the flight belongs to the pool object it
    was started for, keyed by that pool's id and re-verified by identity, so
    neither a rotation nor a pool whose id() recycles is handed the other
    pool's in-flight answer."""
    memo = _memo(_ManualClock())
    original, rotated = _two_pools()
    original_started = asyncio.Event()
    release_original = asyncio.Event()
    loads: list[str] = []

    async def load(pool: BoundedPool) -> dict[str, Any]:
        tag = "original" if pool is original else "rotated"
        loads.append(tag)
        if pool is original:
            original_started.set()
            await release_original.wait()
        return {"pool": tag}

    original_waiter = asyncio.create_task(_snapshot(memo, original, load))
    await asyncio.wait_for(original_started.wait(), timeout=1.0)

    rotated_document, _age = await asyncio.wait_for(_snapshot(memo, rotated, load), timeout=1.0)

    assert rotated_document == {"pool": "rotated"}, (
        "a viewer through the rotated pool must read its own database, "
        "never the retired pool's in-flight answer"
    )
    assert loads == ["original", "rotated"], "the rotated pool started its own read"

    release_original.set()
    original_document, _age = await asyncio.wait_for(original_waiter, timeout=1.0)

    assert original_document == {"pool": "original"}, (
        "the retired pool's own waiter still got its read"
    )


async def test_invalidate_clears_the_cache_and_orphans_an_in_flight_read() -> None:
    """Teardown drops the documents and advances the generation, so a read that
    finishes afterwards cannot seed the next lifespan's cache."""
    clock = _ManualClock()
    memo = _memo(clock)
    pool, _ = _two_pools()
    loads = 0
    release = asyncio.Event()
    in_flight = False

    async def load(_pool: BoundedPool) -> dict[str, Any]:
        nonlocal loads
        loads += 1
        if in_flight:
            await release.wait()
        return {"read": loads}

    await _snapshot(memo, pool, load)
    memo.invalidate()
    await _snapshot(memo, pool, load)
    assert loads == 2, "invalidate must drop the cached document"

    clock.now = FLEET_SNAPSHOT_TTL_S
    in_flight = True
    lagging = asyncio.create_task(_snapshot(memo, pool, load))
    await asyncio.sleep(0)
    memo.invalidate()
    release.set()
    await asyncio.wait_for(lagging, timeout=1.0)

    in_flight = False
    document, _age = await _snapshot(memo, pool, load)

    assert loads == 4, "a read that finished after invalidate must not be cached"
    assert document == {"read": 4}


async def test_the_entry_bound_evicts_the_least_recently_used() -> None:
    clock = _ManualClock()
    memo = _memo(clock, max_entries=2)
    pool, _ = _two_pools()
    loads: list[str] = []

    def loader_for(window: str) -> Any:
        async def load(_pool: BoundedPool) -> dict[str, Any]:
            loads.append(window)
            return {"window": window}

        return load

    for window in ("1h", "6h", "24h"):
        await _snapshot(memo, pool, loader_for(window), window=window)
    assert loads == ["1h", "6h", "24h"], "each window is read once"

    await _snapshot(memo, pool, loader_for("24h"), window="24h")
    assert loads == ["1h", "6h", "24h"], "the newest window is still cached"

    await _snapshot(memo, pool, loader_for("1h"), window="1h")
    assert loads == ["1h", "6h", "24h", "1h"], (
        "the least recently used window was evicted, so it reads again"
    )


# ── The HTML console ────────────────────────────────────────────────────


def _seeded_console_pool() -> StubPool:
    """The six reads behind one populated fleet, shared by the page tests."""
    return _fleet_pool(
        summary=_summary_row(current_failed=3, current_crashed=1, prior_failed=5),
        trend=[
            _bucket_row(_AS_OF - timedelta(hours=22), 0, 0),
            _bucket_row(_AS_OF - timedelta(hours=20), 1, 0),
            _bucket_row(_AS_OF - timedelta(hours=18), 2, 1),
        ],
        census=[
            _census_row(
                "email_q",
                pending_count=4,
                due_pending_count=3,
                scheduled_count=2,
                running_count=1,
                mode="round_robin",
                max_concurrent=8,
                max_concurrent_per_key=2,
                held_slots=2,
                draining_slots=1,
            )
        ],
        imbalance=[
            _imbalance_row(
                "email_q",
                depth=3,
                live_workers=2,
                actor_capacity=8,
                effective_capacity=16,
                utilization=0.1875,
                routed_actor_count=1,
            )
        ],
        waits=[_wait_row("email_q", "clean", count=10, p50=1.0, p95=4.0, max_wait=9.0)],
        dead_letters=_dead_letter_row(
            depth=2,
            oldest_open_at=_AS_OF - timedelta(minutes=5),
            oldest_age_seconds=300.0,
        ),
    )


def test_the_root_serves_the_console_with_the_snapshots_own_numbers() -> None:
    """The page an operator lands on carries the seeded fleet's own numbers:
    the failure windows, the worst-queue claim latency, the dead-letter depth,
    and the per-queue census and capacity facts."""
    mounted = _Mounted(_seeded_console_pool())

    response = mounted.page()

    assert response.status_code == 200, response.text[:400]
    assert response.headers["content-type"].startswith("text/html")
    html = response.text
    assert re.search(r"<h2\b[^>]*>\s*Fleet overview\s*</h2>", html) is not None
    assert (
        'Snapshot read <time datetime="2026-12-15T07:30:24+00:00" '
        'title="2026-12-15T07:30:24+00:00">'
    ) in html
    assert "cached up to 5s" in html
    assert "Prior 24h: 5 failed, 0 crashed" in html
    assert 'worst clean p95 on <span class="font-mono">email_q</span>' in html
    assert '<p class="mt-1 text-2xl font-semibold">4s</p>' in html
    assert "10 clean, 0 deferred samples" in html
    assert "Oldest open" in html and "5m ago" in html
    assert "3 / 4" in html, "the pending column is due / total"
    assert "0 / 2" in html, "the scheduled column is due / total"
    assert "16 effective" in html
    assert "cap 8, 2 per key" in html
    assert "19%" in html
    assert "0 with at least one verdict" in html


@pytest.mark.parametrize("base_path", ["", "/admin"], ids=["root-mount", "prefixed-mount"])
def test_the_console_announces_and_enforces_its_queue_page_cap(base_path: str) -> None:
    """The HTML surface, not only the JSON document, must show the bounded
    page's 200 rows, carry the mounted prefix in both the Insights link and
    API path, and mark the truncation state."""
    census = [_census_row(f"queue_{index:03d}") for index in range(201)]
    mounted = _Mounted(_fleet_pool(census=census), base_path=base_path)

    html = mounted.page().text

    assert "queue_199" in html
    assert "queue_200" not in html
    assert 'id="fleet-queue-truncation-state"' in html
    assert 'data-truncated="true"' in html
    assert "This page carries the first 200 queues by triage rank" in html
    assert f'href="{base_path}/insights?window=24h"' in html
    assert f"<code>{base_path}/api/fleet</code>" in html
    assert "a bounded page: the rest of the fleet is cut at 200 rows" in html


def test_a_paused_queue_wears_only_its_pause_badge_on_the_console() -> None:
    """The page renders the shared verdict vocabulary: one badge per verdict,
    and a paused queue suppresses its capacity noise."""
    paused_at = _AS_OF - timedelta(minutes=30)
    mounted = _Mounted(
        _fleet_pool(
            census=[_census_row("paused_q", mode="fifo", paused_at=paused_at, due_pending_count=3)],
            imbalance=[_imbalance_row("paused_q", depth=3, utilization=4.0, live_workers=2)],
        )
    )

    html = mounted.page().text

    assert 'data-verdict="paused"' in html
    assert 'data-verdict="over-capacity"' not in html
    assert "1 with at least one verdict" in html


def test_database_derived_queue_names_are_escaped_on_the_console() -> None:
    """A queue name is database-derived text. The page renders it as text, not
    as markup, which is what makes the zero-``|safe`` CSP contract hold."""
    hostile = '<img src=x onerror="alert(1)">'
    mounted = _Mounted(
        _fleet_pool(
            census=[_census_row(hostile, mode="fifo")],
            imbalance=[_imbalance_row(hostile)],
        )
    )

    html = mounted.page().text

    assert "<img src=x onerror" not in html
    assert "&lt;img src=x onerror=" in html


def test_the_trend_is_quantized_css_bars_plus_an_accessible_table() -> None:
    """The failure trend renders with no inline style at all: each bar's height
    is a compiled rule selected by ``data-level``, and the details-disclosed
    table carries the same buckets for assistive technology."""
    mounted = _Mounted(_seeded_console_pool())

    html = mounted.page().text

    assert "style=" not in html, "a strict host style-src 'self' blocks inline styles"
    # Peaks and zero buckets are distinguishable: 0 failures is the baseline,
    # the 1-total bucket is one step up, and the 3-total bucket is full height.
    assert 'data-level="0"' in html
    assert 'data-level="3"' in html
    assert 'data-level="8"' in html
    assert "<details" in html
    assert "<summary" in html
    assert '<caption class="sr-only">Failures and crashes per bucket' in html
    assert "Trend data table" in html
    table = html.split("<details", 1)[1].split("</details>", 1)[0]
    counts = re.findall(r"<td[^>]*>(\d+)</td>", table)
    assert counts == ["0", "0", "1", "0", "2", "1"]
    bucket_times = re.findall(
        r'<time datetime="([^"]+)" title="[^"]+">([^<]+)</time>',
        table,
    )
    expected_starts = (
        _AS_OF - timedelta(hours=22),
        _AS_OF - timedelta(hours=20),
        _AS_OF - timedelta(hours=18),
    )
    assert bucket_times == [
        (start.isoformat(), start.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC"))
        for start in expected_starts
    ]
    visible_labels = [label for _, label in bucket_times]
    assert len(set(visible_labels)) == len(expected_starts), (
        "each trend bucket must render a distinct visible timestamp label"
    )
    assert 'title="2026-12-14 13:30 UTC: 2 failed, 1 crashed"' in html


def test_the_console_scroll_regions_are_keyboard_focusable() -> None:
    """Wide data tables may scroll horizontally, but a keyboard operator
    must be able to focus those regions to reach every column."""
    html = _Mounted(_seeded_console_pool()).page().text

    for region_id, label_id in (
        ("fleet-trend-scroll", "fleet-trend-data-summary"),
        ("fleet-queue-scroll", "fleet-queue-table-heading"),
    ):
        region = re.search(rf'<div\b[^>]*\bid="{region_id}"[^>]*>', html)
        assert region is not None
        tag = region.group(0)
        assert 'role="region"' in tag
        assert f'aria-labelledby="{label_id}"' in tag
        assert 'tabindex="0"' in tag
        assert f'id="{label_id}"' in html


def test_the_trend_description_covers_the_current_and_prior_windows() -> None:
    """The trend query spans two selected windows, so its visible description
    and accessible table must not label older buckets as part of only the
    current window."""
    mounted = _Mounted(_fleet_pool(trend=[_bucket_row(_AS_OF - timedelta(days=13), 1, 0)]))

    html = mounted.page("?window=7d").text

    assert "current and prior 7d windows" in html
    assert "across the trailing 7d window" not in html


def test_the_console_renders_the_body_partial_for_an_htmx_poll() -> None:
    """A poll tick swaps the snapshot metadata and data: the heading, window
    picker and Pause link stay in the page, so a tick never destroys their focus."""
    mounted = _Mounted(_seeded_console_pool())

    response = mounted.client.get("/", headers={"HX-Request": "true"})

    assert response.status_code == 200, response.text[:400]
    assert "<!DOCTYPE html>" not in response.text
    assert 'id="fleet-body"' in response.text
    assert "Failure trend" in response.text
    assert 'id="fleet-failures-heading"' in response.text
    assert "Fleet overview" not in response.text
    assert "Pause live updates" not in response.text


def test_an_htmx_poll_carries_the_new_snapshot_timestamp() -> None:
    """The body swap must advance the visible read instant with the data;
    leaving it in static page chrome would show an old timestamp beside new
    fleet numbers for the rest of the polling session."""
    mounted = _Mounted(_fleet_pool())
    initial = mounted.page()
    assert f'<time datetime="{_AS_OF.isoformat()}" title="{_AS_OF.isoformat()}">' in initial.text
    refreshed_at = _AS_OF + timedelta(seconds=5)
    mounted.pool.scripts[_SUMMARY_FRAGMENT] = _summary_row(as_of=refreshed_at)
    mounted.bundle.fleet_snapshot_memo.invalidate()

    tick = mounted.client.get("/", headers={"HX-Request": "true"})

    assert tick.status_code == 200, tick.text[:400]
    assert (
        f'Snapshot read <time datetime="{refreshed_at.isoformat()}" '
        f'title="{refreshed_at.isoformat()}">'
    ) in tick.text
    assert len(mounted.pool.connections) == 2


@pytest.mark.parametrize("base_path", ["", "/admin"], ids=["root-mount", "prefixed-mount"])
def test_a_redis_outage_hands_an_htmx_page_back_to_polling_mode(base_path: str) -> None:
    """A real-time page whose Redis becomes unavailable must navigate once to
    its polling-mode URL; swapping in a fragment with no poll attributes would
    otherwise silently stop every subsequent refresh."""
    redis = RedisProbe(reachable=True)
    mounted = _Mounted(_seeded_console_pool(), redis_client=redis, base_path=base_path)
    assert "hx-get=" in mounted.page("?window=6h").text
    redis._reachable = False  # pyright: ignore[reportPrivateUsage]  # Why: the test double owns this reachability switch.
    mounted.app.state.taskq_redis_health_cache.invalidate()

    tick = mounted.client.get(f"{base_path}/?window=6h&live=on", headers={"HX-Request": "true"})

    assert tick.status_code == 200
    assert tick.headers.get("hx-redirect") == f"{base_path}/?window=6h&live=on"
    assert len(mounted.pool.connections) == 1, "the mode hand-off needs no new snapshot"
    degraded = mounted.page("?window=6h&live=on").text
    assert '<meta http-equiv="refresh"' in degraded
    assert "hx-get=" not in degraded
    assert 'data-mode="polling-degraded"' in degraded


def test_polling_mode_refreshes_by_meta_until_the_operator_pauses() -> None:
    """Without Redis the page's transport is the meta refresh; pausing replaces
    it with a resume link and neither transport renders."""
    mounted = _Mounted(_seeded_console_pool())

    live = mounted.page("?live=on").text
    assert '<meta http-equiv="refresh"' in live
    assert "hx-get=" not in live
    assert "Pause live updates" in live

    paused = mounted.page("?live=off").text
    assert '<meta http-equiv="refresh"' not in paused
    assert "hx-get=" not in paused
    assert "Resume live updates" in paused
    assert "Live updates are paused" in paused
    assert 'role="status"' in paused


def test_realtime_mode_polls_until_the_operator_pauses_without_javascript() -> None:
    """In realtime mode the htmx poll is the only transport and pausing
    suppresses it server-side, so WCAG 2.2.2 pause/resume needs no script."""
    mounted = _Mounted(_seeded_console_pool(), redis_client=RedisProbe(reachable=True))

    live = mounted.page("?live=on").text
    assert 'hx-get="/?window=24h&amp;live=on"' in live
    assert 'hx-trigger="every 2000ms"' in live
    assert '<meta http-equiv="refresh"' not in live

    paused = mounted.page("?live=off").text
    assert "hx-get=" not in paused
    assert '<meta http-equiv="refresh"' not in paused
    assert "Resume live updates" in paused


def test_the_console_window_reaches_its_reads_and_marks_the_selector() -> None:
    """``?window=7d`` selects the same closed set the API accepts: the reads
    are handed that duration and the picker marks it as current."""
    mounted = _Mounted(_fleet_pool(summary=_summary_row()))

    html = mounted.page("?window=7d").text

    assert 'aria-current="page"' in html
    assert 'href="/?window=7d&amp;live=on"' in html
    windows = [
        args[0]
        for query, args in mounted.served_connection().fetchrow_calls
        if "AS current_failed" in query
    ]
    assert windows == [timedelta(days=7)]


@pytest.mark.parametrize(
    ("query", "detail"),
    [
        ("?window=99h", "unknown insights window"),
        ("?live=maybe", "invalid live value"),
        ("?vieW=24h", "unknown filter parameter"),
    ],
    ids=["unknown-window", "invalid-live", "undeclared-parameter"],
)
def test_the_console_refuses_undeclared_or_invalid_parameters(query: str, detail: str) -> None:
    """A mistyped selector is a clean 400, never a silent fallback to a page
    the URL does not describe."""
    mounted = _Mounted(_fleet_pool())

    response = mounted.page(query)

    assert response.status_code == 400, response.text[:400]
    assert detail in response.json()["detail"]
    assert not mounted.pool.connections, "a refused request never reads the fleet"


def test_pausing_shares_the_snapshot_the_api_serves() -> None:
    """``live`` is outside the memo key: pausing changes the rendered transport,
    never what was read, and the page and the API share one checkout."""
    mounted = _Mounted(_fleet_pool())

    assert mounted.page("?live=off").status_code == 200
    assert mounted.page("?live=on").status_code == 200
    assert mounted.fleet().status_code == 200

    assert len(mounted.pool.connections) == 1


# ── The memo through the router lifecycle ───────────────────────────────


def test_requests_within_the_ttl_share_one_checkout() -> None:
    """Two renders of the same fleet cost one six-read snapshot, and the second
    reports how stale it is rather than claiming to be fresh."""
    mounted = _Mounted(_fleet_pool())

    first = mounted.document()
    second = mounted.document()

    assert len(mounted.pool.connections) == 1, "the second render must reuse the memo"
    assert second["as_of"] == first["as_of"]
    assert second["cache_age_s"] >= first["cache_age_s"]
