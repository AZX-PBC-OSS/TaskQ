"""Unit tests for connection-budget arithmetic (no PG required)."""

from pathlib import Path

import pytest

from taskq.settings import WorkerSettings
from taskq.worker.budget import compute_connection_budget

_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"


def _settings(**overrides: str) -> WorkerSettings:
    """Load WorkerSettings with the TASKQ_ prefix that load_from_dict expects."""
    base: dict[str, str] = {"TASKQ_PG_DSN": _DSN}
    base.update(overrides)
    return WorkerSettings.load_from_dict(base)


# ── compute_connection_budget arithmetic ───────────────────────────


def test_budget_default_sizing_five_pods() -> None:
    """example: 5 worker pods, 1 leader pod, max_concurrency=8."""
    s = _settings(
        TASKQ_DISPATCHER_POOL_SIZE="4",
        TASKQ_HEARTBEAT_POOL_SIZE="4",
        TASKQ_MAX_CONCURRENCY="8",
    )
    budget = compute_connection_budget(
        s,
        num_worker_pods=5,
        num_leader_pods=1,
        num_web_pods=4,
        web_pool_size=10,
        pgbouncer_compression_ratio=1.0,
    )

    assert budget.direct_per_worker_non_leader == 10  # 4+4+1+1
    assert budget.direct_per_worker_leader == 12  # 10+2 (leader-monitor + cron_conn)
    assert budget.total_direct == 52  # 4*10 + 1*12
    assert budget.pooled_per_worker == 12  # int(8*1.5)
    assert budget.total_pooled == 60  # 5*12
    assert budget.total_web == 40  # 4*10
    assert budget.total_pg == 152.0  # 52 + (60+40)/1.0
    assert budget.pgbouncer_recommended is True  # 152 > 80


def test_budget_with_pgbouncer() -> None:
    """With pgbouncer_compression_ratio=10.0, total_pg drops."""
    s = _settings(
        TASKQ_DISPATCHER_POOL_SIZE="4",
        TASKQ_HEARTBEAT_POOL_SIZE="4",
        TASKQ_MAX_CONCURRENCY="8",
    )
    budget = compute_connection_budget(
        s,
        num_worker_pods=5,
        num_leader_pods=1,
        num_web_pods=4,
        web_pool_size=10,
        pgbouncer_compression_ratio=10.0,
    )
    # total_direct=52, total_pooled=60, total_web=40
    # total_pg = 52 + (60+40)/10 = 52 + 10 = 62
    assert budget.total_pg == 62.0
    assert budget.pgbouncer_recommended is False  # 62 <= 80


# ── pgbouncer_recommended threshold ────────────────────────────────


def test_small_deployment_budget_values() -> None:
    """1 worker pod, 1 leader pod, max_concurrency=4."""
    s = _settings(TASKQ_MAX_CONCURRENCY="4")
    budget = compute_connection_budget(
        s,
        num_worker_pods=1,
        num_leader_pods=1,
        pgbouncer_compression_ratio=1.0,
    )
    assert budget.direct_per_worker_non_leader == 10
    assert budget.direct_per_worker_leader == 12
    assert budget.pooled_per_worker == 6  # int(4*1.5)
    # 1 worker, 1 leader: total_direct = 0*10 + 1*12 = 12
    assert budget.total_direct == 12
    assert budget.total_pooled == 6
    assert budget.total_web == 0
    assert budget.total_pg == 18.0  # 12 + 6
    assert budget.pgbouncer_recommended is False  # 17 <= 80


def test_leader_disabled_excludes_election_connections_from_budget() -> None:
    """A replica that cannot elect opens no leader lock, monitor, or cron
    connection, so the fleet sizing does not charge those roles to it."""
    settings = _settings(TASKQ_LEADER_ENABLED="false")

    budget = compute_connection_budget(settings, num_worker_pods=3, num_leader_pods=1)

    assert budget.direct_per_worker_non_leader == 9  # 4 dispatcher + 4 heartbeat + 1 notify
    assert budget.direct_per_worker_leader == 9
    assert budget.total_direct == 27
    assert budget.total_pooled == 36
    assert budget.total_pg == 63.0


# ── Leader pods capped ────────────────────────────────────────────────────


def test_leader_pods_capped_at_worker_pods() -> None:
    """num_leader_pods is capped at num_worker_pods."""
    s = _settings()
    budget = compute_connection_budget(
        s,
        num_worker_pods=2,
        num_leader_pods=5,  # capped to 2
    )
    assert budget.total_direct == 2 * 12  # all pods are leaders (capped)
    assert budget.total_pooled == 2 * 12


# ── Non-default pool sizes ────────────────────────────────────────────────


def test_custom_pool_sizes() -> None:
    """Custom dispatcher and heartbeat pool sizes change direct_per_worker."""
    s = _settings(
        TASKQ_DISPATCHER_POOL_SIZE="8",
        TASKQ_HEARTBEAT_POOL_SIZE="2",
    )
    budget = compute_connection_budget(s, num_worker_pods=1)
    assert budget.direct_per_worker_non_leader == 12  # 8+2+1+1
    assert budget.direct_per_worker_leader == 14


# ── Conditional per-slot transaction pool ─────────────────────────────────


def test_slot_pool_connections_add_to_the_direct_budget() -> None:
    """The conditional per-slot pool's connections count as direct.

    A worker that registered a LOOP-scope connection carries
    max_concurrency + 1 extra direct connections; the budget model must
    add exactly that, per worker, on both leader and non-leader pods -
    the arithmetic docs/guides/ops.md publishes its fleet formula from.
    """
    s = _settings(TASKQ_MAX_CONCURRENCY="8")
    without = compute_connection_budget(s, num_worker_pods=1, num_leader_pods=1)
    with_slot = compute_connection_budget(
        s,
        num_worker_pods=1,
        num_leader_pods=1,
        slot_pool_connections=9,  # 8 + 1 reserve
    )

    assert with_slot.direct_per_worker_non_leader == without.direct_per_worker_non_leader + 9
    assert with_slot.direct_per_worker_leader == without.direct_per_worker_leader + 9
    # 1 leader pod: total_direct = 1 * (12 + 9)
    assert with_slot.total_direct == 21
    # The pooled budget is untouched - the slot pool is direct-only.
    assert with_slot.pooled_per_worker == without.pooled_per_worker


# ── ConnectionBudget is frozen ────────────────────────────────────────────


def test_budget_is_frozen() -> None:
    """ConnectionBudget is a frozen dataclass."""
    s = _settings()
    budget = compute_connection_budget(s, num_worker_pods=1)
    with pytest.raises(AttributeError):
        budget.total_pg = 999  # type: ignore[misc]


# ── deployment.md's published budget table ────────────────────────────────


def test_deployment_guide_budget_table_matches_compute_connection_budget() -> None:
    """docs/guides/deployment.md publishes a connection-budget table and says
    its "worked profiles ... are computed by
    ``taskq.worker.budget.compute_connection_budget``". The table is
    hand-maintained prose, so it can drift from the function it cites; parse
    every row back out of the page and assert it against the function's real
    output at the shipped pool-size defaults, one leader, no web pods (the
    exact shape the table's caption declares).
    """
    doc = (Path(__file__).resolve().parent.parent / "docs" / "guides" / "deployment.md").read_text()
    section = doc.split("Connection-ceiling honesty", 1)
    assert len(section) == 2, "deployment.md lost the connection-budget table section"
    lines = section[1].splitlines()
    header = next(i for i, line in enumerate(lines) if "total_direct" in line)
    # The table ends at the first line that is not a row: the rows collected
    # here are exactly the documented profiles, never a later section's table.
    rows: list[str] = []
    for line in lines[header + 1 :]:
        if not line.startswith("|"):
            break
        if set(line) <= set("|- "):
            continue  # the |---| separator row
        rows.append(line)
    assert len(rows) == 3, f"expected 3 documented profiles, found {len(rows)}"
    for row in rows:
        cells = [c.strip().strip("`") for c in row.strip().strip("|").split("|")]
        _name, workers, max_conc, direct, pooled, total_pg, recommended = cells
        s = _settings(TASKQ_MAX_CONCURRENCY=max_conc)
        budget = compute_connection_budget(s, num_worker_pods=int(workers))
        assert budget.total_direct == int(direct), row
        assert budget.total_pooled == int(pooled), row
        assert budget.total_pg == float(total_pg), row
        assert budget.pgbouncer_recommended == (recommended == "True"), row
