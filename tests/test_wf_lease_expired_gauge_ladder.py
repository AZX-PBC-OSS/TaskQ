"""Ladder-aware zombie lease-expired gauge and matching runbook confirmation
SQL predicates across both cancel carriers.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from tests.test_rt_lease_expired_gauge_cancel_grace import (  # pyright: ignore[reportPrivateUsage]  # Why: reuses the gauge sampler's shared PG seeding and loop-driving harness.
    _drive_one_sample,
    _pg_ctx,
    _seed_running_job,
)

pytestmark = pytest.mark.integration

_RUNBOOKS = Path(__file__).resolve().parent.parent / "docs" / "guides" / "runbooks.md"


def _runbook_queries(schema: str) -> list[str]:
    """Extract the two confirmation SQL fences under ``## TaskQRunningLeaseExpired``."""
    text = _RUNBOOKS.read_text(encoding="utf-8")
    section = re.search(r"^## TaskQRunningLeaseExpired$.*?(?=^## )", text, re.DOTALL | re.MULTILINE)
    assert section is not None, "the TaskQRunningLeaseExpired runbook entry is missing"
    fences = re.findall(r"```sql[^\n]*\n(.*?)```", section.group(0), re.DOTALL)
    assert len(fences) >= 2, f"expected two confirmation SQL fences, found {len(fences)}"
    return [fence.replace("taskq.jobs", f'"{schema}".jobs') for fence in fences]


async def test_lease_expired_gauge_counts_cancel_marked_workflow_node_past_grace_ladder(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A cancel-marked workflow node inside the grace ladder is excluded from
    ``taskq_jobs_running_lease_expired``, while one past the full grace ladder
    falls back into the zombie count so leaderless windows cannot hide it."""
    schema = module_pg_schema.schema_name
    now = datetime.now(UTC)
    flow_id = new_uuid()

    # Inside the grace ladder (5s expired < cancel_grace + cleanup_grace + 60s).
    await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=new_uuid(),
        lock_expires_at=now - timedelta(seconds=5),
        cancel_phase=0,
        metadata={"flow_id": str(flow_id), "cancel_phase": 1},
        step_key="sweep.within_ladder",
        fairness_key=str(flow_id),
    )
    # Past the full grace ladder (1h expired >> cancel_grace + cleanup_grace + 60s).
    await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=new_uuid(),
        lock_expires_at=now - timedelta(hours=1),
        cancel_phase=0,
        metadata={"flow_id": str(flow_id), "cancel_phase": 1},
        step_key="sweep.past_ladder",
        fairness_key=str(flow_id),
    )

    expired_lease = await _drive_one_sample(_pg_ctx(clean_pg_conn, schema=schema))

    assert expired_lease == 1, (
        "the zombie gauge must exclude the within-ladder cancel-marked workflow node "
        "and count the past-ladder cancel-marked workflow node; "
        f"observed {expired_lease!r}, expected 1"
    )


async def test_runbook_lease_expired_queries_match_ladder_and_metadata_carrier(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both confirmation SQL queries in ``docs/guides/runbooks.md`` must match
    the ladder-aware gauge predicate across both cancel carriers."""
    schema = module_pg_schema.schema_name
    now = datetime.now(UTC)
    flow_id = new_uuid()

    within_id = await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=new_uuid(),
        lock_expires_at=now - timedelta(seconds=5),
        cancel_phase=0,
        metadata={"flow_id": str(flow_id), "cancel_phase": 1},
        step_key="sweep.within_ladder",
        fairness_key=str(flow_id),
    )
    past_id = await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=new_uuid(),
        lock_expires_at=now - timedelta(hours=1),
        cancel_phase=0,
        metadata={"flow_id": str(flow_id), "cancel_phase": 1},
        step_key="sweep.past_ladder",
        fairness_key=str(flow_id),
    )

    zombie_sql, waiting_sql = _runbook_queries(schema)[:2]
    zombie_ids = {row["id"] for row in await clean_pg_conn.fetch(zombie_sql)}
    waiting_ids = {row["id"] for row in await clean_pg_conn.fetch(waiting_sql)}

    assert zombie_ids == {past_id}, (
        "the runbook's zombie query must list only the past-ladder row and exclude "
        f"the within-ladder metadata-carrier node; got {zombie_ids!r}"
    )
    assert waiting_ids == {within_id}, (
        "the runbook's waiting-out query must list the within-ladder metadata-carrier "
        f"node and exclude the past-ladder row; got {waiting_ids!r}"
    )
