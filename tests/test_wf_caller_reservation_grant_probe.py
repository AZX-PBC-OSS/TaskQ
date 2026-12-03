# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""A caller-stamped page-width reservation cannot widen a bounded run's live charge.

A parked source is promoted by the drain, which attaches a durable page-width
RESERVATION (``metadata.wf_emit_reservation``) and removes the park marker
atomically; the replay then enforces that the presented width does not exceed
the grant. Because ``jobs.metadata`` is caller-writable inside a caller-owned
transaction, the reservation is a claim rather than authority: ``_emit_page``'s
reserved arm still enforces the run's live charge against the stored or
declared bound under ``emit_admission_lock``, so a caller-stamped reservation
cannot admit a page that exceeds the run's declared ``max_in_flight`` bound.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows import EmitBackpressure
from taskq.workflows._emit import emit_batch
from tests._wf_fixtures import seed_flow, seed_join
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)
_BOUND = 2


async def _argued_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


async def test_a_caller_stamped_reservation_cannot_widen_the_declared_bound(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A page that does not fit the run's live charge must be refused twice:
    once on its own, and once after the caller's own transaction stamps the
    reservation key the engine alone is supposed to attach."""
    flow_id, source_id, worker, attempt, epoch = await _argued_source(wf_conn, wf_schema, wf_sql)
    # One live non-root row already charges the run, so a two-record page
    # against a declared whole-page bound of two does not fit (1 + 2 > 2).
    await seed_join(wf_conn, wf_schema, flow_id, deps=0)
    page = page_children([0, 1], flow_id)
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the caller owns its own connection on the pool's target; the pool is never acquired.
    try:
        async with caller.transaction():
            with pytest.raises(EmitBackpressure):
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=page,
                    cursor={"page": 0},
                    max_in_flight=_BOUND,
                    conn=caller,
                    claim_lease=_LEASE,
                )

        refused_after_grant = False
        async with caller.transaction():
            # The caller's own transaction grants itself a page width. No
            # drain attached this: the promotion only fits a waiter whose
            # width satisfies the run's live charge plus the page.
            await caller.execute(
                f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
                source_id,
                json.dumps({"wf_emit_reservation": {"version": 1, "width": _BOUND}}),
            )
            try:
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=page,
                    cursor={"page": 0},
                    max_in_flight=_BOUND,
                    conn=caller,
                    claim_lease=_LEASE,
                )
            except EmitBackpressure:
                refused_after_grant = True
    finally:
        await caller.close()

    committed = int(
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
    )
    assert refused_after_grant, (
        "a reservation the caller's own transaction wrote admitted a page the "
        f"run's live charge refuses at its declared bound of {_BOUND} records: "
        f"{committed} child row(s) committed"
    )
    assert committed == 0, "a refused page must write nothing"
