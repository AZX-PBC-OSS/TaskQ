"""The cancel/terminalisation degradation's SIGNAL surfaces.

Each signal surface a swallow-and-warn or bounded-wait site owes an operator,
driven through the real production function:

* ``test_run_cancel_knocks_only_the_rows_it_left_running`` — the guard for
  the run cancel's knock set (``f.to_state = 'running'``) and its counter:
  ``taskq.cancel.notify_sent`` counts the ``pg_notify`` calls fired (two per
  woken target: its fleet channel and its own), not treated rows.

The operator-record read's absorbed-cancellation signal is pinned in
``tests/test_wf_cancel_contract_pins.py``, beside the retry it reports on.
"""

# ruff: noqa: S608  # Why: the only SQL interpolation below is the fixture-validated schema identifier.

from typing import Any

import asyncpg
import pytest

from taskq.workflows.api import _runner_exit as exit_mod
from tests._wf_fixtures import seed_flow, seed_running_node


# ── 1. the knock set is the whole targeted row set, not the running rows ─
@pytest.mark.integration
async def test_run_cancel_knocks_only_the_rows_it_left_running(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_cancel_one_run``'s own contract: "the rows it left running are the
    wake-up set".

    ``CANCEL_NODES_SQL_TEMPLATE``'s RETURNING hands back EVERY row the
    statement touched — the ones it terminalised included — and the caller
    knocks every one of them, so a run with pending nodes spends a NOTIFY
    per pending node and ``taskq.cancel.notify_sent`` (documented as "the
    ``pg_notify`` calls fired for running-job cancel requests") counts them
    as delivered cancels. That counter is the only metric on the transport,
    so an inflated count is exactly what makes a lost knock undetectable.
    """
    import json

    flow_id = await seed_flow(wf_conn, wf_schema)
    running = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")
    pending = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="later")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'pending', locked_by_worker = NULL, "
        "lock_expires_at = NULL, attempt = 0 WHERE id = $1",
        pending,
    )

    knocks: list[dict[str, Any]] = []
    counted: list[int] = []

    async def _capture_notify(conn: object, sql: str, *params: object) -> None:
        _channels, payloads = params
        for payload in payloads:  # type: ignore[union-attr]  # Why: the caller's channel/payload pair, read as the producer passed it.
            knocks.append(json.loads(payload))

    monkeypatch.setattr(exit_mod, "fire_cancel_notify", _capture_notify)
    monkeypatch.setattr(
        exit_mod, "record_cancel_notify_sent", lambda schema, count=1: counted.append(count)
    )

    await exit_mod.cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=flow_id, reason="probe")

    knocked = {knock["job_id"] for knock in knocks}
    assert knocked == {str(running)}, (
        "the cancel knocked rows it had already terminalised: "
        f"{sorted(knocked)} (running row is {running}, terminalised row is {pending}); "
        f"worker_ids knocked = {sorted({knock['worker_id'] for knock in knocks})}"
    )
    assert counted == [2], (
        "taskq.cancel.notify_sent counted something other than the two pg_notify "
        f"calls one woken target fires (fleet + worker): {counted}"
    )
