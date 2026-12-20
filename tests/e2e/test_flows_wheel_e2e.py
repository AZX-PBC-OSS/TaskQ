"""Wheel packaging E2E for ``taskq[redis,flows]`` inside worker containers.

Two proofs against the single session worker image built from the wheel:

1. A default (non-flows) worker container runs a fresh interpreter where
   ``import taskq`` leaves ``taskq.workflows`` absent from ``sys.modules``,
   while the workflow package is present in the installed wheel.
2. A dedicated ``TASKQ_E2E_FLOWS=1`` worker container executes the compact
   workflow in :mod:`e2e.flows_app`: a source fans out through ``map_source``,
   the derived join feeds a typed summary, and the ``on_terminal`` hook writes
   its observable terminal effect into ``e2e_effects``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, cast

import pytest
import pytest_asyncio

from taskq.workflows import FlowRunner

from ._assertions import wait_for_effects
from .conftest import E2EWorker, running_worker
from .flows_app import (
    FLOW_NAME,
    EnrichedItem,
    FlowInput,
    FlowSummary,
    flows_app,
)

if TYPE_CHECKING:
    import asyncpg
    from testcontainers.core.network import Network

    from ._types import BuiltImage
    from .conftest import E2ESchema

pytestmark = [pytest.mark.e2e, pytest.mark.timeout(900)]

_LAZY_IMPORT_SCRIPT = """
import importlib.util
import json
import sys

import taskq

def _loaded_workflow_modules():
    return sorted(
        name
        for name in sys.modules
        if name == "taskq.workflows" or name.startswith("taskq.workflows.")
    )


loaded_after_taskq = _loaded_workflow_modules()
import e2e.worker_entry

loaded_after_worker_entry = _loaded_workflow_modules()
installed = importlib.util.find_spec("taskq.workflows") is not None
print(
    json.dumps(
        {
            "installed": installed,
            "after_taskq": loaded_after_taskq,
            "after_worker_entry": loaded_after_worker_entry,
        }
    )
)
"""


def _read_lazy_import_report(worker: E2EWorker) -> dict[str, object]:
    """Read the import report from a fresh process inside the worker container."""
    wrapped = worker.container.get_wrapped_container()
    exit_code, streams = cast(
        "tuple[int, tuple[bytes | None, bytes | None]]",
        wrapped.exec_run(
            ["python", "-c", _LAZY_IMPORT_SCRIPT],
            workdir="/app",
            demux=True,
        ),
    )
    stdout, stderr = streams
    if exit_code != 0:
        msg = f"lazy import check failed (exit {exit_code}): stdout={stdout!r} stderr={stderr!r}"
        raise RuntimeError(msg)
    if stdout is None:
        msg = "lazy import check produced no stdout"
        raise RuntimeError(msg)
    return json.loads(stdout.decode("utf-8"))


@pytest_asyncio.fixture
async def flows_worker(
    request: pytest.FixtureRequest,
    e2e_network: Network,
    e2e_schema: E2ESchema,
    e2e_pg_pool: asyncpg.Pool,
    e2e_worker_image: BuiltImage,
) -> AsyncIterator[E2EWorker]:
    """Dedicated worker container that imports and registers the workflow app."""
    async with running_worker(
        request,
        network=e2e_network,
        schema=e2e_schema,
        pg_pool=e2e_pg_pool,
        image=e2e_worker_image,
        alias=f"worker-flows-{e2e_schema.schema_name}",
        env={**e2e_schema.worker_env, "TASKQ_E2E_FLOWS": "1"},
        label="flows e2e worker",
    ) as worker:
        yield worker


async def test_default_worker_image_imports_taskq_without_workflows(
    e2e_disposable_worker: E2EWorker,
) -> None:
    """A fresh interpreter in a non-flows worker keeps taskq.workflows lazy."""
    report = await asyncio.to_thread(_read_lazy_import_report, e2e_disposable_worker)

    assert report["installed"] is True, report
    assert report["after_taskq"] == [], report
    assert report["after_worker_entry"] == [], report


async def test_flows_worker_executes_packaged_workflow_end_to_end(
    flows_worker: E2EWorker,
    e2e_pg_pool: asyncpg.Pool,
    e2e_schema: E2ESchema,
    run_id: str,
) -> None:
    """Source fan-out, join, typed summary, and on_terminal all run in the worker."""
    schema = e2e_schema.schema_name
    items = ["gamma", "alpha", "beta"]
    compiled = flows_app.get(FLOW_NAME)

    async with FlowRunner(compiled, e2e_pg_pool, schema) as runner:
        claim = await runner.create_flow(
            input=FlowInput(run_id=run_id, items=items),
            run_key=run_id,
        )
        flow_id = claim.flow_id
        effects = await wait_for_effects(
            e2e_pg_pool,
            schema,
            run_id,
            kind="flow-terminal",
            min_count=1,
            timeout=120.0,
        )
        summary = FlowSummary.model_validate(await runner.result(flow_id))

    expected = FlowSummary(
        run_id=run_id,
        items=[
            EnrichedItem(item="alpha", length=5),
            EnrichedItem(item="beta", length=4),
            EnrichedItem(item="gamma", length=5),
        ],
        total_length=14,
    )
    assert summary == expected

    root_status = await e2e_pg_pool.fetchval(
        f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root_status == "succeeded", root_status

    assert len(effects) == 1, [dict(effect) for effect in effects]
    detail = json.loads(effects[0]["detail"])
    assert detail == {
        "run_id": run_id,
        "flow_id": str(flow_id),
        "flow_name": FLOW_NAME,
        "outcome": "succeeded",
        "terminal_node_key": "summarize",
    }
