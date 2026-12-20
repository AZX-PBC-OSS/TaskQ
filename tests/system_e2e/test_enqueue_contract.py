"""Multi-process proof for HTTP and packaged-SQL enqueue composition.

One real worker subprocess serves a queue shared by two producers: a job
enqueued through the fail-closed ``taskq.web.enqueue`` HTTP router and a job
inserted through the packaged ``core_insert_v1.sql`` contract executed verbatim
against the migrated schema. Both jobs must execute on the worker subprocess
(proven by the effects ledger) and be readable through the fail-closed
``taskq.web.runs`` job lineage endpoint.

Full SQL/HTTP/auth/idempotency/4xx matrices stay in
``tests/test_enqueue_sql_contract.py`` and ``tests/test_web_enqueue.py``; this
module covers only the assembled multi-process composition.
"""

# ruff: noqa: S608  # Why: the schema identifier comes from the fixture-validated schema name and every value is $-bound.

from __future__ import annotations

from importlib.resources import files
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

from taskq import TaskQ
from taskq._ids import new_job_id
from taskq._json import dumps_jsonb_str
from taskq.settings import TaskQSettings
from taskq.testing.fixtures import ModulePgSchema
from taskq.web._token_auth import token_auth
from taskq.web.enqueue import create_router as create_enqueue_router
from taskq.web.runs import create_router as create_runs_router
from tests.system_e2e._harness import WorkerProc
from tests.system_e2e._run_review_contract_enqueue import (
    ENQUEUE_CONTRACT_ACTOR,
    ENQUEUE_CONTRACT_QUEUE,
    enqueue_contract_job,
)
from tests.system_e2e._run_review_contract_support import (
    ENQUEUE_WORKER_ENTRY,
    reap_workers,
    reset_contract_schema,
    spawn_contract_worker,
    wait_until,
)

pytestmark = [pytest.mark.system, pytest.mark.integration]

_ENQUEUE_TOKEN = "enqueue-contract-token"
_RUNS_TOKEN = "runs-contract-token"


@pytest_asyncio.fixture(autouse=True)
async def _clean_schema(pg_dsn: str, module_pg_schema: ModulePgSchema) -> Any:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await reset_contract_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    yield


def _render_core_insert(schema: str) -> str:
    raw = files("taskq.contracts").joinpath("core_insert_v1.sql").read_bytes().decode("utf-8")
    return raw.replace('"{schema}"', f'"{schema}"')


def _build_app(pool: asyncpg.Pool, schema: str, client: TaskQ) -> FastAPI:
    settings = TaskQSettings.load_from_dict(
        {
            "environment": "production",
            "schema_name": schema,
            "enqueue_token": _ENQUEUE_TOKEN,
        }
    )
    app = FastAPI()
    app.include_router(
        create_enqueue_router(
            client=client,
            actors=[enqueue_contract_job],
            settings=settings,
        ),
        prefix="/v1",
    )
    app.include_router(
        create_runs_router(
            pg_pool=pool,
            schema=schema,
            settings=settings,
            auth_dependency=token_auth(_RUNS_TOKEN, field_name="runs contract test token"),
        ),
        prefix="/v1",
    )
    return app


async def _actor_config_ready(conn: asyncpg.Connection, schema: str) -> bool:
    count = await conn.fetchval(
        f'SELECT count(*)::int FROM "{schema}".actor_config WHERE actor = $1',
        ENQUEUE_CONTRACT_ACTOR,
    )
    return int(count) == 1


async def _effects(conn: asyncpg.Connection, schema: str) -> list[asyncpg.Record]:
    return await conn.fetch(
        f'SELECT job_id, attempt, actor, kind FROM "{schema}".sys_effects ORDER BY kind'
    )


@pytest.mark.timeout(300)
async def test_http_and_packaged_sql_enqueues_execute_and_read_through_runs(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    sys_ledger: asyncpg.Connection,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    workers: list[WorkerProc] = []
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker = await spawn_contract_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "enqueue-contract",
                entry=ENQUEUE_WORKER_ENTRY,
                queues=ENQUEUE_CONTRACT_QUEUE,
                log_sink=tmp_path / "enqueue-contract.log",
            )
            workers.append(worker)
        await wait_until(
            "the worker boot sync wrote the enqueue contract actor config row",
            lambda: _actor_config_ready(conn, schema),
            workers=workers,
        )

        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            app = _build_app(module_pg_pool, schema, client)
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://enqueue-contract.test"
            ) as anon:
                unauth_post = await anon.post(
                    "/v1/jobs",
                    json={"actor": ENQUEUE_CONTRACT_ACTOR, "payload": {"channel": "http"}},
                )
                unauth_tree = await anon.get(f"/v1/jobs/{new_job_id()}/tree")
            assert unauth_post.status_code == 401
            assert unauth_tree.status_code == 401

            async with httpx.AsyncClient(
                transport=transport, base_url="http://enqueue-contract.test"
            ) as enqueue_client:
                response = await enqueue_client.post(
                    "/v1/jobs",
                    json={"actor": ENQUEUE_CONTRACT_ACTOR, "payload": {"channel": "http"}},
                    headers={"Authorization": f"Bearer {_ENQUEUE_TOKEN}"},
                )
            assert response.status_code == 201, response.text
            body = response.json()
            assert body["actor"] == ENQUEUE_CONTRACT_ACTOR
            assert body["queue"] == ENQUEUE_CONTRACT_QUEUE
            assert body["status"] == "pending"
            assert body["deduplicated"] is False
            http_job_id = UUID(body["job_id"])

            raw_row = await conn.fetchrow(
                _render_core_insert(schema),
                ENQUEUE_CONTRACT_ACTOR,
                dumps_jsonb_str({"channel": "sql"}),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            )
            assert raw_row is not None
            sql_job_id = UUID(str(raw_row["id"]))
            assert raw_row["actor"] == ENQUEUE_CONTRACT_ACTOR
            assert raw_row["queue"] == ENQUEUE_CONTRACT_QUEUE
            assert raw_row["status"] == "pending"

            async def _both_executed() -> bool:
                rows = await conn.fetch(
                    f'SELECT id, status::text AS status FROM "{schema}".jobs '
                    "WHERE id = ANY($1::uuid[])",
                    [http_job_id, sql_job_id],
                )
                effects = await _effects(conn, schema)
                return (
                    len(rows) == 2
                    and all(str(row["status"]) == "succeeded" for row in rows)
                    and len(effects) == 2
                )

            await wait_until(
                "both enqueued jobs executed and reached terminal status on the worker",
                _both_executed,
                workers=workers,
            )

            effect_map = {
                UUID(str(row["job_id"])): (
                    int(row["attempt"]),
                    str(row["actor"]),
                    str(row["kind"]),
                )
                for row in await _effects(conn, schema)
            }
            assert effect_map == {
                http_job_id: (1, ENQUEUE_CONTRACT_ACTOR, "http"),
                sql_job_id: (1, ENQUEUE_CONTRACT_ACTOR, "sql"),
            }

            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://enqueue-contract.test",
                headers={"Authorization": f"Bearer {_RUNS_TOKEN}"},
            ) as runs_client:
                for job_id in (http_job_id, sql_job_id):
                    tree_response = await runs_client.get(f"/v1/jobs/{job_id}/tree")
                    assert tree_response.status_code == 200, tree_response.text
                    tree_body = tree_response.json()
                    assert tree_body["requested_job_id"] == str(job_id)
                    assert tree_body["root_job_id"] == str(job_id)
                    assert tree_body["lineage_complete"] is True
                    assert tree_body["truncated"] is False
                    assert len(tree_body["nodes"]) == 1
                    node = tree_body["nodes"][0]
                    assert node["job_id"] == str(job_id)
                    assert node["actor"] == ENQUEUE_CONTRACT_ACTOR
                    assert node["queue"] == ENQUEUE_CONTRACT_QUEUE
                    assert node["status"] == "succeeded"
    finally:
        reap_workers(workers)
