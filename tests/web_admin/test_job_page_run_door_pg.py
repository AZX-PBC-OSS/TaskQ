# ruff: noqa: S608  # Why: every schema interpolation is the fixture-validated per-module identifier; every caller value is $N-bound.
"""The job page's run door and the generic cancel/retry verbs, over the REAL backend.

``tests/web_admin/test_attack_cancel_refusal_truth.py`` pins the page's panel and
the route's ``409`` against a *stub* backend that raises the refusal, so nothing
there exercises the production path the operator actually drives: the page's
classification reading the real row, the route's pre-checks, the real
``cancel_request``/``retry_job`` statement deciding, and the audit trail staying
empty because nothing was written.

That is the whole claim the partition makes about the operator surface — the page
decides before rendering, the backend decides at write time, and the two must agree
for both shapes that look alike: a workflow node (refused, re-armed as a run's
node) and a vanilla job whose free-form metadata happens to carry a ``flow_id``
(cancelled/retried as usual).
"""

from __future__ import annotations

import json
import uuid as uuid_mod
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

import asyncpg
import httpx
import pytest
import pytest_asyncio

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2")
from fastapi import FastAPI

from taskq._ids import new_uuid
from taskq.web.admin import create_router, setup_admin_state

if TYPE_CHECKING:
    from taskq.testing.fixtures import JobsApp, ModulePgSchema
else:
    JobsApp = ModulePgSchema = object

pytestmark = pytest.mark.integration

_NODE_FLOW_ID = "0199f19a-7c10-7000-8000-0000000000c1"


async def _seed_job_row(
    pg_dsn: str,
    schema: str,
    *,
    step_key: str | None,
    metadata: dict[str, Any],
    fairness_key: str | None,
    status: str = "pending",
) -> str:
    """One job row the run-door page can render (pending unless stated)."""
    job_id = str(new_uuid())
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
            "metadata, fairness_key) "
            "VALUES ($1, 'run_door_actor', 'default', '{}'::jsonb, 'pending', 3, "
            "'transient', $2, $3::jsonb, $4)",
            uuid_mod.UUID(job_id),
            step_key,
            json.dumps(metadata),
            fairness_key,
        )
        if status != "pending":
            await conn.execute(
                f'UPDATE "{schema}".jobs SET status = $2, finished_at = clock_timestamp() '
                "WHERE id = $1",
                uuid_mod.UUID(job_id),
                status,
            )
    finally:
        await conn.close()
    return job_id


async def _row_status(pg_dsn: str, schema: str, job_id: str) -> str:
    conn = await asyncpg.connect(pg_dsn)
    try:
        status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
            uuid_mod.UUID(job_id),
        )
    finally:
        await conn.close()
    assert isinstance(status, str)
    return status


@pytest_asyncio.fixture
async def real_backend_app(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> AsyncIterator[tuple[httpx.AsyncClient, str]]:
    """The admin app on the real pool with the REAL ``PostgresBackend``."""
    deps, backend = clean_jobs_app
    schema = module_pg_schema.schema_name

    bundle = create_router(deps.worker_pool, schema=schema, backend=backend)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)  # type: ignore[arg-type]  # Why: ASGITransport takes the ASGI app; FastAPI satisfies it, pyright's protocol view disagrees.
    client = httpx.AsyncClient(transport=transport, base_url="http://rundoor.local")
    try:
        yield client, module_pg_schema.pg_dsn
    finally:
        await client.aclose()


async def _csrf(client: httpx.AsyncClient) -> str:
    await client.get("/queues")
    token = client.cookies.get("taskq_csrf_token")
    assert token is not None, "the admin app must set the CSRF cookie on a GET"
    return token


async def test_a_workflow_node_page_hides_the_form_and_the_real_post_is_a_409(
    real_backend_app: tuple[httpx.AsyncClient, str],
    module_pg_schema: ModulePgSchema,
) -> None:
    """A node's page offers the run door; its generic POST is refused, unrecorded."""
    client, pg_dsn = real_backend_app
    schema = module_pg_schema.schema_name
    node = await _seed_job_row(
        pg_dsn,
        schema,
        step_key="source",
        metadata={"flow_id": _NODE_FLOW_ID},
        fairness_key=_NODE_FLOW_ID,
    )

    page = await client.get(f"/jobs/{node}")
    assert page.status_code == 200
    assert f"/workflows/{_NODE_FLOW_ID}" in page.text, (
        "the node's page must link to the run that owns it"
    )
    assert f"/jobs/{node}/cancel" not in page.text, (
        "the page must not render the generic cancel form for a workflow node"
    )

    token = await _csrf(client)
    response = await client.post(f"/jobs/{node}/cancel", data={"csrf_token": token})
    assert response.status_code == 409, (
        f"the real backend's refusal must arrive as a conflict, got {response.status_code}"
    )
    assert _NODE_FLOW_ID in response.text, (
        f"the refusal must name the run to cancel: {response.text!r}"
    )

    conn = await asyncpg.connect(pg_dsn)
    try:
        audit_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".admin_audit WHERE target_id = $1',
            node,
        )
        row = await conn.fetchrow(
            f'SELECT status::text AS status, cancel_phase FROM "{schema}".jobs WHERE id = $1',
            uuid_mod.UUID(node),
        )
        events = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
            uuid_mod.UUID(node),
        )
    finally:
        await conn.close()
    assert audit_rows == 0, "a REFUSED cancel must not record an admin_audit row"
    assert row is not None and row["status"] == "pending" and row["cancel_phase"] == 0
    assert events == 0, "a REFUSED cancel must write no cancel event"


async def test_a_flow_root_page_names_the_run_it_owns_without_a_metadata_link(
    real_backend_app: tuple[httpx.AsyncClient, str],
    module_pg_schema: ModulePgSchema,
) -> None:
    """The ``__flow__`` root names itself when its metadata carries no flow link.

    ``metadata.flow_id`` is the page's run id wherever it exists; the root is the
    one row that may not carry one, and the run it owns is itself. The fallback has
    to produce a run the operator can actually open — an empty or absent id would
    render a link to ``/workflows/`` and hand the operator a dead end for the very
    row whose cancellation starts the run.
    """
    client, pg_dsn = real_backend_app
    schema = module_pg_schema.schema_name
    root = await _seed_job_row(pg_dsn, schema, step_key="__flow__", metadata={}, fairness_key=None)

    page = await client.get(f"/jobs/{root}")
    assert page.status_code == 200
    assert f"/workflows/{root}" in page.text, (
        "a root row with no metadata link is its own run: the page must link to it"
    )
    assert f"taskq flows cancel {root}" in page.text
    assert f"/jobs/{root}/cancel" not in page.text, (
        "the page must not render the generic cancel form for a flow root"
    )


async def test_a_vanilla_job_with_a_coincidental_flow_link_keeps_its_cancel_form_and_is_cancelled(
    real_backend_app: tuple[httpx.AsyncClient, str],
    module_pg_schema: ModulePgSchema,
) -> None:
    """The page and the write must agree on the other side of the partition too.

    A vanilla job whose free-form metadata happens to carry a ``flow_id`` is *not*
    a workflow row, so the page must keep the cancel form and the POST must apply.
    A page that hid the form here would make a matching pair of surfaces disagree in
    the direction that silently denies an operator a working verb.
    """
    client, pg_dsn = real_backend_app
    schema = module_pg_schema.schema_name
    job = await _seed_job_row(
        pg_dsn,
        schema,
        step_key=None,
        metadata={"flow_id": "user-cohort-1"},
        fairness_key="user-cohort-1",
    )

    page = await client.get(f"/jobs/{job}")
    assert page.status_code == 200
    assert f"/jobs/{job}/cancel" in page.text, (
        "a vanilla job carrying a coincidental metadata.flow_id must keep its generic "
        "cancel form: the backend cancels it"
    )
    assert "taskq flows cancel" not in page.text, (
        "a vanilla job must not be offered the workflow run door"
    )

    token = await _csrf(client)
    response = await client.post(f"/jobs/{job}/cancel", data={"csrf_token": token})
    assert response.status_code == 303, (
        f"the backend accepts a vanilla cancel; the route must land it, got {response.status_code}"
    )

    conn = await asyncpg.connect(pg_dsn)
    try:
        status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
            uuid_mod.UUID(job),
        )
        audit_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".admin_audit WHERE target_id = $1',
            job,
        )
    finally:
        await conn.close()
    assert status == "cancelled"
    assert audit_rows == 1, "an APPLIED cancel must record the admin_audit row"


async def test_a_row_that_becomes_a_workflow_node_after_the_get_is_refused_at_write_time(
    real_backend_app: tuple[httpx.AsyncClient, str],
    module_pg_schema: ModulePgSchema,
) -> None:
    """The write-time classification wins when the page's hint goes stale.

    The page's ``workflow_cancel_required`` is a snapshot of the row at GET time;
    the backend decides again, under its own row lock, at POST time. A row that
    gains a step key and a run link in between is exactly the window where a page
    that offered the form can no longer be trusted, and the surface must answer the
    conflict rather than a plausible success: a 303 back to the job page would read
    as "the cancel landed" for a cancel that never happened.
    """
    client, pg_dsn = real_backend_app
    schema = module_pg_schema.schema_name
    job = await _seed_job_row(pg_dsn, schema, step_key=None, metadata={}, fairness_key=None)

    page = await client.get(f"/jobs/{job}")
    assert page.status_code == 200
    assert f"/jobs/{job}/cancel" in page.text, (
        "precondition: the row is a vanilla job when the page is rendered"
    )

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{schema}".jobs SET step_key = $2, metadata = $3::jsonb, '
            "fairness_key = $4 WHERE id = $1",
            uuid_mod.UUID(job),
            "source",
            json.dumps({"flow_id": _NODE_FLOW_ID}),
            _NODE_FLOW_ID,
        )
    finally:
        await conn.close()

    token = await _csrf(client)
    response = await client.post(f"/jobs/{job}/cancel", data={"csrf_token": token})
    assert response.status_code == 409, (
        "the row became a workflow node between GET and POST: the backend refuses, so "
        f"the route must report the conflict, got {response.status_code}"
    )
    assert _NODE_FLOW_ID in response.text, (
        f"the refusal must name the run to cancel: {response.text!r}"
    )

    conn = await asyncpg.connect(pg_dsn)
    try:
        audit_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".admin_audit WHERE target_id = $1',
            job,
        )
        status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
            uuid_mod.UUID(job),
        )
    finally:
        await conn.close()
    assert status == "pending", "the refused write must leave the row alone"
    assert audit_rows == 0, "a REFUSED cancel must not record an admin_audit row"


async def test_prefixed_admin_mount_includes_base_path_in_run_door_post_snippet(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """When the admin router is mounted under a prefix (e.g. ``/admin``), the
    run-door panel's copy-paste ``POST`` instruction must include ``base_path``,
    matching the adjacent workflow link and the router's actual mount."""
    deps, backend = clean_jobs_app
    schema = module_pg_schema.schema_name
    node = await _seed_job_row(
        module_pg_schema.pg_dsn,
        schema,
        step_key="source",
        metadata={"flow_id": _NODE_FLOW_ID},
        fairness_key=_NODE_FLOW_ID,
    )

    bundle = create_router(deps.worker_pool, schema=schema, base_path="/admin", backend=backend)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)  # type: ignore[arg-type]  # Why: ASGITransport takes the ASGI app; FastAPI satisfies it, pyright's protocol view disagrees.
    async with httpx.AsyncClient(transport=transport, base_url="http://rundoor.local") as client:
        page = await client.get(f"/admin/jobs/{node}")

    assert page.status_code == 200
    assert f'href="/admin/workflows/{_NODE_FLOW_ID}"' in page.text
    assert f"POST /admin/api/runs/{_NODE_FLOW_ID}/cancel" in page.text, (
        "the run-door POST snippet omitted the admin base_path prefix: "
        f"expected 'POST /admin/api/runs/{_NODE_FLOW_ID}/cancel'"
    )


async def test_a_terminal_workflow_node_page_hides_the_retry_form_and_the_real_post_is_a_409(
    real_backend_app: tuple[httpx.AsyncClient, str],
    module_pg_schema: ModulePgSchema,
) -> None:
    """A node's retry is the run's to do; the generic POST is refused, unrecorded."""
    client, pg_dsn = real_backend_app
    schema = module_pg_schema.schema_name
    node = await _seed_job_row(
        pg_dsn,
        schema,
        step_key="source",
        metadata={"flow_id": _NODE_FLOW_ID},
        fairness_key=_NODE_FLOW_ID,
        status="failed",
    )

    page = await client.get(f"/jobs/{node}")
    assert page.status_code == 200
    assert f"/jobs/{node}/retry" not in page.text, (
        "the page must not render the generic retry form for a workflow node"
    )
    assert f"taskq flows retry {_NODE_FLOW_ID} source" in page.text, (
        "the node's page must name the verb that re-arms it"
    )
    assert f"/workflows/{_NODE_FLOW_ID}" in page.text

    token = await _csrf(client)
    response = await client.post(f"/jobs/{node}/retry", data={"csrf_token": token})
    assert response.status_code == 409, (
        f"the real backend's refusal must arrive as a conflict, got {response.status_code}"
    )
    assert _NODE_FLOW_ID in response.text, (
        f"the refusal must name the run that owns the node: {response.text!r}"
    )

    conn = await asyncpg.connect(pg_dsn)
    try:
        audit_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".admin_audit WHERE target_id = $1',
            node,
        )
        status = await conn.fetchval(
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
            uuid_mod.UUID(node),
        )
        events = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
            uuid_mod.UUID(node),
        )
    finally:
        await conn.close()
    assert status == "failed", "a REFUSED retry must leave the node alone"
    assert audit_rows == 0, "a REFUSED retry must not record an admin_audit row"
    assert events == 0, "a REFUSED retry must write no job_events row"


async def test_a_failed_flow_root_page_offers_a_new_run_instead_of_a_retry_form(
    real_backend_app: tuple[httpx.AsyncClient, str],
    module_pg_schema: ModulePgSchema,
) -> None:
    """The root has no node retry: the page says a new run is the route."""
    client, pg_dsn = real_backend_app
    schema = module_pg_schema.schema_name
    root = await _seed_job_row(
        pg_dsn, schema, step_key="__flow__", metadata={}, fairness_key=None, status="failed"
    )

    page = await client.get(f"/jobs/{root}")
    assert page.status_code == 200
    assert f"/jobs/{root}/retry" not in page.text, (
        "the page must not render the generic retry form for a flow root"
    )
    assert "start a new run" in page.text, (
        "the root's page must say the root is not a retryable node"
    )
    assert f"/workflows/{root}" in page.text, "a root with no metadata link is its own run"

    token = await _csrf(client)
    response = await client.post(f"/jobs/{root}/retry", data={"csrf_token": token})
    assert response.status_code == 409
    assert str(root) in response.text
    assert await _row_status(pg_dsn, schema, root) == "failed", (
        "a REFUSED root retry must leave the root terminal"
    )


@pytest.mark.parametrize(
    ("job_status", "verb", "cli_guidance"),
    [
        pytest.param(
            "pending",
            "cancel",
            f"taskq flows cancel {_NODE_FLOW_ID}",
            id="cancel",
        ),
        pytest.param(
            "failed",
            "retry",
            f"taskq flows retry {_NODE_FLOW_ID} source",
            id="retry",
        ),
    ],
)
async def test_a_disabled_workflow_surface_keeps_the_real_generic_mutation_refusals(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    job_status: str,
    verb: str,
    cli_guidance: str,
) -> None:
    """Removing the run pages never makes a workflow row a generic job.

    The disabled page keeps the truthful CLI remedy without dead links, and a
    direct generic POST still meets the real backend's refusal without a write.
    """
    deps, backend = clean_jobs_app
    schema = module_pg_schema.schema_name
    node = await _seed_job_row(
        module_pg_schema.pg_dsn,
        schema,
        step_key="source",
        metadata={"flow_id": _NODE_FLOW_ID},
        fairness_key=_NODE_FLOW_ID,
        status=job_status,
    )
    bundle = create_router(deps.worker_pool, schema=schema, backend=backend, enable_workflows=False)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)  # type: ignore[arg-type]  # Why: ASGI app; see the sibling fixture's note.
    async with httpx.AsyncClient(transport=transport, base_url="http://rundoor.local") as client:
        page = await client.get(f"/jobs/{node}")
        token = await _csrf(client)
        response = await client.post(f"/jobs/{node}/{verb}", data={"csrf_token": token})

    assert page.status_code == 200
    assert cli_guidance in page.text
    assert "/workflows/" not in page.text
    assert "/api/runs/" not in page.text
    assert f"/jobs/{node}/{verb}" not in page.text
    assert response.status_code == 409

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        row = await conn.fetchrow(
            f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',
            uuid_mod.UUID(node),
        )
        audit_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".admin_audit WHERE target_id = $1',
            node,
        )
        events = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1',
            uuid_mod.UUID(node),
        )
    finally:
        await conn.close()
    assert row is not None and row["status"] == job_status
    assert audit_rows == 0
    assert events == 0


async def test_a_vanilla_terminal_job_keeps_its_retry_form_and_is_re_pended(
    real_backend_app: tuple[httpx.AsyncClient, str],
    module_pg_schema: ModulePgSchema,
) -> None:
    """The generic job whose metadata happens to carry a flow_id is still generic."""
    client, pg_dsn = real_backend_app
    schema = module_pg_schema.schema_name
    job = await _seed_job_row(
        pg_dsn,
        schema,
        step_key=None,
        metadata={"flow_id": "user-cohort-1"},
        fairness_key="user-cohort-1",
        status="failed",
    )

    page = await client.get(f"/jobs/{job}")
    assert page.status_code == 200
    assert f"/jobs/{job}/retry" in page.text, (
        "a vanilla job carrying a coincidental metadata.flow_id must keep its retry form"
    )
    assert "taskq flows retry" not in page.text

    token = await _csrf(client)
    response = await client.post(f"/jobs/{job}/retry", data={"csrf_token": token})
    assert response.status_code == 303, (
        f"the backend accepts a vanilla retry; the route must land it, got {response.status_code}"
    )
    assert await _row_status(pg_dsn, schema, job) == "pending"
    conn = await asyncpg.connect(pg_dsn)
    try:
        audit_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".admin_audit WHERE target_id = $1', job
        )
    finally:
        await conn.close()
    assert audit_rows == 1, "an APPLIED retry must record the admin_audit row"
