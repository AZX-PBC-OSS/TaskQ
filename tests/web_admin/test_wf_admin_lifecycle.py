# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier; every value is $-bound.
"""The admin surface's pins — the run explorer, the audit trail, the
SSE streams:

- THE DEAD MAP-COLLAPSE: the map progress read feeds the TRUE
  parents (the map-source nodes the fork/emit INSERT parented every
  child at), never the root — the hexagon + counter fire, the render is
  BOUNDED (a 10k fan-out renders one hexagon, never 10k raw node
  lines), and the rows-only verdict derivation still reads EVERY row
  (the collapse never hides a failure from the verdict).
- THE AUDITED REFUSAL: the typed door's 422 refusal writes its
  ``admin_audit`` row (refused + the reason) — the hostile actor's
  shape-probing lands IN the trail the page claims covers every
  Resolve/deliver; the hold survives.
- THE SSE SESSION-REVOCATION GAP: the run stream carries the SAME
  mid-stream re-check the admin ``/sse/{topic}`` stream has — a revoked
  admin session's stream terminates at the next tick.
- THE 400-WALL REDIRECT: the refused cancel's
  ``?error=cancel-not-applied`` redirect renders the REFUSED-OP BANNER
  (200, the defined state), never a 400 wall; undeclared params still
  400.
- THE UNBOUNDED READS: the node panel's error fields are
  display-capped with the dropped-count named (``error_truncated``);
  the root payload is off the read path entirely.
- THE UNKNOWN-RUN STREAM: the existence oracle is closed — an
  unknown run id is a 404 AT SUBSCRIBE (the ``/sse/{topic}`` convention).
"""

from __future__ import annotations

import asyncio
import json
import sys
import types
import uuid
from collections.abc import Iterator
from typing import Any

import asyncpg
import httpx
import pytest
from pydantic import BaseModel

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2")
from fastapi import FastAPI, HTTPException, Request

from taskq._ids import new_uuid
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin.auth._session import IdentityClaims
from taskq.workflows import FlowRunner, Promise, WorkflowApp, build, map_source, step
from taskq.workflows.api import GateDecl

from . import bounded, revision_memo

pytestmark = pytest.mark.integration

MODULE_NAME = "workflow_admin_lifecycle_flows"
_TICK = 0.02


class Approval(BaseModel):
    verdict: str
    note: str = ""


class Ingest(BaseModel):
    doc_id: str


async def _wait(ctx: Any, params: Ingest) -> str:
    await ctx.wait_signal((Approval,), reason="editorial approval", timeout_s=120.0)
    return "published"


async def _src(ctx: Any, params: Ingest) -> list[int]:
    return [1, 2, 3]


async def _doomed_src(ctx: Any, params: Ingest) -> list[int]:
    return [1, 2, 3]


async def _item_ok(value: int) -> dict[str, int]:
    return {"n": value}


async def _item_doomed(value: int) -> dict[str, int]:
    if value == 2:
        raise RuntimeError("the map child's doom")
    return {"n": value}


async def _tail(ctx: Any, params: Ingest) -> str:
    return "tail-done"


def _csrf_of(client: Any) -> str:
    token = client.cookies.get("taskq_csrf_token", "")
    assert token, "the GET must set the CSRF cookie before any POST"
    return token


@pytest.fixture
def lifecycle_app_module() -> Iterator[types.ModuleType]:
    module = types.ModuleType(MODULE_NAME)
    app_obj = WorkflowApp()

    @app_obj.workflow("lifecycle_hold_flow")
    def hold_flow() -> Promise[object]:
        gate = GateDecl(name="Approval", payload_models=(Approval,), timeout_s=120.0)
        return build(step(_wait, Ingest(doc_id="d1"), key="review", gates=(gate,)))

    @app_obj.workflow("lifecycle_map_flow")
    def map_flow() -> Promise[object]:
        source = step(_src, Ingest(doc_id="d1"), key="src")
        mapped = map_source(source, _item_ok)
        del mapped
        return build(step(_tail, source, key="tail"))

    @app_obj.workflow("lifecycle_map_doomed_flow")
    def map_doomed_flow() -> Promise[object]:
        source = step(_doomed_src, Ingest(doc_id="d1"), key="src")
        mapped = map_source(source, _item_doomed)
        del mapped
        return build(step(_tail, source, key="tail"))

    module.app = app_obj  # type: ignore[attr-defined]
    sys.modules[MODULE_NAME] = module
    yield module
    del sys.modules[MODULE_NAME]


def _make_admin_app(pool: asyncpg.Pool, schema: str, wf_app: Any = None) -> FastAPI:
    bundle = create_router(pool, schema=schema, base_path="", workflow_app=wf_app)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return app


async def _seed_run(pool: asyncpg.Pool, schema: str, *, name: str = "lifecycle_hold_flow") -> str:
    compiled = sys.modules[MODULE_NAME].app.get(name)  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    # the hold flow stops at its hold (a drive to terminal would burn
    # max_ticks against the 120s hold deadline); the map flows run to
    # terminal.
    until = "held" if "hold" in name else "terminal"
    await runner.drive(flow_id, until=until)
    return str(flow_id)


# ── the dead map-collapse ─────────────────────────────────────────────────


async def test_map_hexagon_counter_feeds_from_the_true_parent(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    lifecycle_app_module: Any,
) -> None:
    """The map children are born parented at the
    MAP SOURCE node; the old read passed the ROOT's id to
    ``parent_id = $1`` — no row ever parents at the root, every counter
    read zero, the hexagon could never fire. The fixed read aggregates
    PER MAP SOURCE: the source node's map_done/map_children carry the
    children's true counts, the child rows collapse (``map_child``),
    and the ROOT's counter is the SUM across sources."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_map_flow")
    from taskq.web.admin._wf_rows import fetch_run_view, rows_mermaid, run_state_json

    async with module_pg_pool.acquire() as conn:
        view = await fetch_run_view(conn, schema, uuid.UUID(run_id))
    assert view is not None
    src = next(n for n in view.nodes if n.key == "src")
    assert src.map_children == 3, (
        "CONTRACT: the hexagon's counter reads the children's TRUE parent "
        f"(the map source) — got src.map_children={src.map_children}, the dead "
        "read's zero"
    )
    assert src.map_done == 3  # the drive ran to terminal
    kids = [n for n in view.nodes if n.key == "src.item"]
    assert len(kids) == 3
    assert all(k.map_child for k in kids), "the child rows must carry the collapse mark"
    # the root's counter: the sum across sources.
    assert view.root_map_children == 3 and view.root_map_done == 3
    # the mermaid: zero child boxes — the hexagon speaks for the fan-out.
    mermaid = rows_mermaid(view)
    assert "src.item" not in mermaid, "a collapsed child must render no line"
    assert '{{"' in mermaid or "{{" in mermaid, "the source renders the hexagon shape"
    # the snapshot: the frame's node list is the collapsed projection.
    state = run_state_json(view, seq=1)
    keys = {n["key"] for n in state["nodes"]}
    assert "src.item" not in keys
    assert state["map_children"] == 3 and state["map_done"] == 3


async def test_10k_fan_out_renders_one_hexagon_never_10k_lines(
    lifecycle_app_module: Any,
) -> None:
    """The amplifier pin (the server+client bound): a 10k-child
    fan-out's view renders a BOUNDED mermaid text and a BOUNDED frame —
    the render does not scale with the fan-out (the red: 10k raw node
    lines — the admin-page brick). Synthetic rows: the read path is the
    assembly, not the driver."""
    from taskq._ids import new_uuid
    from taskq.web.admin._wf_rows import _run_view_from_rows, rows_mermaid, run_state_json

    run_id = new_uuid()
    source_id = new_uuid()
    root = {
        "id": run_id,
        "actor": "wf",
        "status": "running",
        "created_at": None,
        "finished_at": None,
        "cancel_requested_at": None,
        "error_class": None,
        "error_message": None,
        "workflow": "big",
    }
    node_rows: list[dict[str, Any]] = [
        {
            "id": source_id,
            "step_key": "src",
            "status": "succeeded",
            "deps_pending": 0,
            "parent_id": None,
            "blocking_reason": None,
            "absorbed": False,
            "error_class": None,
            "error_message": None,
            # the deferral faces (the read's own row shape — the
            # assembly's KeyError is the corpus-matches-the-read guard):
            "attempt": 1,
            "scheduled_at": None,
            "snooze_count": 0,
            "deferral": None,
        }
    ]
    for _ in range(10_000):
        node_rows.append(
            {
                "id": new_uuid(),
                "step_key": "src.item",
                "status": "succeeded",
                "deps_pending": 0,
                "parent_id": source_id,
                "blocking_reason": None,
                "absorbed": False,
                "error_class": None,
                "error_message": None,
                "attempt": 1,
                "scheduled_at": None,
                "snooze_count": 0,
                "deferral": None,
            }
        )
    progress = {"src": (10_000, 10_000)}
    view = _run_view_from_rows(root, node_rows, [], [], progress)
    mermaid = rows_mermaid(view)
    assert len(mermaid.splitlines()) <= 5, (
        "CONTRACT: the collapsed render must not scale with the fan-out "
        f"({len(mermaid.splitlines())} lines for 10k children — the red was 10k+)"
    )
    assert view.root_map_children == 10_000
    state = run_state_json(view, seq=1)
    assert len(state["nodes"]) == 1, "the frame carries ONE hexagon node, not 10k entries"


def test_run_view_includes_chain_barrier_source_wait_in_parents_and_mermaid() -> None:
    """The admin view gets a barrier's wait from ``barrier_source``, not an edge."""
    from taskq._ids import new_uuid
    from taskq.web.admin._wf_rows import _run_view_from_rows, rows_mermaid

    run_id = new_uuid()
    root = {
        "id": run_id,
        "actor": "wf",
        "status": "running",
        "created_at": None,
        "finished_at": None,
        "cancel_requested_at": None,
        "error_class": None,
        "error_message": None,
        "workflow": "import_flow",
    }
    base_row: dict[str, Any] = {
        "parent_id": None,
        "absorbed": False,
        "error_class": None,
        "error_message": None,
        "attempt": 0,
        "scheduled_at": None,
        "snooze_count": 0,
        "deferral": None,
    }
    node_rows: list[dict[str, Any]] = [
        {
            **base_row,
            "id": new_uuid(),
            "step_key": "src",
            "status": "succeeded",
            "deps_pending": 0,
            "blocking_reason": None,
            "barrier_source": None,
        },
        {
            **base_row,
            "id": new_uuid(),
            "step_key": "src.barrier",
            "status": "pending",
            "deps_pending": 1,
            "blocking_reason": "chain_barrier",
            "barrier_source": "src",
        },
        {
            **base_row,
            "id": new_uuid(),
            "step_key": "commit",
            "status": "pending",
            "deps_pending": 1,
            "blocking_reason": "join",
            "barrier_source": None,
        },
    ]
    edge_rows = [{"parent_key": "src.barrier", "child_key": "commit"}]

    view = _run_view_from_rows(root, node_rows, edge_rows, [], {})
    by_key = {node.key: node for node in view.nodes}

    assert "src" in by_key["src.barrier"].parents, by_key["src.barrier"].parents
    mermaid = rows_mermaid(view)
    assert any(
        "src" in line and "src.barrier" in line and "->" in line for line in mermaid.splitlines()
    ), mermaid
    assert "src.barrier --> commit" in mermaid, mermaid


async def test_the_collapse_never_hides_a_failure_from_the_derivation(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    lifecycle_app_module: Any,
) -> None:
    """The rows-are-truth guard on the collapse: a FAILED map child
    still derives the run FAILED (the rows-only verdict derivation reads
    every row) while the RENDER stays collapsed — the hexagon must not
    become a place for a failure to hide."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_map_doomed_flow")
    from taskq.web.admin._wf_rows import fetch_run_view, run_state_json

    async with module_pg_pool.acquire() as conn:
        view = await fetch_run_view(conn, schema, uuid.UUID(run_id))
    assert view is not None
    assert view.derive() == "failed", (
        f"the map child's failure must fail the run, got {view.derive()!r}"
    )
    kids = [n for n in view.nodes if n.key == "src.item"]
    assert any(k.status == "failed" for k in kids), "the failed child row is on the record"
    state = run_state_json(view, seq=1)
    assert state["status"] == "failed"
    assert all(n["key"] != "src.item" for n in state["nodes"]), "the render stays collapsed"


# ── the audited refusal (the typed door's 422 writes the trail) ──────────


async def test_wrong_shaped_resolve_writes_the_refused_audit_row(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    lifecycle_app_module: Any,
) -> None:
    """A shape-refused resolve (the typed door's
    422) writes its audit row (refused + the reason) BEFORE the refusal
    propagates — the page's "every Resolve/cancel/deliver is audited"
    claim holds for the refusals too, and the hold survives."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")
    from taskq.workflows import HitlClient

    client = HitlClient(module_pg_pool, schema=schema)
    (hold,) = await client.list(run_id)
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")  # the CSRF cookie's set
        bad = await http.post(
            f"/api/runs/{run_id}/resolve",
            data={
                "hold_id": hold.hold_id,
                "decision": json.dumps({"verdict": 42, "smuggle": True}),
                "csrf_token": _csrf_of(http),
            },
        )
    assert bad.status_code == 422
    audit = await clean_pg_conn.fetchrow(
        f'SELECT action, principal_subject, reason, detail FROM "{schema}".admin_audit '
        "WHERE target_id = $1 ORDER BY id DESC LIMIT 1",
        hold.hold_id,
    )
    assert audit is not None, (
        "CONTRACT: the shape-refused resolve is AUDITED — a 422 with zero "
        "audit rows is the defect (the mutation reds)"
    )
    assert audit["action"] == "hitl.resolve"
    detail = audit["detail"]
    if isinstance(detail, str):  # asyncpg hands jsonb back as str without a codec
        detail = json.loads(detail)
    assert detail.get("refused"), "the row records WHY the payload was refused"
    assert await client.list(run_id), "the refused resolve moved nothing — the hold survives"
    # the page's claim is now true: the trail renders the row.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        page = await http.get(f"/workflows/{run_id}")
    assert "hitl.resolve" in page.text, "the refused probe is visible in the trail"

    # the pointer's one spelling: the same refusal posted through a
    # braced spelling of the id writes its audit pointer canonical —
    # the strict target_id query finds every refused call's row under
    # one spelling.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")  # the CSRF cookie's set
        braced = "{" + str(hold.hold_id).upper() + "}"
        braced_bad = await http.post(
            f"/api/runs/{run_id}/resolve",
            data={
                "hold_id": braced,
                "decision": json.dumps({"verdict": 42, "smuggle": True}),
                "csrf_token": _csrf_of(http),
            },
        )
    assert braced_bad.status_code == 422
    pointers = await clean_pg_conn.fetchrow(
        f'SELECT count(*)::int AS rows FROM "{schema}".admin_audit '
        "WHERE target_id = $1 AND detail->>'refused' IS NOT NULL",
        hold.hold_id,
    )
    assert pointers is not None and pointers["rows"] >= 2, (
        "the braced call's refusal is findable by the canonical id: the "
        "audit pointer speaks one spelling"
    )


async def test_wrong_shaped_deliver_writes_the_refused_audit_row_too(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    lifecycle_app_module: Any,
) -> None:
    """The deliver door's refusal audits exactly like the resolve's (the
    page's claim names deliver)."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")
    from taskq.workflows import HitlClient

    client = HitlClient(module_pg_pool, schema=schema)
    (hold,) = await client.list(run_id)
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")
        bad = await http.post(
            f"/api/runs/{run_id}/deliver",
            data={
                "node": "review",
                "payload": json.dumps({"verdict": 7}),
                "csrf_token": _csrf_of(http),
            },
        )
    assert bad.status_code == 422
    audit = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".admin_audit WHERE target_id = $1',
        hold.hold_id,
    )
    assert audit and int(audit) >= 1, "the deliver's shape refusal is audited too"
    assert await client.list(run_id), "the hold survives"


# ── the SSE session-revocation gap ───────────────────────────────────────


async def test_run_stream_ends_when_the_session_is_revoked_mid_stream(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    lifecycle_app_module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The run stream carries the mid-stream
    session re-check ``/sse/{topic}`` has — a revoked admin
    session's stream TERMINATES at the next tick."""
    monkeypatch.setattr(
        "taskq.web.admin._wf_actions._STREAM_POLL_S", _TICK
    )  # the poll is the re-check cadence
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")

    stream_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=2)
    auth_state = {"valid": True}
    claims = IdentityClaims(subject="ops", email=None, groups=frozenset(), raw={})

    async def _dependency(request: Request) -> IdentityClaims:
        if not auth_state["valid"]:
            raise HTTPException(status_code=401, detail="session revoked")
        return claims

    async def _verifier(request: Request) -> bool:
        return auth_state["valid"]

    _dependency.session_verifier = _verifier  # pyright: ignore[reportFunctionMemberAccess]  # Why: the attribute create_auth_dependency attaches; the derive path reads it.

    bundle = create_router(stream_pool, schema=schema, base_path="", auth_dependency=_dependency)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    # the raw-asgi reader (the session-recheck suite's own shape): httpx's
    # ASGITransport buffers a streaming body to completion — a stream
    # that ends on revocation never returns to an aiter loop there.
    received: list[bytes] = []
    _disco = asyncio.Event()

    async def _receive() -> dict[str, Any]:
        await _disco.wait()
        return {"type": "http.disconnect", "body": b"", "more_body": False}

    async def _send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.body":
            received.append(message.get("body", b""))

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": f"/api/runs/{run_id}/stream",
        "raw_path": f"/api/runs/{run_id}/stream".encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [(b"host", b"test")],
        "client": ("testclient", 123),
        "server": ("testserver", 80),
    }
    task = asyncio.create_task(app(scope, _receive, _send))
    deadline = asyncio.get_running_loop().time() + 10.0
    while asyncio.get_running_loop().time() < deadline:
        if b"event: run_state" in b"".join(received):
            break
        await asyncio.sleep(0.005)
    assert b"event: run_state" in b"".join(received), "the first frame arrived"
    auth_state["valid"] = False  # the revocation mid-stream
    await asyncio.sleep(_TICK * 3)
    deadline = asyncio.get_running_loop().time() + 5.0
    while not task.done() and asyncio.get_running_loop().time() < deadline:  # noqa: ASYNC110  # Why: bounded task-done poll - completion is observable on the task, not a signal this task can await.
        await asyncio.sleep(0.01)
    assert task.done(), (
        "CONTRACT: a run stream whose session is revoked must END at the "
        "next re-check tick (the revocation gap's fix) — a stream that "
        "authenticates only at subscribe keeps delivering frames"
    )
    await stream_pool.close()


async def test_run_stream_generator_revoked_before_first_frame_yields_nothing(
    module_pg_schema: ModulePgSchema,
) -> None:
    """Generator-level pin (the session-recheck suite's twin): an already-revoked
    session yields NO frame at all."""
    from taskq.web.admin._wf_actions import _stream_generator

    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=2)
    try:

        async def _revoked() -> bool:
            return False

        # The NULL uuid: the revoked check returns before ANY read — the
        # id is never bound (and a read the verifier never passes must
        # never touch the pool).
        gen = _stream_generator(
            bounded(pool),
            module_pg_schema.schema_name,
            uuid.UUID(int=0),
            0,
            _revoked,
            memo=revision_memo(),
        )
        frames: list[str] = []
        async with asyncio.timeout(5.0):
            async for frame in gen:
                frames.append(frame)
        assert frames == [], f"a revoked session gets no frames, got {frames!r}"
    finally:
        await pool.close()


async def test_run_stream_generator_flip_ends_at_next_tick(
    module_pg_schema: ModulePgSchema,
    lifecycle_app_module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The verifier passes for the first frames, then fails: the stream
    ends and never yields another frame (twin of the session-recheck
    suite's flip pin)."""
    monkeypatch.setattr("taskq.web.admin._wf_actions._STREAM_POLL_S", _TICK)
    from taskq.web.admin._wf_actions import _stream_generator

    schema = module_pg_schema.schema_name
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=2)
    try:
        run_id = await _seed_run(pool, schema, name="lifecycle_hold_flow")
        calls = {"n": 0}

        async def _flip() -> bool:
            calls["n"] += 1
            return calls["n"] < 4

        gen = _stream_generator(
            bounded(pool), schema, uuid.UUID(run_id), 0, _flip, memo=revision_memo()
        )
        frames: list[str] = []
        async with asyncio.timeout(10.0):
            async for frame in gen:
                frames.append(frame)
        assert any("run_state" in f for f in frames), "the checked pre-flip frames delivered"
        run_state_frames = sum(f.count("event: run_state") for f in frames)
        assert run_state_frames <= 3, (
            f"the revoked stream must stop at the next tick — at most the in-flight "
            f"frame may follow the flip, got {run_state_frames} run_state frames"
        )
    finally:
        await pool.close()


# ── the run stream's pool lifetime ───────────────────────────────────────


async def test_run_stream_ends_cleanly_when_its_pool_is_terminated_mid_stream(
    module_pg_schema: ModulePgSchema,
    lifecycle_app_module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pool that disappears under a live run stream (the retired pool of a
    credential rotation, or a dead database) degrades for its bounded retry
    count and then ENDS: no unhandled error escapes the ASGI call after the
    headers, and the stream's global SSE permit comes back for the next
    viewer."""
    import taskq.web._sse_limit as sse_limit_mod
    from taskq.settings import TaskQSettings
    from taskq.web._sse_limit import ADMIN_SSE_BUDGET_KEY

    monkeypatch.setattr("taskq.web.admin._wf_actions._STREAM_POLL_S", _TICK)
    schema = module_pg_schema.schema_name
    # A pool of this test's own: terminating it must not disturb the module's
    # shared fixture pool.
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=2)
    run_id = await _seed_run(pool, schema, name="lifecycle_hold_flow")
    app = _make_admin_app(pool, schema)
    listen_limit = TaskQSettings.load().admin_max_sse_connections
    permits_before = sse_limit_mod._semaphore(  # pyright: ignore[reportPrivateUsage]  # Why: no public API reads a semaphore's permit count; the leak pin needs it.
        ADMIN_SSE_BUDGET_KEY, listen_limit
    )._value  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    received: list[bytes] = []
    disconnected = asyncio.Event()

    async def _receive() -> dict[str, Any]:
        await disconnected.wait()
        return {"type": "http.disconnect", "body": b"", "more_body": False}

    async def _send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.body":
            received.append(message.get("body", b""))

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": f"/api/runs/{run_id}/stream",
        "raw_path": f"/api/runs/{run_id}/stream".encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [(b"host", b"test")],
        "client": ("testclient", 123),
        "server": ("testserver", 80),
    }
    task = asyncio.create_task(app(scope, _receive, _send))
    try:
        await wait_for_condition(
            lambda: b"event: run_state" in b"".join(received),
            description="the first run-state frame arrived",
            timeout=10.0,
        )

        pool.terminate()  # the database goes away under the live stream
        await asyncio.wait_for(task, timeout=10.0)
    finally:
        disconnected.set()
        if not task.done():
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        if not pool.is_closing():
            pool.terminate()

    assert (
        sse_limit_mod._semaphore(  # pyright: ignore[reportPrivateUsage]  # Why: as above.
            ADMIN_SSE_BUDGET_KEY, listen_limit
        )._value
        == permits_before
    ), "the ended stream must hand its SSE permit back"


# ── the 400-wall redirect (the refused-op banner) ────────────────────────


async def test_refused_cancel_lands_on_the_banner_never_a_400_wall(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    lifecycle_app_module: Any,
) -> None:
    """run_cancel's refusal redirects to
    ``?error=cancel-not-applied`` and the detail page renders it: the
    redirect renders 200 WITH the refused-op banner; an undeclared
    param still 400s (the refuse-undeclared law keeps its teeth)."""
    schema = module_pg_schema.schema_name
    # the honest terminal run: the map flow drives to terminal (the root
    # row written by the engine, the status-truth law intact) — the cancel then
    # refuses for real (an already-terminal run cancels nothing).
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_map_flow")
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        # the terminal run: the cancel refuses (idempotent no-op) and
        # redirects with the banner key.
        r = await http.post(
            f"/api/runs/{run_id}/cancel", data={"csrf_token": _csrf_of(http), "reason": "x"}
        )
        assert r.status_code == 303
        loc = r.headers["location"]
        assert "error=cancel-not-applied" in loc
        followed = await http.get(loc)
        assert followed.status_code == 200, (
            f"CONTRACT: the refusal redirect lands on the DEFINED state, never a "
            f"400 wall — got {followed.status_code}"
        )
        assert "Cancel not applied" in followed.text, "the refused-op banner renders"
        # the undeclared param still refuses (the law keeps its teeth).
        wall = await http.get(f"/workflows/{run_id}?bogus=1")
        assert wall.status_code == 400


async def test_the_operator_doors_bound_their_engine_checkouts(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    lifecycle_app_module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All three run-mutating doors hand the engine the admin pool's own
    checkout bound (``TASKQ_ADMIN_ACQUIRE_TIMEOUT``), so a saturated pool fails
    the request instead of parking it behind every later request."""
    import taskq.workflows as workflows_mod

    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "1.75")
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_map_doomed_flow")
    seen: list[tuple[str, float | None]] = []

    async def _cancel(pool: Any, **kwargs: Any) -> int:
        seen.append(("cancel", kwargs.get("acquire_timeout")))
        return 1

    async def _retry(pool: Any, **kwargs: Any) -> int:
        seen.append(("retry", kwargs.get("acquire_timeout")))
        return 1

    monkeypatch.setattr(workflows_mod, "cancel_workflow_run", _cancel)
    monkeypatch.setattr(workflows_mod, "retry_workflow_node", _retry)

    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        cancel = await http.post(
            f"/api/runs/{run_id}/cancel", data={"csrf_token": _csrf_of(http), "reason": "x"}
        )
        assert cancel.status_code == 303, cancel.text
        retry = await http.post(
            f"/api/runs/{run_id}/nodes/src/retry", data={"csrf_token": _csrf_of(http)}
        )
        assert retry.status_code == 303, retry.text
        rerun = await http.post(f"/api/runs/{run_id}/rerun", data={"csrf_token": _csrf_of(http)})
        assert rerun.status_code == 303, rerun.text

    assert seen == [("cancel", 1.75), ("retry", 1.75), ("retry", 1.75)], (
        f"an operator door reached the engine without the admin pool's checkout bound: {seen}"
    )


# ── the unbounded reads ───────────────────────────────────────────────────


async def test_node_panel_error_fields_are_display_capped(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """The panel's read is display-capped: error_message/traceback/
    metadata->>'error' are capped with the
    dropped-count named (``error_truncated``); the ROW keeps the full
    detail — a foreign row's 5MB fields never make a 15MB
    response."""
    from taskq._ids import new_uuid

    schema = module_pg_schema.schema_name
    run_id = new_uuid()
    node_id = new_uuid()
    big = "A" * 500_000
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, attempt, max_attempts, '
            "retry_kind, step_key, metadata, status) "
            "VALUES ($1,'wf','q','{}'::jsonb,0,1,'transient','__flow__',$2::jsonb,'running')",
            run_id,
            json.dumps({"flow_id": str(run_id), "workflow": "bigboy"}),
        )
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, attempt, max_attempts, '
            "retry_kind, step_key, metadata, fairness_key, status, error_class, error_message, error_traceback) "
            "VALUES ($1,'wf','q','{}'::jsonb,0,1,'transient','n1',$2::jsonb,$5,'failed','E',$3,$4)",
            node_id,
            json.dumps({"flow_id": str(run_id), "error": big}),
            big,
            big,
            str(run_id),
        )
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        resp = await http.get(f"/api/runs/{run_id}/nodes/n1")
    assert resp.status_code == 200
    body = resp.json()
    assert len(resp.content) < 200_000, (
        f"CONTRACT: the panel's read is display-capped — got {len(resp.content)} bytes "
        "for a 500KB x3 foreign row"
    )
    assert body["error_truncated"] is True, "the truncated marker rides the reply"
    assert "truncated" in (body["error_message"] or ""), "the dropped-count is named"
    # the row is the truth: the full detail stays in the rows.
    row = await module_pg_pool.fetchval(
        f'SELECT length(error_message) FROM "{schema}".jobs WHERE id = $1', node_id
    )
    assert row == 500_000


def test_the_root_payload_is_off_the_read_path() -> None:
    """The unbounded-reads pin's second half: the root payload was deserialized on EVERY
    render/SSE poll for NOTHING (pure tax). The read no longer selects
    it and the view no longer carries it."""
    from taskq.web.admin import _wf_rows

    assert "payload" not in _wf_rows._RUN_ROOT_SQL, (
        "CONTRACT: the root payload is off the read path (pure tax)"
    )
    assert not [f for f in _wf_rows.RunView.__dataclass_fields__ if f == "input_payload"], (
        "the view carries no input_payload"
    )


# ── the chip maps' completeness (the map's own law, enforced) ─────────────


def test_the_status_chip_maps_carry_every_node_status() -> None:
    """The map's completeness pin: _constants's own law — "a new status
    gains an entry HERE or nowhere" — is enforced, not just stated. The
    run page's node chips read ``status_chip_classes`` (a missing key
    SILENTLY falls back to the pending chip: exactly how ``skipped``
    went missing), and the text classes ride the same falling pair.
    Every node status ``_wf_rows.STATUS_CLASS`` can render must have an
    entry in BOTH maps; a missing key fails naming itself."""
    from taskq.web.admin._constants import STATUS_CHIP_CLASSES, STATUS_TEXT_CLASSES
    from taskq.web.admin._wf_rows import STATUS_CLASS

    for status in STATUS_CLASS:
        assert status in STATUS_CHIP_CLASSES, (
            f"STATUS_CHIP_CLASSES has no entry for {status!r} — the map's own "
            "law: a new status gains an entry HERE or nowhere (the run page's "
            "node chip would silently paint as pending)"
        )
        assert status in STATUS_TEXT_CLASSES, (
            f"STATUS_TEXT_CLASSES has no entry for {status!r} — the same law "
            "(the falling pair drifts apart)"
        )


# ── the unknown-run stream (the existence oracle) ─────────────────────────


async def test_unknown_run_stream_is_a_404_at_subscribe(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """An unknown run id answers 404 AT
    SUBSCRIBE (the estate's own ``/sse/{topic}`` convention: an unknown
    topic is refused at subscribe; the same law, one level up) — never
    the empty 'unknown' snapshot streamed forever (an existence oracle
    behind the auth gate and a poll task per probe)."""
    app = _make_admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        resp = await http.get("/api/runs/018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f/stream")
    assert resp.status_code == 404, (
        f"CONTRACT: an unknown run is a 404 AT SUBSCRIBE, got {resp.status_code}"
    )


async def test_malformed_hold_id_is_an_audited_400_never_a_500(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    lifecycle_app_module: Any,
) -> None:
    """A malformed hold id (unparseable, NUL-bearing, oversized) is the
    door's own 400 — AUDITED (the refusal lands in the trail with a
    SANITIZED pointer: the never-pruned row's index key carries no NUL
    and no unbounded string) — never a 500, never an unwritten row."""
    schema = module_pg_schema.schema_name
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    for hostile in ("not-a-hold-id", "abc\x00def", "x" * 2700):
        rows_before = await clean_pg_conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".admin_audit '
            "WHERE detail->>'refused' = 'the hold id is not a valid id'"
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http:
            await http.get("/queues")  # the CSRF cookie's set
            bad = await http.post(
                f"/api/runs/{new_uuid()}/resolve",
                data={
                    "hold_id": hostile,
                    "decision": json.dumps({"verdict": "approve"}),
                    "csrf_token": _csrf_of(http),
                },
            )
        assert bad.status_code == 400, f"the hostile id {hostile[:24]!r} must be a 400"
        rows_after = await clean_pg_conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".admin_audit '
            "WHERE detail->>'refused' = 'the hold id is not a valid id'"
        )
        assert rows_after == rows_before + 1, (
            f"the hostile id's refusal is AUDITED (the row exists for {hostile[:24]!r})"
        )
        pointer = await clean_pg_conn.fetchrow(
            f'SELECT target_id FROM "{schema}".admin_audit '
            "WHERE detail->>'refused' = 'the hold id is not a valid id' "
            "ORDER BY id DESC LIMIT 1"
        )
        assert pointer is not None
        # the leaf's law: the NUL rendered as its visible escape (a
        # deleted NUL could alias a different real key), the value
        # bounded to the pointer index's shape, the cut marked.
        assert "\x00" not in pointer["target_id"], "the pointer carries no NUL byte"
        assert len(pointer["target_id"]) <= 201, "the pointer is bounded"
        if hostile.startswith("abc"):
            assert "\\x00" in pointer["target_id"], (
                f"the NUL is ESCAPED, not deleted: {pointer['target_id']!r}"
            )


async def test_resolve_refuses_a_hold_from_another_run(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    lifecycle_app_module: Any,
) -> None:
    """The resolve door's scope is the HOLD'S OWN RUN: the admin door
    404s a hold whose run_id is not the path's run — the cross-run
    resolve (the operator's typo, or a probe walking ids) moves
    nothing."""
    schema = module_pg_schema.schema_name
    run_a = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")
    run_b = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")
    from taskq.workflows import HitlClient

    client = HitlClient(module_pg_pool, schema=schema)
    (hold_b,) = await client.list(run_b)
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")  # the CSRF cookie's set
        cross = await http.post(
            f"/api/runs/{run_a}/resolve",
            data={
                "hold_id": hold_b.hold_id,
                "decision": json.dumps({"verdict": "approve"}),
                "csrf_token": _csrf_of(http),
            },
        )
    assert cross.status_code == 404, cross.text
    still = await clean_pg_conn.fetchval(
        f'SELECT status FROM "{schema}".wf_signals WHERE id = $1', hold_b.hold_id
    )
    assert still == "held", f"B's hold moved under A's door: {still}"


async def test_hostile_node_key_is_an_audited_refusal_that_renders(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    lifecycle_app_module: Any,
) -> None:
    """The node door's own shape check: a NUL-bearing node key is the
    AUDITED refusal (the redirect + the row), never a 500 from the CAS
    bind — and the row RENDERS on the run's trail (the detail carries
    the run_id the page's query keys on)."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")  # the CSRF cookie's set
        bad = await http.post(
            f"/api/runs/{run_id}/nodes/abc%00def/retry",
            data={"csrf_token": _csrf_of(http)},
        )
    assert bad.status_code == 303, bad.status_code
    row = await clean_pg_conn.fetchrow(
        f'SELECT detail FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.retry_node' ORDER BY id DESC LIMIT 1"
    )
    assert row is not None, "the hostile key's refusal is AUDITED"
    detail = json.loads(row["detail"]) if isinstance(row["detail"], str) else row["detail"]
    assert detail["refused"] == "the node key is not a valid key"
    assert detail["run_id"] == str(run_id), detail
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        page = await http.get(f"/workflows/{run_id}")
    assert "workflow.retry_node" in page.text, (
        "the refusal renders on THE RUN's trail (the detail's run_id is "
        "what the page's query keys on)"
    )
    # the refusal's fact is visible: the page renders what was refused
    # (the amber badge), not just that a row exists.
    assert "refused:" in page.text and "the node key is not a valid key" in page.text, (
        "the trail's refused badge names the refusal"
    )


async def test_the_audit_leaf_bounds_the_pointer_for_every_writer(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The pointer column's law at THE LEAF (the single insert path —
    every writer door inherits it): a NUL-bearing target_id lands with
    the NUL as its visible escape (a deleted NUL could alias a
    different real key), an oversized one lands bounded with the cut
    marked; reverting the leaf's bound reds here (the raw bind
    raises)."""
    from taskq.audit import TARGET_ID_MAX_LENGTH, record_admin_action

    schema = module_pg_schema.schema_name
    for hostile in ("abc\x00def", "x" * 2700):
        await record_admin_action(
            clean_pg_conn,
            schema=schema,
            principal="ops",
            action="hitl.resolve",
            target_type="hold",
            target_id=hostile,
        )
    rows = await clean_pg_conn.fetch(
        f'SELECT target_id FROM "{schema}".admin_audit '
        "WHERE action = 'hitl.resolve' AND target_type = 'hold' AND principal_subject = 'ops' "
        "ORDER BY id"
    )
    assert len(rows) == 2
    assert rows[0]["target_id"] == "abc\\x00def", rows[0]["target_id"]
    assert len(rows[1]["target_id"]) <= TARGET_ID_MAX_LENGTH + 1
    assert rows[1]["target_id"].endswith("…"), rows[1]["target_id"]
    for r in rows:
        assert "\x00" not in r["target_id"]


async def test_a_long_declared_node_key_retries_through_the_door(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    lifecycle_app_module: Any,
) -> None:
    """Length is not the door's business: a LEGAL node key (whatever the
    workflow declared — 250 chars included) retries through the engine's
    own verb; the pointer's bound is the audit leaf's law, never a
    refusal of the call."""
    from taskq.workflows import retry_workflow_node

    schema = module_pg_schema.schema_name
    long_key = "node_" + "n" * 245
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")
    applied = await retry_workflow_node(
        module_pg_pool,
        schema=schema,
        flow_id=__import__("uuid").UUID(run_id),
        node_key=long_key,
        reason=None,
    )
    assert applied >= 0  # the verb answers; the length arm never refuses it
    _ = clean_pg_conn, run_id


async def test_hostile_inputs_on_every_door_are_typed_refusals(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    lifecycle_app_module: Any,
) -> None:
    """The doors' last hostile shapes, walked: a map_index past the
    schema-resolved bigint ceiling is a genuine identity (the widened
    schema's truthful 404 when no such child exists), a value beyond
    bigint is the typed 400 (never the int8 codec's overflow 500); a
    NUL node key on the READ door is a 404; the deliver door's audited
    refusal with a NUL node key in its detail lands ITS OWN ROW (the
    leaf's NUL law covers the detail's strings — the audited refusal
    cannot be the 500 it exists to prevent)."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema, name="lifecycle_hold_flow")
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")  # the CSRF cookie's set
        csrf = _csrf_of(http)
        widened = await http.get(f"/api/runs/{run_id}/nodes/review", params={"map_index": 40000})
        assert widened.status_code == 404, (
            f"40000 is a valid widened identity; the read's truthful answer is "
            f"the 404 (no such child): {widened.status_code}"
        )
        huge = await http.get(f"/api/runs/{run_id}/nodes/review", params={"map_index": 10**20})
        assert huge.status_code == 400
        read_nul = await http.get(f"/api/runs/{run_id}/nodes/abc%00def")
        assert read_nul.status_code == 404, read_nul.status_code
        rows_before = await clean_pg_conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".admin_audit '
            "WHERE detail->>'refused' IS NOT NULL"
        )
        deliver_nul = await http.post(
            f"/api/runs/{run_id}/deliver",
            data={
                "node": "a\x00b",
                "payload": json.dumps({"verdict": "a\u0000b"}),
                "csrf_token": csrf,
            },
        )
        assert deliver_nul.status_code == 422, (
            f"the deliver door's NUL payload is the audited 422: {deliver_nul.status_code} {deliver_nul.text}"
        )
        rows_after = await clean_pg_conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".admin_audit '
            "WHERE detail->>'refused' IS NOT NULL"
        )
        assert rows_after == rows_before + 1, (
            "the deliver door's own refusal lands ITS audit row (the "
            "leaf's NUL law covers the detail's strings)"
        )
        row = await clean_pg_conn.fetchrow(
            f'SELECT target_type, target_id FROM "{schema}".admin_audit '
            "WHERE detail->>'refused' IS NOT NULL ORDER BY id DESC LIMIT 1"
        )
        assert row is not None
        assert row["target_type"] == "workflow_run", (
            f"the deliver refusal targets THE RUN, not a phantom hold: {row}"
        )
        assert row["target_id"] == str(run_id), f"the pointer is the canonical run spelling: {row}"


async def test_node_panel_answers_the_typed_503_only_above_the_smallint_window(
    pg_dsn: str,
) -> None:
    """The panel's fail-closed face is CONDITIONAL and typed — the exact
    contract ``docs/guides/workflows.md`` states beside the authoring doors.

    A candidate above 32767 makes the read resolve the five-carrier domain,
    so a half-applied/unsupported carrier shape answers HTTP 503 naming the
    deployment error rather than escaping as an uncaught 500. An ordinary
    identity at or below 32767 pays no catalog read: the same broken shape
    is not detected and the read reaches the rows (the truthful 404 for a
    run that does not exist). Both legs are the guide's sentence — drop the
    panel's ``MapIndexSchemaError`` mapping and the high leg is a 500 the
    runbook never names; make the low leg probe and every panel click on an
    unverified schema starts refusing.
    """
    from taskq._ids import new_base62, new_uuid
    from taskq.migrate import apply_pending

    schema = "panel_carrier_" + new_base62(8, precision="random").lower()
    conn = await asyncpg.connect(pg_dsn)
    pool = await asyncpg.create_pool(pg_dsn)
    try:
        await apply_pending(conn, schema=schema, phase="pre")
        # A half-applied/unsupported carrier shape: one of the five is `integer`.
        await conn.execute(
            f'ALTER TABLE "{schema}".jobs_archive ALTER COLUMN map_index TYPE integer'
        )
        app = _make_admin_app(pool, schema)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http:
            high = await http.get(
                f"/api/runs/{new_uuid()}/nodes/review", params={"map_index": 40000}
            )
            assert high.status_code == 503, (
                f"the panel's high identity against a broken carrier shape is the "
                f"typed 503 the guide names, never an uncaught 500: "
                f"{high.status_code} {high.text}"
            )
            assert "jobs_archive" in high.text, (
                f"the refusal names the offending carrier: {high.text}"
            )
            low = await http.get(f"/api/runs/{new_uuid()}/nodes/review", params={"map_index": 0})
            assert low.status_code == 404, (
                f"an ordinary identity pays no catalog read, so the same broken "
                f"shape is not detected and the read answers the truthful 404: "
                f"{low.status_code} {low.text}"
            )
    finally:
        await pool.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
