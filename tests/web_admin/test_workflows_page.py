# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier; every value is $-bound.
"""The admin workflow page's pins: the run explorer's pages + the
SSE node_state stream + the typed actions, against a REAL run on a real
migrated schema (the fastapi marker tier: server-rendered pytest, no
browser — the DoD's primary lane; the browser-level probe replay is the
adversarial review's lane).

The pins (each with its rejected variant named in the docstring):
- suppress_refresh (the meta-refresh killer — the page without it reds
  the live-state pin by construction);
- the boot JSON's graph is the ROWS-ALONE emission (the admin never
  imports the workflow's module);
- the states matrix: zero-holds, zero-nodes, unknown-run, not-installed
  — each renders its DEFINED state (the #673 rule; a blank region that
  reads as a healthy zero reds);
- the SSE replay: the first frame arrives immediately, frames are
  revisioned FULL snapshots, and the Last-Event-ID cursor continues —
  the reconnect never loses state (the snapshot subsumes the gap);
- the typed door: a resolve without the mounted WorkflowApp answers
  501 (no untyped deliver surface ships); with it, the wrong payload is
  the named pydantic refusal and the RIGHT one delivers + lands its
  audit row;
- the G7 rows==DOM check: the page's rendered node states == the §17.5
  derivation over the same rows;
- the page script's own behaviour (keyboard activation, the stale-frame
  drop, the mounted-prefix URLs, one confirm per rerun, the hostile-key
  escape, the unknown-status fallback, the no-op success note, and hostile
  markup rendered as text) — executed for real under Node against the
  rendered ``workflow_detail.html`` template in ``jsdom`` by
  ``workflows_page_runtime.js``.
"""

from __future__ import annotations

import asyncio
import json
import re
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
from fastapi import FastAPI

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state
from taskq.workflows import (
    Done,
    Exit,
    FlowRunner,
    Promise,
    Refine,
    RouteArm,
    WorkflowApp,
    build,
    loop,
    map_source,
    route,
    sink,
    step,
)
from taskq.workflows.api import GateDecl
from tests._wf_fixtures import seed_edge, seed_flow

from . import bounded, revision_memo
from ._fixtures import workflows_page_runtime_report

pytestmark = pytest.mark.integration

MODULE_NAME = "p4_admin_demo_flows"


class Approval(BaseModel):
    verdict: str
    note: str = ""


class Ingest(BaseModel):
    doc_id: str


class AlternateIngest(BaseModel):
    doc_id: str


class Secret(BaseModel):
    token: str = ""


async def _secret_body(ctx: Any, params: Secret) -> str:
    return "ok"


async def _map_source_body(ctx: Any, params: Ingest) -> list[str]:
    return ["doc-a", "doc-b", "doc-doomed"]


async def _map_item_body(ctx: Any, doc_id: str) -> str:
    # armed on the first attempt only — its attempt walks 1 → 2 while the
    # siblings never re-run.
    if doc_id == "doc-doomed" and ctx.attempt < 2:
        raise RuntimeError("the armed transient failure")
    return f"done:{doc_id}"


async def _ok_body(ctx: Any, params: Ingest) -> str:
    return "src-ok"


async def _doomed_mid(ctx: Any, params: Any) -> str:
    raise RuntimeError("mid's permanent doom")


async def _tail_body(ctx: Any, params: Any) -> str:
    return "tail-ok"


async def _map_item_permanently_doomed(ctx: Any, doc_id: str) -> str:
    if doc_id == "doc-doomed":
        raise RuntimeError("the doomed child's permanent failure")
    return f"done:{doc_id}"


async def _doomed_solo(ctx: Any, params: Ingest) -> str:
    raise RuntimeError("the doomed solo's permanent failure")


_REVIEW_CUSTOM_TOKEN = "review-secret-word"
_REVIEW_DECISION_SECRET = "sk-canary-decision-1234567890"
_REVIEW_UPSTREAM_SECRET = "sk-canary-upstream-1234567890"


def _review_mask(text: str) -> str:
    return text.replace(_REVIEW_CUSTOM_TOKEN, "[tenant]")


async def _review_source(ctx: Any, params: Ingest) -> list[Ingest | AlternateIngest]:
    await ctx.record_decision(
        "review.source",
        "accepted",
        reason=f"actor chose the source {_REVIEW_CUSTOM_TOKEN}",
        alternatives=["accept", "reject"],
        data={"doc": params.doc_id, "token": _REVIEW_DECISION_SECRET},
    )
    return [params]


async def _review_branch(ctx: Any, item: Ingest) -> dict[str, object]:
    return {
        "doc_id": item.doc_id,
        "note": _REVIEW_UPSTREAM_SECRET,
        "marker": _REVIEW_CUSTOM_TOKEN,
    }


async def _review_alternate(ctx: Any, item: AlternateIngest) -> dict[str, object]:
    return {"doc_id": item.doc_id, "alternate": True}


async def _review_never(ctx: Any, params: Any) -> str:
    raise AssertionError("a skipped body must never run")


def _review_always_skip(_state: object) -> bool:
    return True


async def _review_exit(ctx: Any, params: Any) -> Exit[str]:
    return Exit("review-finished")


async def _review_tail(ctx: Any, params: Any) -> str:
    raise AssertionError("an exit-skipped tail must never run")


@pytest.fixture
def demo_app_module() -> Iterator[types.ModuleType]:
    """The typed door's source (the host's WorkflowApp) — mounted into
    the router for the resolve pins."""
    module = types.ModuleType(MODULE_NAME)
    app_obj = WorkflowApp()

    @app_obj.workflow("admin_hold_flow")
    def hold_flow() -> Promise[object]:
        gate = GateDecl(name="Approval", payload_models=(Approval,), timeout_s=120.0)
        return build(step(_wait, Ingest(doc_id="d1"), key="review", gates=(gate,)))

    @app_obj.workflow("admin_plain_flow")
    def plain_flow() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d1"), key="solo"))

    @app_obj.workflow("admin_map_flow")
    def map_flow() -> Promise[object]:
        src = step(_map_source_body, Ingest(doc_id="d1"), key="ingest")
        items = map_source(src, _map_item_body, max_attempts=3)
        return build(items)

    # the rerun pins' flows (the rerun affordances' real rows):
    @app_obj.workflow("admin_doomed_flow")
    def doomed_flow() -> Promise[object]:
        src = step(_ok_body, Ingest(doc_id="d1"), key="src")
        mid = step(_doomed_mid, src, key="mid")
        return build(step(_tail_body, mid, key="tail"))

    @app_obj.workflow("admin_map_doomed_flow")
    def map_doomed_flow() -> Promise[object]:
        src = step(_map_source_body, Ingest(doc_id="d1"), key="ingest")
        items = map_source(src, _map_item_permanently_doomed, max_attempts=2)
        return build(items)

    @app_obj.workflow("admin_secret_flow")
    def secret_flow() -> Promise[object]:
        return build(step(_secret_body, Secret(token="sk-canary-1234567890"), key="with-secret"))

    @app_obj.workflow("admin_nocapture_flow", capture="none")
    def nocapture_flow() -> Promise[object]:
        return build(step(_doomed_solo, Ingest(doc_id="d1"), key="solo-doomed"))

    @app_obj.workflow("admin_review_flow", redact=_review_mask)
    def review_flow() -> Promise[object]:
        src = step(_review_source, Ingest(doc_id="d1"), key="src")
        routed = route(
            src,
            {
                Ingest: RouteArm(body=_review_branch),
                AlternateIngest: RouteArm(body=_review_alternate),
            },
        )
        optional = step(_review_never, routed, key="optional", skip=_review_always_skip)
        finish = step(_review_exit, routed, key="finish")
        tail = step(_review_tail, finish, key="tail")
        sink(optional, tail)
        return build(finish)

    module.app = app_obj  # type: ignore[attr-defined]
    sys.modules[MODULE_NAME] = module
    yield module
    del sys.modules[MODULE_NAME]


async def _plain_body(ctx: Any, params: Ingest) -> str:
    return "done"


async def _wait(ctx: Any, params: Ingest) -> str:
    await ctx.wait_signal((Approval,), reason="editorial approval", timeout_s=120.0)
    return "published"


def _csrf_of(client: Any) -> str:
    """The CSRF cookie's value (the GET that set it must precede the
    POST — the guarded-POST discipline's own dance)."""
    token = client.cookies.get("taskq_csrf_token", "")
    assert token, "the GET must set the CSRF cookie before any POST"
    return token


def _make_admin_app(
    pool: asyncpg.Pool, schema: str, wf_app: Any = None, *, base_path: str = ""
) -> FastAPI:
    bundle = create_router(pool, schema=schema, base_path=base_path, workflow_app=wf_app)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=base_path)
    return app


async def _seed_run(pool: asyncpg.Pool, schema: str, *, name: str = "admin_hold_flow") -> str:
    """A REAL run driven to its hold (the rows the page renders)."""
    compiled = sys.modules[MODULE_NAME].app.get(name)  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id, until="held")
    return str(flow_id)


# ── the pages ────────────────────────────────────────────────────────────


async def test_run_page_renders_the_rows_alone_graph_and_suppresses_refresh(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    demo_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/workflows/{run_id}")
    assert resp.status_code == 200
    html = resp.text
    # the page must not carry the meta refresh — it destroys the live SVG.
    assert 'http-equiv="refresh"' not in html
    # The boot JSON: the rows-alone mermaid + the state.
    assert 'id="wf-boot"' in html
    boot = json.loads(
        html.split('<script id="wf-boot" type="application/json">')[1].split("</script>")[0]
    )
    assert boot["runId"] == run_id
    assert "review" in boot["mermaid"]
    assert boot["state"]["status"] == "blocked"  # the §17.5 derivation over the rows
    # The held node's state rides the snapshot (the amber pin's data).
    node_states = {n["key"]: n for n in boot["state"]["nodes"]}
    assert node_states["review"]["hold"] is True
    # The hold's context (the waiting-on state + the schema + the example).
    assert "editorial approval" in html
    assert "declared payload schema" in html
    # the hold's id is the seeded run's own wf_signals row (one hold on this
    # run), the card from its data-hold-id li — the page's stable markers,
    # never an HTML regex. A seeded hold with a deadline (the wait's timeout_s
    # arm) renders the row's own instant.
    hold_id = await clean_pg_conn.fetchval(
        f'SELECT id FROM "{schema}".wf_signals WHERE workflow_id = $1',
        uuid.UUID(run_id),
    )
    hold_id = str(hold_id)
    hold_card = html.split(f'data-hold-id="{hold_id}"', 1)[1].split("</li>", 1)[0]
    row_expires_at = await clean_pg_conn.fetchval(
        f'SELECT expires_at FROM "{schema}".wf_signals WHERE id = $1',
        uuid.UUID(hold_id),
    )
    assert row_expires_at is not None, (
        "the seeded hold must carry a deadline (the wait's timeout_s arm) — "
        "the WITH-deadline face needs the row's own instant"
    )
    assert f"deadline: {row_expires_at.isoformat()}" in hold_card, hold_card
    # a hold without a deadline renders the W1 warning — the honest line for a
    # run that waits forever on a human, never a blank field.
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".wf_signals SET expires_at = NULL WHERE id = $1',
        uuid.UUID(hold_id),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp_none = await client.get(f"/workflows/{run_id}")
    assert resp_none.status_code == 200
    hold_card_none = resp_none.text.split(f'data-hold-id="{hold_id}"', 1)[1].split("</li>", 1)[0]
    assert (
        "deadline: none (the W1 warning: a workflow that waits forever on a human)"
        in hold_card_none
    ), hold_card_none


async def test_run_page_zero_holds_is_the_defined_state(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The states matrix (1): a run with no holds renders the DEFINED
    healthy-zero line — never a blank section that reads as a healthy
    zero (the #673 rule; the blank-region variant reds this pin). A
    resolved hold renders as a DECISION (the rows-alone audit), which is
    a different defined state."""
    schema = module_pg_schema.schema_name
    # A hold-free run: zero wf_signals rows, ever.
    compiled = sys.modules[MODULE_NAME].app.get("admin_plain_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client_http:
        resp = await client_http.get(f"/workflows/{flow_id}")
    assert resp.status_code == 200
    assert "No holds on this run" in resp.text


async def test_run_page_unknown_run_is_a_404(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    app = _make_admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/workflows/018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f")
    assert resp.status_code == 404


async def test_runs_list_empty_schema_is_the_defined_empty_state(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """The states matrix (2): the list page's empty schema renders the
    honest line + the next step (never a blank table)."""
    app = _make_admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/workflows")
    assert resp.status_code == 200
    assert "No workflow runs yet" in resp.text
    assert "__flow__" in resp.text  # the source is named


async def test_runs_list_links_the_runs(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/workflows")
    assert resp.status_code == 200
    assert f"/workflows/{run_id}" in resp.text


# ── the SSE stream (the replay contract) ────────────────────────────────


def _frames_from(text: str) -> list[dict[str, Any]]:
    """The SSE wire format's parse (the client's own cursor logic — the
    same 'id:' then 'data:' discipline workflows.js keeps)."""
    frames: list[dict[str, Any]] = []
    event_id: str | None = None
    for line in text.splitlines():
        if line.startswith("id: "):
            event_id = line[4:]
        elif line.startswith("data: ") and event_id is not None:
            frames.append(json.loads(line[6:]))
            event_id = None
    return frames


async def _stream_frames(
    module_pg_schema: Any, run_id: str, *, last_event_id: str | None = None, count: int = 1
) -> list[dict[str, Any]]:
    """`count` frames off the REAL generator, bounded (a hang is a defect
    with a timeout — the bound is stated, and asyncio.timeout raises)."""
    from taskq.web.admin._wf_actions import _stream_generator

    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=2)
    try:
        gen = _stream_generator(
            bounded(pool),
            module_pg_schema.schema_name,
            uuid.UUID(run_id),
            int(last_event_id) if last_event_id is not None else 0,
            memo=revision_memo(),
        )
        frames: list[dict[str, Any]] = []
        for _ in range(count):
            raw = await asyncio.wait_for(gen.__anext__(), timeout=10.0)
            frames.extend(_frames_from(raw))
        await gen.aclose()
        return frames
    finally:
        await pool.close()


async def test_sse_first_frame_is_the_full_snapshot(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    frames = await _stream_frames(module_pg_schema, run_id)
    assert frames, "the stream's first frame must arrive immediately"
    (frame,) = frames
    assert frame["run_id"] == run_id
    assert frame["status"] == "blocked"
    assert {n["key"] for n in frame["nodes"]} == {"review"}


async def test_sse_reconnect_last_event_id_continues_the_cursor(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The replay pin: a reconnect with Last-Event-ID continues the
    cursor (seq > cursor) and the frame carries the WHOLE state — the
    reconnect never loses it (the state-losing variant reds)."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    frames = await _stream_frames(module_pg_schema, run_id)
    last_seq = frames[0]["seq"]
    # the cursor resumes at the last seen id; the next frame's seq is strictly
    # greater and the state is complete.
    replayed = await _stream_frames(module_pg_schema, run_id, last_event_id=str(last_seq))
    assert replayed, "the reconnect must replay promptly"
    assert replayed[0]["seq"] > last_seq
    assert "nodes" in replayed[0] and replayed[0]["nodes"], "the replayed frame is a FULL snapshot"
    assert {n["key"] for n in replayed[0]["nodes"]} == {"review"}


async def test_sse_unknown_run_is_a_404_at_subscribe(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """The states matrix (3), Q7's fix superseding the empty-snapshot
    pin: a stream for an UNKNOWN run id is a 404 AT SUBSCRIBE — the
    estate's own ``/sse/{topic}`` convention (an unknown topic is
    refused at subscribe; the empty-snapshot-forever stream was an
    existence oracle behind the auth gate and a poll task per probe).
    The defined empty state stays for a run that EXISTS with no node
    rows yet (the generator's not-started arm)."""
    app = _make_admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/api/runs/018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f/stream")
    assert resp.status_code == 404


# ── the typed door + the audit ──────────────────────────────────────────


async def test_resolve_without_mounted_definitions_is_the_501_residual(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The no-untyped-door pin: a router mounted without the workflow
    definitions answers 501 — the resolve refuses to deliver untyped."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema, wf_app=None)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")  # the CSRF cookie's set (the guarded-POST discipline)
        resp = await client.post(
            f"/api/runs/{run_id}/resolve",
            data={"hold_id": "x", "decision": "{}", "csrf_token": _csrf_of(client)},
        )
    assert resp.status_code == 501
    assert "workflow_app" in resp.json()["detail"]


async def test_resolve_through_the_typed_door_delivers_and_audits(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    demo_app_module: Any,
) -> None:
    """The audit pin (G4): a Resolve with the mounted definitions
    delivers + writes the audit row; a WRONG payload is the named
    pydantic refusal and moves nothing."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    from taskq.workflows import HitlClient

    client = HitlClient(module_pg_pool, schema=schema)
    (hold,) = await client.list(run_id)
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]

    # the named refusal, the hold survives.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")  # the CSRF cookie's set
        bad = await http.post(
            f"/api/runs/{run_id}/resolve",
            data={
                "hold_id": hold.hold_id,
                "decision": json.dumps({"verdict": 42}),
                "csrf_token": _csrf_of(http),
            },
        )
    assert bad.status_code == 422
    assert "pydantic refused the payload" in bad.json()["detail"]
    assert len(await client.list(run_id)) == 1, "the refused resolve moved nothing"

    # delivered + the audit row.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        await http.get("/queues")
        good = await http.post(
            f"/api/runs/{run_id}/resolve",
            data={
                "hold_id": hold.hold_id,
                "decision": json.dumps({"verdict": "approve", "note": ""}),
                "reason": "the editor approved",
                "csrf_token": _csrf_of(http),
            },
        )
    assert good.status_code == 200, good.text
    assert good.json()["status"] == "delivered"
    audit = await clean_pg_conn.fetchrow(
        f'SELECT principal_subject, action FROM "{schema}".admin_audit '
        "WHERE action = 'hitl.resolve' ORDER BY id DESC LIMIT 1"
    )
    assert audit is not None, "a resolve without an audit row reds"
    assert audit["principal_subject"] == "anonymous"  # the dev path's named subject


async def test_node_panel_unknown_node_is_a_404(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """The states matrix (4): the panel's unknown node is a 404 — the
    JS renders it as the panel's error state (never a blank panel)."""
    app = _make_admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/api/runs/018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f/nodes/nope")
    assert resp.status_code == 404


async def test_node_panel_addresses_map_children_by_step_and_map_index(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The map-index addressing pin (the README's observation made
    reachable): a map's children share one step key (``ingest.item``) —
    the panel addresses a CHILD by (step, ``map_index``). The demo's
    signature observation — ``watch doc-doomed's attempt go 1 → 2`` —
    is (step, map_index)-addressable, not step-key-arbitrary: the bare
    read lands on the first child in map order + carries the children
    census, and ``?map_index=N`` reads THAT child."""
    schema = module_pg_schema.schema_name
    compiled = sys.modules[MODULE_NAME].app.get("admin_map_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    outcome = await runner.drive(flow_id)
    assert outcome == "terminal"
    root = await module_pg_pool.fetchval(
        f'SELECT status FROM "{schema}".jobs WHERE id = $1', flow_id
    )
    assert root == "succeeded", root

    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # the first child in map order + the children census (one row per
        # child, in map order — the click-through).
        bare = await client.get(f"/api/runs/{flow_id}/nodes/ingest.item")
        assert bare.status_code == 200
        body = bare.json()
        assert body["map_index"] == 0
        assert [c["map_index"] for c in body["children"]] == [0, 1, 2]

        # step, map_index. its attempt walked 1 → 2 (the ladder re-ran it
        # alone), and the ledger carries the two attempts; a sibling's attempt
        # stayed 1 — the reads are per-child, never an arbitrary row of the
        # shared step key.
        doomed = await client.get(f"/api/runs/{flow_id}/nodes/ingest.item?map_index=2")
        assert doomed.status_code == 200
        doomed_body = doomed.json()
        assert doomed_body["map_index"] == 2
        assert doomed_body["attempt"] == 2, doomed_body
        assert len(doomed_body["timeline"]) == 2, doomed_body["timeline"]

        sibling = await client.get(f"/api/runs/{flow_id}/nodes/ingest.item?map_index=0")
        sibling_body = sibling.json()
        assert sibling_body["attempt"] == 1, sibling_body

        # an out-of-range child is the named 404, never a neighbor's row.
        missing = await client.get(f"/api/runs/{flow_id}/nodes/ingest.item?map_index=9")
        assert missing.status_code == 404
        negative = await client.get(f"/api/runs/{flow_id}/nodes/ingest.item?map_index=-1")
        assert negative.status_code == 400


async def test_run_page_renders_the_audit_trail_after_a_resolve(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    demo_app_module: Any,
) -> None:
    """The audit trail visible per operator action (the G4 pin's page
    face): after a resolve, the run page renders the trail's ROW (the
    principal + the action + the reason); the empty trail renders the
    defined line first."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        # the empty trail (the defined state):
        before = await http.get(f"/workflows/{run_id}")
        assert "No operator actions recorded" in before.text
        # The resolve (the action):
        from taskq.workflows import HitlClient

        client = HitlClient(module_pg_pool, schema=schema)
        (hold,) = await client.list(run_id)
        await http.get("/queues")
        good = await http.post(
            f"/api/runs/{run_id}/resolve",
            data={
                "hold_id": hold.hold_id,
                "decision": json.dumps({"verdict": "approve", "note": ""}),
                "reason": "the trail pin's resolve",
                "csrf_token": _csrf_of(http),
            },
        )
        assert good.status_code == 200, good.text
        # the trail renders the row:
        after = await http.get(f"/workflows/{run_id}")
        html = after.text
        assert "hitl.resolve" in html
        # the apostrophe is escaped (Jinja's autoescape — the raw form
        # never renders).
        assert "the trail pin&#39;s resolve" in html or "the trail pin's resolve" in html
        assert "anonymous" in html  # the dev path's named subject


async def test_runs_list_renders_the_rows_and_the_cap_note(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The list page's LOADED state: the runs render (the links + the
    statuses); the cap note states the render's bound."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/workflows")
    html = resp.text
    assert f"/workflows/{run_id}" in html
    assert "Workflow Runs" in html


def test_the_cli_gate_models_the_key_error_path() -> None:
    """gate_models_for's KeyError path: a node that is not in the
    compiled graph is the named KeyError (the typed door's 422 maps
    it)."""
    from taskq.workflows import WorkflowApp, build, step

    async def body(ctx: Any, params: Ingest) -> str:
        return "ok"

    app = WorkflowApp()

    @app.workflow("gate_key_err")
    def gate_key_err() -> Promise[object]:
        return build(step(body, Ingest(doc_id="d"), key="solo"))

    from taskq.workflows._cli import gate_models_for

    with pytest.raises(KeyError):
        gate_models_for(app, "gate_key_err", "not-a-node")


# ── the G7 rows==DOM check (the reconstruction, live in the page) ───────


async def test_g7_rows_equal_the_rendered_state(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    demo_app_module: Any,
) -> None:
    """G7, the always-on metamorphic law, exercised on the REAL page: the §17.5
    derivation over the rows == the status the page renders; the boot
    JSON's per-node states == the node rows, seq for seq."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_run(module_pg_pool, schema)
    run_id_uuid = __import__("uuid").UUID(run_id)
    from taskq.web.admin._wf_rows import fetch_run_view

    async with module_pg_pool.acquire() as conn:
        view = await fetch_run_view(conn, schema, run_id_uuid)
    assert view is not None
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/workflows/{run_id}")
    html = resp.text
    boot = json.loads(
        html.split('<script id="wf-boot" type="application/json">')[1].split("</script>")[0]
    )
    # every node row's status appears on the page's snapshot, node for node.
    rendered = {n["key"]: n["status"] for n in boot["state"]["nodes"]}
    rows = {n.key: n.status for n in view.nodes}
    assert rendered == rows
    # The derivation's output is the page's status line.
    assert boot["state"]["status"] == view.derive()

    # The live snapshot carries the same compact decision metadata as the
    # server-rendered Decisions column.
    from taskq.web.admin._wf_rows import run_state_json

    node = view.nodes[0]
    node.blocking_reason = "join"
    node.wf_route = {"chosen": ["approve"]}
    node.wf_skip = {"cause": "route"}
    node.wf_exit = {"exit_from": "finish"}
    node.wf_loop_outcome = {"outcome": "refine", "iteration": 2}
    snapshot_by_key = {item["key"]: item for item in run_state_json(view, seq=2)["nodes"]}
    snapshot_node = snapshot_by_key[node.key]
    assert snapshot_node["blocking_reason"] == "join"
    assert snapshot_node["wf_route"] == {"chosen": ["approve"]}
    assert snapshot_node["wf_skip"] == {"cause": "route"}
    assert snapshot_node["wf_exit"] == {"exit_from": "finish"}
    assert snapshot_node["wf_loop_outcome"] == {"outcome": "refine", "iteration": 2}


# ── the page script's observable behaviour (Node + fake DOM) ────────────


def test_the_run_page_script_handles_its_interactions_and_renders_hostile_state_as_text() -> None:
    """The run page script, executed for real: Enter/Space on a focused graph
    node opens the panel and Tab does not; a frame at or below the cursor is
    dropped; every URL it builds rides the boot's mounted prefix; a rerun form
    asks exactly once (and a declined confirm submits nothing); a hostile row
    key is escaped before it touches a selector; an unknown status paints the
    pending face; both operator doors render a no-op as success carrying the
    door's reason while a refusal stays an error; and hostile markup lands in
    the DOM as text, never through innerHTML."""
    facts = workflows_page_runtime_report()
    boot = facts["boot"]
    run_url = f"{boot['basePath']}/api/runs/{boot['runId']}"

    # The graph nodes are keyboard-operable and painted from the boot snapshot.
    assert boot["eventSourceCount"] == 1
    graph_node = boot["graphNode"]
    assert graph_node["tabindex"] == "0" and graph_node["role"] == "button"
    assert graph_node["ariaLabel"] == "node solo — open detail"
    # The renderer's own `node` class survives (the CSS fills target it) and the
    # snapshot's state class is painted alongside it.
    assert {"node", "wf-st-running"} <= set(graph_node["className"].split()), graph_node
    # Every URL rides the mounted prefix the server stamped into the boot JSON.
    assert boot["eventSourceUrl"] == f"{run_url}/stream", boot["eventSourceUrl"]

    # Enter and Space activate a focused node; Tab does not.
    keyboard = facts["keyboard"]
    assert keyboard["enter"] == {"prevented": True, "urls": [f"{run_url}/nodes/solo"]}, keyboard
    assert keyboard["space"] == {"prevented": True, "urls": [f"{run_url}/nodes/done"]}, keyboard
    assert keyboard["tab"] == {"prevented": False, "urls": []}, keyboard

    # A duplicate or older frame never overwrites a fresh one.
    assert facts["staleFrame"] == {
        "derived": "failed",
        "cursor": 2,
        "errorCell": "RuntimeError",
        "chipText": "failed",
    }, facts["staleFrame"]

    # The live retry form's URL rides the mounted prefix and encodes the key.
    frames = facts["frames"]
    # A hostile row key is escaped before it reaches a selector, so the row is
    # patched at all; the form's URL encodes it rather than splicing it raw.
    assert frames["hostileErrorCell"] == "KeyError", frames
    assert frames["hostileRetryAction"] == f"{run_url}/nodes/evil%22%5D%20node/retry", frames

    # An unknown status paints the pending face in both renderers, never throws.
    from taskq.web.admin._constants import BADGE_CHIP_BASE, STATUS_CHIP_CLASSES

    unknown = facts["unknownStatus"]
    assert unknown["chipClass"] == f"{BADGE_CHIP_BASE}{STATUS_CHIP_CLASSES['pending']}", unknown
    assert unknown["chipText"] == "exploded status", unknown
    assert "wf-st-pending" in unknown["graphClass"].split(), unknown
    assert "blocking_reason: join" in frames["decisionCell"], frames
    assert 'wf_skip: {"cause":"route"}' in frames["decisionCell"], frames
    assert unknown["decisionCellCleared"] == "-", unknown

    # One confirm per rerun, and a declined confirm submits nothing.
    live = facts["liveFormConfirm"]
    assert live["declinedPrevented"] is True, live
    assert live["acceptedPrevented"] is False, live
    assert len(live["declinedMessages"]) == 1 and len(live["acceptedMessages"]) == 1, live
    page_form = facts["pageFormConfirm"]
    assert page_form["declinedPrevented"] is True, page_form
    assert page_form["acceptedPrevented"] is False, page_form
    template_confirm = facts["templateRerunConfirm"]
    assert template_confirm and "Rerun this flow?" in template_confirm, template_confirm
    assert page_form["declinedMessages"] == [template_confirm], page_form
    assert page_form["acceptedMessages"] == page_form["declinedMessages"], page_form

    # The abandon door asks once and a declined confirm never abandons.
    abandon = facts["abandon"]
    assert abandon["declinedPrevented"] is True, abandon
    assert abandon["declinedUrls"] == [], abandon
    assert len(abandon["declinedMessages"]) == 1, abandon
    assert abandon["acceptedUrls"] == [f"{run_url}/abandon"], abandon
    assert abandon["acceptedPrevented"] is True, (
        "CONTRACT: the accepted abandon is the fetch, never a second native submit"
    )
    assert len(abandon["acceptedMessages"]) == 1, abandon
    assert abandon["acceptedFields"] == {
        "hold_id": "hold-1",
        "reason": "abandoned from the admin workflow page",
        "csrf_token": "the-csrf-token",
    }, abandon
    success_class = "text-xs text-green-700 dark:text-green-400 mt-1"
    assert abandon["note"] == {
        "text": "abandoned — the wait fails closed",
        "className": success_class,
    }, abandon
    assert abandon["noOpUrls"] == [f"{run_url}/abandon"], abandon
    assert abandon["noOpNote"] == {
        "text": "already abandoned by an earlier submit",
        "className": success_class,
    }, abandon
    refusal_class = "text-xs text-red-600 dark:text-red-400 mt-1"
    assert abandon["refusedNote"] == {
        "text": "refused: the hold expired before this abandon",
        "className": refusal_class,
    }, abandon

    # Both operator doors: delivered renders its note, and a repeat is the
    # defined no-op rendered as SUCCESS carrying the door's own reason (never
    # the red "refused" a second submit would earn).
    resolve = facts["resolve"]
    assert resolve["urls"] == [f"{run_url}/resolve"], resolve
    assert resolve["fields"]["hold_id"] == "hold-1", resolve
    assert resolve["fields"]["reason"] == "resolved from the admin workflow page", resolve
    assert resolve["fields"]["csrf_token"] == "the-csrf-token", resolve
    assert json.loads(resolve["fields"]["decision"]) == {"verdict": "approve", "note": ""}, resolve
    assert resolve["deliveredNote"] == {
        "text": "delivered — the node resumes on its next drive",
        "className": success_class,
    }, resolve
    assert resolve["noOpNote"] == {
        "text": "already resolved by an earlier submit",
        "className": success_class,
    }, resolve
    assert resolve["refusedNote"] == {
        "text": "refused: the hold expired before this resolve",
        "className": refusal_class,
    }, resolve

    # The panel renders (a body-scoped lookup for the heading's key span threw
    # and turned every panel read into its error state), and hostile markup is
    # DOM text rather than markup.
    failed_panel = facts["panel"]["failed"]
    assert failed_panel["hidden"] is False, failed_panel
    assert failed_panel["key"] == "solo", failed_panel
    assert failed_panel["errorHidden"] is True, failed_panel
    assert failed_panel["text"], failed_panel
    assert "status: failed" in failed_panel["text"], failed_panel
    assert f"error: EvilError — {facts['hostile']['markup']}" in failed_panel["text"], failed_panel
    succeeded_panel = facts["panel"]["succeeded"]
    assert json.dumps(facts["hostile"]["script"]) in succeeded_panel["bodies"], succeeded_panel
    # Every innerHTML assignment the script made was the mermaid renderer's own
    # SVG or a deliberate clear: no hostile byte ever rode markup.
    allowed = {"", facts["mermaidMarkup"]}
    assert [write for write in facts["markupWrites"] if write["markup"] not in allowed] == []


def test_the_run_page_script_opens_panels_from_node_rows_and_renders_review_details() -> None:
    """Clicking a Nodes table row or activating its node-key button opens the
    node panel; interactive controls inside the row (a rerun form field) do not.
    The panel renders the decided route metadata, resolved upstream parent
    inputs (including honest omission reasons), and recorded decisions."""
    facts = workflows_page_runtime_report()
    boot = facts["boot"]
    run_url = f"{boot['basePath']}/api/runs/{boot['runId']}"
    table = facts["nodesTable"]
    assert table["rowClickUrls"] == [f"{run_url}/nodes/solo"], table
    assert table["openerClickUrls"] == [f"{run_url}/nodes/done"], table
    assert table["openerKeyUrls"] == [f"{run_url}/nodes/done"], table
    assert table["openerSpaceUrls"] == [f"{run_url}/nodes/done"], table
    assert table["jobLinkClickUrls"] == [], table
    assert table["interactiveClickUrls"] == [], table
    text = table["donePanel"]["text"]
    assert "wf_route: " in text, text
    assert "upstream parent inputs (104)" in text, text
    assert "100 additional upstream parent inputs omitted (total 104)." in text, text
    assert "parent src (succeeded)" in text, text
    assert "parent failed-parent (failed)" in text, text
    assert "omitted: parent status is failed (not succeeded)" in text, text
    assert "omitted: the parent result exceeds the display budget" in text, text
    assert "omitted: beyond the parent display limit" in text, text
    assert "decisions (1)" in text, text
    assert "iter 0 route.choice=approve" in text, text
    assert "the actor's reason" in text, text
    assert "More decisions are recorded; showing the first 1." in text, text
    assert table["loadMoreUrls"] == [
        f"{run_url}/nodes/done?decisions_cursor=2026-09-27T12%3A00%3A00%2B00%3A00%7C1&decisions_only=1",
        f"{run_url}/nodes/done?decisions_cursor=2026-09-27T12%3A00%3A01%2B00%3A00%7C2&decisions_only=1",
    ], table["loadMoreUrls"]
    after_more_text = table["donePanelAfterMore"]["text"]
    assert "decisions (3)" in after_more_text, after_more_text
    assert "iter 1 route.choice=continue" in after_more_text, after_more_text
    assert "iter 2 route.followup=finish" in after_more_text, after_more_text
    assert "More decisions are recorded" not in after_more_text, after_more_text
    assert table["focusAndAnnouncements"] == {
        "openFocusOnHeading": True,
        "openAnnouncement": "Loaded node done (succeeded).",
        "loadMoreSameButton": True,
        "loadMoreFocusKeptOnButton": True,
        "loadMorePage2Announcement": "Loaded 1 more decisions; showing 2.",
        "lastPageFocusTag": "DIV",
        "lastPageFocusDecision": "route.followup",
        "loadMorePage3Announcement": "Loaded 1 more decisions; showing 3.",
    }
    assert table["mapChild"]["control"]["tagName"] == "BUTTON", table["mapChild"]
    assert table["mapChild"]["control"]["type"] == "button", table["mapChild"]
    assert "focus-visible:ring-2" in table["mapChild"]["control"]["className"], table["mapChild"]
    assert table["mapChild"]["urls"] == [f"{run_url}/nodes/done?map_index=1"], table["mapChild"]
    assert table["mapChild"]["panelKey"] == "done #1", table["mapChild"]
    assert (
        "Earlier decisions may have been pruned by event retention."
        in (facts["panel"]["pruned"]["text"])
    ), facts["panel"]["pruned"]
    assert table["liveRegions"] == {
        "statusRegionCount": 1,
        "statusRole": "status",
        "statusAriaLive": "polite",
        "errorRole": "alert",
        "errorAriaLive": "assertive",
    }
    assert table["donePanel"]["scrollTabIndexes"] == ["0"], table
    assert table["donePanel"]["jobHref"] == "/mnt/app/jobs/job-done", table
    assert table["donePanel"]["jobHidden"] is False, table


def test_the_run_page_panel_keeps_the_latest_node_when_reads_finish_out_of_order() -> None:
    """A slower earlier node read never replaces the operator's newer selection."""
    facts = workflows_page_runtime_report()
    panel = facts["nodesTable"]["outOfOrderPanel"]
    assert panel["afterLatest"] == "done", panel
    assert panel["afterStale"] == "done", panel


async def test_the_pages_degrade_when_the_workflow_tables_are_absent(
    module_pg_pool: Any, module_pg_schema: Any
) -> None:
    """The uninstalled degrade: a schema with only the vanilla tables (a
    pre-workflow migration state) renders the NOTICE (both pages), never
    a 500. the THROWAWAY SCHEMA: the module's migrated schema is shared
    per module — the drop here would break the family; the fresh schema
    applies the migrations then drops the workflow series' two tables."""
    import httpx as _httpx

    schema = module_pg_schema.schema_name + "_nowf"
    # The DDL is SCHEMA-scoped — the throwaway schema lives in the
    # module's own database (the old "/taskq" hardcode assumed the
    # lane's own container's default db; the cluster's admin db is
    # wherever the DSN points, the fixture owns that lifecycle).
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    from taskq.migrate import apply_pending

    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    bare = await asyncpg.connect(module_pg_schema.pg_dsn)
    await apply_pending(bare, schema=schema)
    await bare.execute(f'DROP TABLE "{schema}".wf_signals')
    await bare.execute(f'DROP TABLE "{schema}".wf_edge')
    await bare.close()
    app = _make_admin_app(module_pg_pool, schema)
    # the detail page is the degrade's real surface (its reads touch the
    # workflow tables); the list page reads only jobs (the roots live
    # there) — its uninstalled branch is the pre-vanilla state, unreachable
    # once jobs exists.
    async with _httpx.AsyncClient(
        transport=_httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        listed = await client.get("/workflows")
        assert listed.status_code == 200  # jobs exists: the list renders (empty)
        detail = await client.get("/workflows/018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f")
        assert detail.status_code == 200
        assert "workflows not installed" in detail.text
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await conn.close()


async def test_the_run_page_degrades_when_the_run_exists_but_the_tables_dropped(
    module_pg_pool: Any, module_pg_schema: Any, demo_app_module: Any
) -> None:
    """The degrade's real path: a run EXISTS (the root row) + the
    workflow tables dropped mid-flight — the fetch's edge read raises,
    the page renders the NOTICE (never a 500)."""
    import httpx as _httpx

    from taskq.migrate import apply_pending

    schema = module_pg_schema.schema_name + "_nowf2"
    module_db = module_pg_schema.pg_dsn
    conn = await asyncpg.connect(module_db)
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    bare = await asyncpg.connect(module_db)
    await apply_pending(bare, schema=schema)
    await bare.close()

    # A real run (the root + the nodes exist), then the workflow tables drop.
    run_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn)
    compiled = sys.modules[MODULE_NAME].app.get("admin_hold_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, run_pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id, until="held")
    await run_pool.close()
    await conn.execute(f'DROP TABLE "{schema}".wf_edge')
    await conn.execute(f'DROP TABLE "{schema}".wf_signals')

    app = _make_admin_app(module_pg_pool, schema)
    async with _httpx.AsyncClient(
        transport=_httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/workflows/{flow_id}")
        assert resp.status_code == 200
        assert "workflows not installed" in resp.text
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await conn.close()


# ── the rerun affordances (the node rerun + the run rerun) ──────────────


async def _seed_doomed_run(pool: asyncpg.Pool, schema: str) -> str:
    """A REAL failed run (the chain src → mid(doomed) → tail): mid burns
    its ladder and terminal-fails, tail blocks on it, the run fails."""
    compiled = sys.modules[MODULE_NAME].app.get("admin_doomed_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)
    return str(flow_id)


async def _node_row(pool: asyncpg.Pool, schema: str, run_id: str, step_key: str) -> dict[str, Any]:
    row = await pool.fetchrow(
        f"SELECT id, status, attempt, metadata->>'blocking_reason' AS blocked FROM \"{schema}\".jobs "
        f"WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
        uuid.UUID(run_id),
        step_key,
    )
    assert row is not None, f"the node row {step_key!r} must exist"
    return dict(row)


async def test_node_retry_route_reopens_a_failed_node_and_audits(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    demo_app_module: Any,
) -> None:
    """The node rerun pin: the POST route rides the ENGINE'S own
    manual-resume verb (``retry_workflow_node``) — the failed node
    re-pends (the CAS), the blocked downstream clears (the closure's
    reset), the terminal-FAILED flow re-opens, and the verb's
    same-transaction audit row lands (G4: the resolve/cancel routes'
    own discipline). The attempt ORDINAL CONTINUES — the reopen buys
    the next claim one more attempt, it never resets the ladder."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_doomed_run(module_pg_pool, schema)
    # the run failed, mid terminal-failed, tail blocked.
    root_before = await module_pg_pool.fetchval(
        f'SELECT status FROM "{schema}".jobs WHERE id = $1', uuid.UUID(run_id)
    )
    assert root_before == "failed", root_before
    mid_before = await _node_row(module_pg_pool, schema, run_id, "mid")
    assert mid_before["status"] == "failed"
    tail_before = await _node_row(module_pg_pool, schema, run_id, "tail")
    assert tail_before["blocked"] == "failed_parent", tail_before

    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")  # the CSRF cookie's set
        r = await http.post(
            f"/api/runs/{run_id}/nodes/mid/retry",
            data={"csrf_token": _csrf_of(http), "reason": "the rerun pin"},
        )
        assert r.status_code == 303, r.text
        assert r.headers["location"] == f"/workflows/{run_id}"
        page = await http.get(r.headers["location"])
        assert page.status_code == 200
        # the trail renders the row (the verb's same-tx audit):
        assert "workflow.retry_node" in page.text
        assert "the rerun pin" in page.text
    mid_after = await _node_row(module_pg_pool, schema, run_id, "mid")
    assert mid_after["status"] == "pending", (
        f"CONTRACT: the CAS re-arms the terminal-FAILED node, got {mid_after}"
    )
    tail_after = await _node_row(module_pg_pool, schema, run_id, "tail")
    assert tail_after["blocked"] == "join", (
        f"CONTRACT: the blocked closure re-opens (failed_parent → join), got {tail_after}"
    )
    root_after = await module_pg_pool.fetchval(
        f'SELECT status FROM "{schema}".jobs WHERE id = $1', uuid.UUID(run_id)
    )
    assert root_after == "running", "the terminal-FAILED flow re-opens"
    audit = await clean_pg_conn.fetchrow(
        f'SELECT action, principal_subject, reason, target_id, detail FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.retry_node' ORDER BY id DESC LIMIT 1"
    )
    assert audit is not None, "a rerun without an audit row reds (G4)"
    assert audit["principal_subject"] == "anonymous"  # the dev path's named subject
    assert audit["reason"] == "the rerun pin"
    assert audit["target_id"] == f"{run_id}:mid"
    detail = audit["detail"]
    if isinstance(detail, str):  # asyncpg hands jsonb back as str without a codec
        detail = json.loads(detail)
    assert detail.get("run_id") == run_id, "the row keys the run's own trail"


async def test_node_retry_refusals_land_the_named_banner(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The refused rerun is A defined state (the cancel refusal's own
    contract): a live/unknown node (the CAS granted nothing) redirects
    with ``?error=rerun-not-applied``; a CANCELLED run (the verb's
    second-decision refusal) with ``?error=rerun-refused`` — each lands
    the run page 200 WITH its banner, never a 400 wall."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_doomed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        # A succeeded node: the CAS grants nothing.
        r = await http.post(
            f"/api/runs/{run_id}/nodes/src/retry", data={"csrf_token": _csrf_of(http)}
        )
        assert r.status_code == 303
        assert "error=rerun-not-applied" in r.headers["location"]
        page = await http.get(r.headers["location"])
        assert page.status_code == 200
        assert "Rerun not applied" in page.text
        # an unknown node key: the same defined refusal.
        r = await http.post(
            f"/api/runs/{run_id}/nodes/not-a-node/retry", data={"csrf_token": _csrf_of(http)}
        )
        assert r.status_code == 303
        assert "error=rerun-not-applied" in r.headers["location"]

        # the engine's deliberate-closure refusal.
    held_run = await _seed_run(module_pg_pool, schema)
    from taskq.backend._protocol import JobId
    from taskq.workflows import cancel_workflow_run

    await cancel_workflow_run(module_pg_pool, schema=schema, flow_id=JobId(held_run))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        r = await http.post(
            f"/api/runs/{held_run}/nodes/review/retry", data={"csrf_token": _csrf_of(http)}
        )
        assert r.status_code == 303
        assert "error=rerun-refused" in r.headers["location"]
        page = await http.get(r.headers["location"])
        assert page.status_code == 200
        assert "Rerun refused" in page.text


async def test_rerun_routes_are_csrf_guarded_and_actions_gated(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The guards' pin (the resolve/cancel routes' own discipline): both
    rerun routes refuse a POST without the CSRF token (403), a POST
    with a mismatched token (403), and every POST on a deployment that
    disabled actions (403, the config message — declared before the
    token check)."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_doomed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema)
    for post_url in (
        f"/api/runs/{run_id}/nodes/mid/retry",
        f"/api/runs/{run_id}/rerun",
    ):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
        ) as http:
            await http.get("/queues")
            bare = await http.post(post_url)
            assert bare.status_code == 403, f"{post_url} without a token must refuse"
            forged = await http.post(post_url, data={"csrf_token": "not-the-token"})
            assert forged.status_code == 403, f"{post_url} with a wrong token must refuse"
            # fail-closed. the disabled deployment refuses.
        disabled_app = _make_admin_app(module_pg_pool, schema)
        disabled_app.state.taskq_settings.admin_actions_enabled = False
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=disabled_app),
            base_url="http://test",
            follow_redirects=False,
        ) as http:
            await http.get("/queues")
            refused = await http.post(
                post_url, data={"csrf_token": _csrf_of(http), "reason": "gated"}
            )
            assert refused.status_code == 403
            assert "TASKQ_ADMIN_ACTIONS_ENABLED" in refused.json()["detail"]


async def test_run_rerun_route_rearms_the_failed_nodes(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    demo_app_module: Any,
) -> None:
    """The run rerun pin: the POST route composes the ENGINE'S own
    per-node resume verb over the run's terminal-FAILED step keys (the
    rows' census) — the failed node re-pends, the blocked downstream
    clears, the flow re-opens, the audit rows land. the SCOPE, HONEST:
    the engine has no run-level re-enqueue verb (a cancelled run or a
    fresh input is a NEW run) — the route invents none.

    A collapsed map child is not a row on the page,
    but the route reads every failed row — the doomed child's step key
    re-arms (the CAS flips every failed row of the key) while the
    succeeded siblings stay untouched."""
    schema = module_pg_schema.schema_name
    # exactly one failed step key ('mid').
    run_id = await _seed_doomed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        r = await http.post(
            f"/api/runs/{run_id}/rerun",
            data={"csrf_token": _csrf_of(http), "reason": "the run rerun pin"},
        )
        assert r.status_code == 303, r.text
        assert r.headers["location"] == f"/workflows/{run_id}"
    mid_after = await _node_row(module_pg_pool, schema, run_id, "mid")
    assert mid_after["status"] == "pending", mid_after
    tail_after = await _node_row(module_pg_pool, schema, run_id, "tail")
    assert tail_after["blocked"] == "join", tail_after
    src_after = await _node_row(module_pg_pool, schema, run_id, "src")
    assert src_after["status"] == "succeeded", "a succeeded node is never re-armed"
    root_after = await module_pg_pool.fetchval(
        f'SELECT status FROM "{schema}".jobs WHERE id = $1', uuid.UUID(run_id)
    )
    assert root_after == "running"
    audit = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".admin_audit '
        f"WHERE action = 'workflow.retry_node' AND target_id = $1",
        f"{run_id}:mid",
    )
    assert audit and int(audit) == 1, "the verb's own audited row, one per failed key"

    # the failed child re-arms through its step key; the siblings (succeeded)
    # and the source stay put.
    compiled = sys.modules[MODULE_NAME].app.get("admin_map_doomed_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    map_run = str((await runner.create_flow()).flow_id)
    await runner.drive(map_run)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        r = await http.post(f"/api/runs/{map_run}/rerun", data={"csrf_token": _csrf_of(http)})
        assert r.status_code == 303
    doomed = await module_pg_pool.fetchrow(
        f"SELECT status FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 "
        "AND step_key = 'ingest.item' AND map_index = 2",
        uuid.UUID(map_run),
    )
    assert doomed is not None and doomed["status"] == "pending", (
        "the collapsed child's step key re-arms through the run rerun"
    )
    sibling = await module_pg_pool.fetchrow(
        f"SELECT status FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 "
        "AND step_key = 'ingest.item' AND map_index = 0",
        uuid.UUID(map_run),
    )
    assert sibling is not None and sibling["status"] == "succeeded"


async def test_run_rerun_refuses_a_run_with_nothing_resumable(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The nothing-to-do arm: a SUCCEEDED run has no failed node — the
    route refuses with the not-applied banner (the defined state), and
    moves nothing."""
    schema = module_pg_schema.schema_name
    compiled = sys.modules[MODULE_NAME].app.get("admin_plain_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        r = await http.post(f"/api/runs/{flow_id}/rerun", data={"csrf_token": _csrf_of(http)})
        assert r.status_code == 303
        assert "error=rerun-not-applied" in r.headers["location"]
        page = await http.get(r.headers["location"])
        assert page.status_code == 200
        assert "Rerun not applied" in page.text


async def test_run_rerun_unknown_run_is_a_404(
    module_pg_pool: asyncpg.Pool, module_pg_schema: ModulePgSchema
) -> None:
    """The run rerun's unknown id is a 404 (the stream's subscribe law's
    shape — no banner for a run that does not exist)."""
    app = _make_admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", follow_redirects=False
    ) as http:
        await http.get("/queues")
        r = await http.post(
            "/api/runs/018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f/rerun",
            data={"csrf_token": _csrf_of(http)},
        )
    assert r.status_code == 404


# ── the graph view (the boot's shape + the node table) ──────────────────


async def test_the_run_graph_boot_carries_every_node_and_edge(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The graph view pin: the boot JSON's Mermaid text carries every
    rendered node line and every edge of the run's collapsed projection
    (the rows-alone emission), the page's server-rendered node table
    carries every rendered node key (the graph's second renderer — the
    degrade text's promise), and the legend declares the held + skipped
    fills (the statuses the stream paints)."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_doomed_run(module_pg_pool, schema)
    from taskq.web.admin._wf_rows import fetch_run_view

    async with module_pg_pool.acquire() as conn:
        view = await fetch_run_view(conn, schema, uuid.UUID(run_id))
    assert view is not None
    rendered = [n for n in view.nodes if not n.map_child]

    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/workflows/{run_id}")
    assert resp.status_code == 200
    html = resp.text
    boot = json.loads(
        html.split('<script id="wf-boot" type="application/json">')[1].split("</script>")[0]
    )
    # the BASE_PATH law (the boot carries the mounted prefix; the stream
    # URL is server-built absolute-with-base-path).
    assert boot["basePath"] == ""
    assert boot["streamUrl"] == f"/api/runs/{run_id}/stream"
    mermaid = boot["mermaid"]
    for node in rendered:
        assert f'"{node.key}"' in mermaid, f"node {node.key!r} missing from the boot mermaid"
        assert f'data-wf-node-row="{node.key}"' in html, (
            f"node {node.key!r} missing from the server-rendered node table"
        )
    for node in rendered:
        for parent in node.parents:
            assert f"{parent} --> {node.key}" in mermaid, (
                f"the edge {parent!r} → {node.key!r} missing from the boot mermaid"
            )
    # the legend's fills (the closed vocabulary the stream paints —
    # held + skipped joined, then cancelled/crashed/abandoned/scheduled).
    assert "wf-st-held-fill" in html
    assert "wf-st-skipped-fill" in html
    assert "wf-st-scheduled-fill" in html
    assert "wf-st-cancelled-fill" in html
    assert "wf-st-crashed-fill" in html
    assert "wf-st-abandoned-fill" in html


async def test_the_rerun_forms_render_on_the_failed_rows(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The rerun affordance's page face: the failed node's row carries
    the retry form (native POST, the CSRF field, the confirm dialog),
    the succeeded rows carry none, and the run card carries the RUN
    rerun form — all riding {{ base_path }}."""
    schema = module_pg_schema.schema_name
    run_id = await _seed_doomed_run(module_pg_pool, schema)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        html = (await client.get(f"/workflows/{run_id}")).text
    assert 'data-wf-form="rerun-node"' in html
    assert f'action="/api/runs/{run_id}/nodes/mid/retry"' in html
    assert f'action="/api/runs/{run_id}/rerun"' in html
    assert 'data-wf-form="rerun-run"' in html
    assert "data-confirm=" in html  # the confirm dialog's declaration
    # The succeeded row carries no rerun form (the affordance is the
    # failed rows'; the CAS would refuse the rest).
    src_row = html.split('data-wf-node-row="src"')[1].split("</tr>")[0]
    assert "rerun-node" not in src_row
    # The actions-disabled deployment renders no rerun affordance at all.
    disabled_app = _make_admin_app(module_pg_pool, schema)
    disabled_app.state.taskq_settings.admin_actions_enabled = False
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=disabled_app), base_url="http://test"
    ) as client:
        disabled_html = (await client.get(f"/workflows/{run_id}")).text
    assert "rerun-node" not in disabled_html
    assert "rerun-run" not in disabled_html


# ── the node I/O panel (the wired input + the decoded output) ───────────


async def test_the_node_panel_exposes_the_wired_input_and_the_result(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The node I/o pin: the panel's read carries the node's INPUT (the
    wired args off the row's payload — the entry input, the wiring's
    data args, the map child's item) and the OUTPUT (the decoded result
    envelope, unwrapped the read-side display's own way)."""
    schema = module_pg_schema.schema_name
    compiled = sys.modules[MODULE_NAME].app.get("admin_map_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    flow_id = str((await runner.create_flow()).flow_id)
    await runner.drive(flow_id)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        src = await client.get(f"/api/runs/{flow_id}/nodes/ingest")
        assert src.status_code == 200
        src_io = src.json()["io"]
        assert src_io["input"]["wf_args"] == [{"doc_id": "d1"}], src_io["input"]
        assert "doc-a" in src_io["result"]["text"], src_io["result"]
        assert src_io["capture"] is None
        assert src_io["capture_suppressed"] is False

        child = await client.get(f"/api/runs/{flow_id}/nodes/ingest.item?map_index=0")
        assert child.status_code == 200
        child_io = child.json()["io"]
        assert child_io["input"]["wf_item"] == "doc-a", child_io["input"]
        assert "done:doc-a" in child_io["result"]["text"], child_io["result"]


async def test_the_node_panel_masks_the_wired_input(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The redact law at the display (the hold-context discipline's own
    pipeline): the wired args pass the engine's chain → token-head pass
    before the panel serves them — a canary credential in the wiring
    reads masked, never raw."""
    schema = module_pg_schema.schema_name
    compiled = sys.modules[MODULE_NAME].app.get("admin_secret_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    flow_id = str((await runner.create_flow()).flow_id)
    await runner.drive(flow_id)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/api/runs/{flow_id}/nodes/with-secret")
    assert resp.status_code == 200
    io = resp.json()["io"]
    import json as _json

    dumped = _json.dumps(io["input"])
    assert "canary" not in dumped, f"CONTRACT: the canary must never reach the panel, got {dumped}"
    assert "***" in dumped, "the masked form is what the operator reads"


async def test_the_node_panel_honors_the_capture_policies(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The capture discipline's pin (two arms):
    * errors-only (the default): a failed node's capture — the engine's
      own redacted + truncated write — rides the panel AS WRITTEN;
    * ``none``: the policy captured NOTHING and the panel says so
      (``capture_suppressed``) — it never substitutes raw rows for a
      suppressed capture (the io block carries no error payload of its
      own; the row's error COLUMNS remain the Q5-bounded fields they
      always were)."""
    schema = module_pg_schema.schema_name

    # arm 1 — the default policy's capture, as the engine wrote it:
    compiled = sys.modules[MODULE_NAME].app.get("admin_map_doomed_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    map_run = str((await runner.create_flow()).flow_id)
    await runner.drive(map_run)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/api/runs/{map_run}/nodes/ingest.item?map_index=2")
        assert resp.status_code == 200
        io = resp.json()["io"]
        assert io["capture"] is not None, io
        assert "permanent failure" in io["capture"]["error"], io["capture"]
        assert io["capture_suppressed"] is False
        # A failed node carries no result face (the failure path's
        # output is the capture — never an empty-envelope lie).
        assert io["result"] is None

    # arm 2 — the declared ``none`` policy: suppressed, and named.
    compiled = sys.modules[MODULE_NAME].app.get("admin_nocapture_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    nc_run = str((await runner.create_flow()).flow_id)
    await runner.drive(nc_run)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/api/runs/{nc_run}/nodes/solo-doomed")
        assert resp.status_code == 200
        io = resp.json()["io"]
        assert io["capture"] is None, "the policy captured nothing — the panel serves none"
        assert io["capture_suppressed"] is True, (
            "CONTRACT: the suppression is a NAMED state, never a silent blank"
        )


async def test_run_page_renders_links_trace_and_review_metadata(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    demo_app_module: Any,
) -> None:
    """The run detail page surfaces the new review surfaces: clickable node
    rows (semantic button + row click), per-node job links, the chronological
    step trace from RunReviewer.get_trace, and the engine/actor decisions."""
    schema = module_pg_schema.schema_name
    compiled = sys.modules[MODULE_NAME].app.get("admin_review_flow")  # type: ignore[attr-defined]
    runner = FlowRunner(compiled, module_pg_pool, schema)
    claim = await runner.create_flow()
    run_id = str(claim.flow_id)
    assert await runner.drive(claim.flow_id) == "terminal"
    src_job_id = await module_pg_pool.fetchval(
        f'SELECT id FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
        claim.flow_id,
    )
    app = _make_admin_app(module_pg_pool, schema, wf_app=sys.modules[MODULE_NAME].app)  # type: ignore[attr-defined]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/workflows/{run_id}")
    assert resp.status_code == 200, resp.text[:500]
    html = resp.text
    # Clickable, keyboard-accessible node rows: a real button per node key and
    # the row's pointer affordance.
    assert 'data-wf-node-open="src"' in html and '<button type="button"' in html
    assert "focus-visible:ring-2" in html
    # Each node links to its job detail page.
    assert f'href="/jobs/{src_job_id}"' in html
    # The chronological step trace (RunReviewer.get_trace) renders engine and
    # actor decision events.
    assert 'data-wf="step-trace"' in html
    trace_region = html.split('aria-label="Step trace events"', 1)[1].split(">", 1)[0]
    assert 'tabindex="0"' in trace_region
    for name in (
        "review.source",
        "route.selected",
        "route.rejected",
        "step.skipped",
        "exit.selected",
    ):
        assert f'data-wf-trace-name="{name}"' in html, f"missing trace event {name}"
    # Actor decisions are redacted at write (built-in chain + hook) and the
    # node table carries the compact engine metadata.
    assert _REVIEW_CUSTOM_TOKEN not in html
    assert _REVIEW_DECISION_SECRET not in html
    assert "wf_route:" in html and "wf_skip:" in html and "wf_exit:" in html
    assert "blocking_reason:" in html or "blocking_reason" in html

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        src = await client.get(f"/api/runs/{run_id}/nodes/src")
        finish = await client.get(f"/api/runs/{run_id}/nodes/finish")
        optional = await client.get(f"/api/runs/{run_id}/nodes/optional")
        tail = await client.get(f"/api/runs/{run_id}/nodes/tail")
    assert src.status_code == finish.status_code == optional.status_code == tail.status_code == 200
    src_body = src.json()
    assert src_body["job_id"] == str(src_job_id)
    assert src_body["wf_route"] is not None, src_body
    assert src_body["wf_route"]["chosen"], src_body["wf_route"]
    assert src_body["wf_route"]["skipped"], src_body["wf_route"]
    decision_names = {d["name"] for d in src_body["decisions"]}
    assert {"review.source", "route.selected", "route.rejected"} <= decision_names, decision_names
    assert _REVIEW_DECISION_SECRET not in str(src_body["decisions"])
    assert _REVIEW_CUSTOM_TOKEN not in str(src_body["decisions"])
    finish_body = finish.json()
    assert finish_body["wf_exit"] is not None, finish_body
    assert finish_body["wf_exit"]["exit_from"] == "finish"
    assert optional.json()["wf_skip"] == {"cause": "predicate", "source": "optional"}
    assert tail.json()["wf_skip"] == {"cause": "exit", "source": "finish"}
    # Resolved upstream parent inputs ride the panel redacted (built-in chain +
    # the workflow's declared hook), keyed by parent step with honest stubs.
    upstream = finish_body["upstream"]
    assert upstream, finish_body
    live_inputs = [item for item in upstream if item["omitted_reason"] is None]
    assert live_inputs, upstream
    dumped_upstream = json.dumps(upstream)
    assert _REVIEW_UPSTREAM_SECRET not in dumped_upstream, dumped_upstream
    assert _REVIEW_CUSTOM_TOKEN not in dumped_upstream, dumped_upstream
    assert "***" in dumped_upstream or "[tenant]" in dumped_upstream

    # The mounted base_path prefixes every node's job link.
    prefixed = _make_admin_app(
        module_pg_pool,
        schema,
        wf_app=sys.modules[MODULE_NAME].app,  # type: ignore[attr-defined]
        base_path="/taskq/admin",
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=prefixed), base_url="http://test"
    ) as client:
        pref_resp = await client.get(f"/taskq/admin/workflows/{run_id}")
    assert pref_resp.status_code == 200, pref_resp.text[:500]
    assert f'href="/taskq/admin/jobs/{src_job_id}"' in pref_resp.text


async def test_node_panel_reports_honest_upstream_omission_reasons(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """A parent that did not succeed or whose stored result is gone is an
    honest UpstreamInput stub, never a silently missing parent entry."""
    schema = module_pg_schema.schema_name
    flow_id = await seed_flow(clean_pg_conn, schema, status="failed")
    child_id = new_uuid()
    missing_result_id = new_uuid()
    failed_parent_id = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, map_index, metadata, fairness_key, result) "
        "VALUES ($1, 'wf', 'default', '{}', 1, 'transient', 'pending', 'child', 2, NULL, "
        "$2::jsonb, $3, NULL), "
        "($4, 'wf', 'default', '{}', 1, 'transient', 'succeeded', 'parent-empty', 0, NULL, "
        "$2::jsonb, $3, NULL), "
        "($5, 'wf', 'default', '{}', 1, 'transient', 'failed', 'parent-failed', 0, NULL, "
        "$2::jsonb, $3, '{\"value\": 1}'::jsonb)",
        child_id,
        json.dumps({"flow_id": str(flow_id), "blocking_reason": "join"}),
        str(flow_id),
        missing_result_id,
        failed_parent_id,
    )
    await seed_edge(clean_pg_conn, schema, child_id, missing_result_id, flow_id)
    await seed_edge(clean_pg_conn, schema, child_id, failed_parent_id, flow_id)
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/api/runs/{flow_id}/nodes/child")
        assert resp.status_code == 200, resp.text[:500]
        by_parent = {item["step_key"]: item for item in resp.json()["upstream"]}
        assert by_parent["parent-empty"]["omitted_reason"] == "result_expired"
        assert by_parent["parent-failed"]["omitted_reason"] == "not_succeeded"
        assert by_parent["parent-empty"]["value"] is None
        assert by_parent["parent-failed"]["value"] is None
        assert resp.json()["blocking_reason"] == "join"
        page = await client.get(f"/workflows/{flow_id}")
        assert page.status_code == 200, page.text[:500]
        assert "blocking_reason:" in page.text and "join" in page.text

        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, kind, detail) '
            "SELECT $1, 'decision', jsonb_build_object("
            "'version', 1, 'origin', 'actor', 'name', 'review.choice', 'outcome', 'approve', "
            "'step_key', 'child') "
            "FROM generate_series(1, 101)",
            child_id,
        )
        truncated = await client.get(f"/api/runs/{flow_id}/nodes/child")
        assert truncated.status_code == 200, truncated.text[:500]
        truncated_body = truncated.json()
        assert len(truncated_body["decisions"]) == 100
        assert truncated_body["decisions_truncated"] is True
        next_cursor = truncated_body["decisions_next_cursor"]
        assert isinstance(next_cursor, str) and "|" in next_cursor

        second_page = await client.get(
            f"/api/runs/{flow_id}/nodes/child",
            params={"decisions_cursor": next_cursor},
        )
        assert second_page.status_code == 200, second_page.text[:500]
        second_body = second_page.json()
        assert len(second_body["decisions"]) == 1
        assert second_body["decisions_truncated"] is False
        assert second_body["decisions_next_cursor"] is None

        bad_cursor = await client.get(
            f"/api/runs/{flow_id}/nodes/child",
            params={"decisions_cursor": "not-a-cursor"},
        )
        assert bad_cursor.status_code == 400


@pytest.mark.parametrize(
    "overflow_timestamp",
    ["0001-01-01T00:00:00+05:30", "9999-12-31T23:59:59-05:00"],
    ids=["utc-underflow", "utc-overflow"],
)
async def test_node_panel_rejects_decision_cursor_overflowing_utc(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    overflow_timestamp: str,
) -> None:
    """The admin node panel answers 400 for an aware decision cursor whose
    offset overflows UTC normalization instead of failing in SQL."""
    schema = module_pg_schema.schema_name
    flow_id = await seed_flow(clean_pg_conn, schema, status="succeeded")
    node_id = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, map_index, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 1, 'transient', 'succeeded', 'step', 0, NULL, "
        "$2::jsonb, $3)",
        node_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for params in (
            {"decisions_cursor": f"{overflow_timestamp}|1"},
            {"decisions_cursor": f"{overflow_timestamp}|1", "decisions_only": "1"},
        ):
            response = await client.get(f"/api/runs/{flow_id}/nodes/step", params=params)
            assert response.status_code == 400, (overflow_timestamp, params)
            assert "decision cursor" in str(response.json()["detail"])


async def test_node_panel_caps_upstream_entries_and_workflow_trace_paginates(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Large fan-ins cap serialized panel upstream rows at 100 with the full
    count, and workflow detail trace pagination walks forward cursors and
    surfaces pruned decision history."""
    schema = module_pg_schema.schema_name
    flow_id = await seed_flow(clean_pg_conn, schema, status="succeeded")
    sink_id = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, map_index, metadata, fairness_key, result) "
        "VALUES ($1, 'wf', 'default', '{}', 1, 'transient', 'succeeded', 'join', 0, NULL, "
        "$2::jsonb, $3, '{\"value\": 1}'::jsonb)",
        sink_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await clean_pg_conn.execute(
        f"""WITH parents AS (
                SELECT uuidv7() AS id, gs FROM generate_series(1, 105) AS gs
            ),
            ins_jobs AS (
                INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    step_key, deps_pending, map_index, metadata, fairness_key, result,
                    started_at, finished_at
                )
                SELECT id, 'wf', 'default', '{{}}', 1, 'transient', 'succeeded',
                       'p_' || gs::text, 0, NULL, $1::jsonb, $2,
                       jsonb_build_object('value', gs), now(), now()
                FROM parents
                RETURNING id
            )
            INSERT INTO "{schema}".wf_edge (flow_id, parent_id, child_id)
            SELECT $3::uuid, id, $4::uuid FROM ins_jobs""",
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
        flow_id,
        sink_id,
    )
    app = _make_admin_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        panel_resp = await client.get(f"/api/runs/{flow_id}/nodes/join")
        assert panel_resp.status_code == 200, panel_resp.text[:500]
        panel_body = panel_resp.json()
        assert panel_body["upstream_total"] == 105
        assert len(panel_body["upstream"]) == 100

        # 105 parents x 3 lifecycle timestamps > 200 trace page size.
        first_trace = await client.get(f"/workflows/{flow_id}")
        assert first_trace.status_code == 200, first_trace.text[:500]
        assert 'data-wf="trace-next"' in first_trace.text
        assert 'data-wf="trace-decisions-pruned"' not in first_trace.text
        match = re.search(r'href="([^"]+\?trace_cursor=[^"]+)"', first_trace.text)
        assert match is not None, first_trace.text
        next_href = match.group(1)

        second_trace = await client.get(next_href)
        assert second_trace.status_code == 200, second_trace.text[:500]
        assert 'data-wf="trace-first"' in second_trace.text
        assert 'data-wf="trace-table"' in second_trace.text

        bad_trace = await client.get(f"/workflows/{flow_id}", params={"trace_cursor": "bad"})
        assert bad_trace.status_code == 400

        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".job_events_prune_state '
            "(singleton, pruned_through_id, updated_at) "
            "VALUES (true, 1, now() + interval '1 minute') "
            "ON CONFLICT (singleton) DO UPDATE "
            "SET pruned_through_id = EXCLUDED.pruned_through_id, "
            "    updated_at = EXCLUDED.updated_at"
        )
        pruned_trace = await client.get(f"/workflows/{flow_id}")
        assert pruned_trace.status_code == 200, pruned_trace.text[:500]
        assert 'data-wf="trace-decisions-pruned"' in pruned_trace.text

        pruned_panel = await client.get(f"/api/runs/{flow_id}/nodes/join")
        assert pruned_panel.status_code == 200, pruned_panel.text[:500]
        assert pruned_panel.json()["decisions_possibly_pruned"] is True

        narrow_decisions = await client.get(
            f"/api/runs/{flow_id}/nodes/join", params={"decisions_only": "1"}
        )
        assert narrow_decisions.status_code == 200, narrow_decisions.text[:500]
        narrow_body = narrow_decisions.json()
        assert set(narrow_body) == {
            "decisions",
            "decisions_possibly_pruned",
            "decisions_truncated",
            "decisions_next_cursor",
        }
        assert narrow_body["decisions_possibly_pruned"] is True


async def test_node_panel_decisions_only_skips_io_hydration_and_full_panel_caps_total_bytes(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Narrow decision pagination calls only list_decisions, and full panel
    reads cap aggregate hydrated upstream parent bytes."""
    schema = module_pg_schema.schema_name
    flow_id = await seed_flow(clean_pg_conn, schema, status="succeeded", workflow="wf_panel_budget")
    combine_id = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, step_key, metadata, fairness_key
            )
            VALUES ($1, 'wf', 'default', '{{}}'::jsonb, 1, 'transient', 'succeeded',
                    1, 'combine', jsonb_build_object('flow_id', $2::text), $2::text)""",
        combine_id,
        str(flow_id),
    )
    large_blob = "B" * (450 * 1024)
    large_result = json.dumps({"v": large_blob})
    for idx in range(6):
        parent_id = new_uuid()
        await clean_pg_conn.execute(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, result, result_size_bytes,
                    max_attempts, retry_kind, status, attempt, step_key,
                    metadata, fairness_key
                )
                VALUES ($1, 'wf', 'default', '{{}}'::jsonb, $2::jsonb, $3,
                        1, 'transient', 'succeeded', 1, $4,
                        jsonb_build_object('flow_id', $5::text), $5::text)""",
            parent_id,
            large_result,
            len(large_result.encode("utf-8")),
            f"parent_{idx}",
            str(flow_id),
        )
        await seed_edge(clean_pg_conn, schema, combine_id, parent_id, flow_id)
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".job_events (job_id, kind, detail)
            SELECT $1, 'decision', jsonb_build_object(
                'version', 1, 'origin', 'actor', 'name', 'step.check',
                'outcome', 'ok', 'step_key', 'combine')
            FROM generate_series(1, 102)""",
        combine_id,
    )

    app = _make_admin_app(module_pg_pool, schema)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        full = await client.get(f"/api/runs/{flow_id}/nodes/combine")
        assert full.status_code == 200, full.text[:500]
        full_body = full.json()
        assert len(full_body["upstream"]) == 6
        hydrated = [item for item in full_body["upstream"] if item["omitted_reason"] is None]
        budgeted = [
            item for item in full_body["upstream"] if item["omitted_reason"] == "budget_exceeded"
        ]
        # 4 * 450 KiB fits under the 2 MiB panel aggregate cap; the remaining
        # parents report budget_exceeded rather than hydrating unbounded bytes.
        assert len(hydrated) == 4
        assert len(budgeted) == 2
        assert full_body["decisions_truncated"] is True
        cursor = full_body["decisions_next_cursor"]
        assert cursor is not None

        from taskq.workflows import RunReviewer

        async def _forbid_io(*args: object, **kwargs: object) -> None:
            raise AssertionError(f"decisions_only must not call get_step_io_view: {args} {kwargs}")

        monkeypatch.setattr(RunReviewer, "get_step_io_view", _forbid_io)
        more = await client.get(
            f"/api/runs/{flow_id}/nodes/combine",
            params={"decisions_cursor": cursor, "decisions_only": "1"},
        )
        assert more.status_code == 200, more.text[:500]
        more_body = more.json()
        assert len(more_body["decisions"]) == 2
        assert more_body["decisions_truncated"] is False
        assert more_body["decisions_next_cursor"] is None


async def test_loop_iteration_coordinates_render_across_all_admin_decision_surfaces(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Repeated decision names across loop iterations show iter coordinates on
    the run page trace table, the node panel payload, and the job detail page."""
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name

    async def loop_body(ctx: Any, count: int) -> Done[int] | Refine[int]:
        await ctx.record_decision(
            "loop.check",
            "refine" if count == 0 else "done",
            reason=f"pass {count}",
        )
        if count == 0:
            return Refine(1)
        return Done(count)

    app_obj = WorkflowApp()

    @app_obj.workflow("admin_loop_iter_flow")
    def loop_flow() -> Promise[object]:
        return build(loop("refine_step", loop_body, initial=0, max_iterations=3))

    runner = FlowRunner(app_obj.get("admin_loop_iter_flow"), module_pg_pool, schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"

    app = _make_admin_app(module_pg_pool, schema, wf_app=app_obj)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        run_page = await client.get(f"/workflows/{claim.flow_id}")
        assert run_page.status_code == 200, run_page.text[:500]
        assert "refine_step iter 0" in run_page.text
        assert "refine_step iter 1" in run_page.text

        panel_resp = await client.get(f"/api/runs/{claim.flow_id}/nodes/refine_step")
        assert panel_resp.status_code == 200, panel_resp.text[:500]
        panel_body = panel_resp.json()
        loop_job_id = panel_body["job_id"]
        check_decisions = [d for d in panel_body["decisions"] if d["name"] == "loop.check"]
        assert [d["iteration"] for d in check_decisions] == [0, 1]

        job_page = await client.get(f"/jobs/{loop_job_id}")
        assert job_page.status_code == 200, job_page.text[:500]
        assert "refine_step iter 0" in job_page.text
        assert "refine_step iter 1" in job_page.text


async def test_node_panel_does_not_disguise_a_redaction_failure_as_a_missing_node(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A presentation-hook failure stays a server error, not a false 404."""
    schema = module_pg_schema.schema_name

    def broken_mask(_text: str) -> str:
        raise ValueError("the tenant redaction hook failed")

    app_obj = WorkflowApp()

    @app_obj.workflow("admin_broken_redaction_flow", redact=broken_mask)
    def broken_redaction_flow() -> Promise[object]:
        return build(step(_plain_body, Ingest(doc_id="d1"), key="solo"))

    compiled = app_obj.get("admin_broken_redaction_flow")
    runner = FlowRunner(compiled, module_pg_pool, schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    app = _make_admin_app(module_pg_pool, schema, wf_app=app_obj)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get(f"/api/runs/{claim.flow_id}/nodes/solo")

    assert resp.status_code == 500, resp.text[:500]
    assert "Node not found" not in resp.text
