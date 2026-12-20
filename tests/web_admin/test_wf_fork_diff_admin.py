# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier; every value is $-bound.
"""Admin UI fork provenance, audited manual override + fork, and run diff pins.

Unit tier: template markup, CSRF and configuration gates before any database
work, and the run page script's fork form under jsdom. Integration tier:
real-PostgreSQL fork creation with authenticated audit attribution, refusal
audit rows, provenance and child-fork rendering, the two-axis diff page with
redacted step inspection, and raw asyncpg pool compatibility.
"""

from __future__ import annotations

import json
import sys
import types
import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Annotated, Any, Literal, cast

import asyncpg
import pytest
from pydantic import BaseModel, Field, field_serializer, field_validator
from pydantic_core import PydanticCustomError

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2")
pytest.importorskip("httpx")

import httpx  # Why: importorskip guard must precede.

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.web._pool import pool_acquire_timeout
from taskq.web.admin import create_router
from taskq.web.admin.auth._session import IdentityClaims
from taskq.workflows import FlowRunner, Promise, WorkflowApp, build, map_source, step
from taskq.workflows._sql_fork import fork_sql
from tests._wf_fixtures import InTransactionPausePool

from . import StubPool
from ._fixtures import admin_app, workflows_page_runtime_report

MODULE_NAME = "wf_fork_diff_admin_flows"
_CLAIMS = IdentityClaims(subject="fork-admin@example.com", email=None, groups=frozenset(), raw={})


class Ingest(BaseModel):
    doc_id: str


async def _src_body(ctx: Any, params: Ingest) -> str:
    return "source-value"


async def _tail_body(ctx: Any, value: str) -> str:
    return f"tail:{value}"


async def _map_src_body(ctx: Any, params: Ingest) -> list[str]:
    return ["doc-a", "doc-b"]


async def _map_item_body(ctx: Any, item: str) -> str:
    return f"item:{item}"


async def _redacted_body(ctx: Any, params: Ingest) -> dict[str, object]:
    return {"note": "tenant-acme", "n": 1}


def _mask_tenant(text: str) -> str:
    return text.replace("tenant-acme", "[tenant]")


class ValidatedResult(BaseModel):
    note: str

    @field_validator("note")
    @classmethod
    def _reject_restricted_note(cls, value: str) -> str:
        if value == "tenant-acme":
            raise ValueError(f"tenant {value} is not allowed")
        return value


async def _validated_body(ctx: Any, params: Ingest) -> ValidatedResult:
    return ValidatedResult(note="visible")


class TypeErrorValidatedResult(BaseModel):
    note: str

    @field_validator("note")
    @classmethod
    def _raise_unwrapped_type_error(cls, value: str) -> str:
        raise TypeError(f"tenant {value} failed an unwrapped validator")


async def _type_error_validated_body(ctx: Any, params: Ingest) -> TypeErrorValidatedResult:
    return TypeErrorValidatedResult.model_construct(note="visible")


class SerializerErrorResult(BaseModel):
    note: str

    @field_serializer("note")
    def _serialize_note(self, value: str) -> str:
        if value == "tenant-acme":
            raise ValueError(f"tenant {value} failed during serialization")
        return value


async def _serializer_error_body(ctx: Any, params: Ingest) -> SerializerErrorResult:
    return SerializerErrorResult(note="visible")


class CustomErrorResult(BaseModel):
    note: str

    @field_validator("note")
    @classmethod
    def _reject_with_input_as_error_type(cls, value: str) -> str:
        if value == "tenant-acme":
            raise PydanticCustomError(value, "the note is not allowed")
        return value


async def _custom_error_body(ctx: Any, params: Ingest) -> CustomErrorResult:
    return CustomErrorResult(note="visible")


class ValidatedCat(BaseModel):
    kind: Literal["cat"] = "cat"
    value: int


class ValidatedDog(BaseModel):
    kind: Literal["dog"] = "dog"
    value: int


class ValidatedTenant(BaseModel):
    kind: Literal["tenant-acme"] = "tenant-acme"
    value: int


type ValidatedPet = Annotated[
    ValidatedCat | ValidatedDog | ValidatedTenant,
    Field(discriminator="kind"),
]


async def _validated_pet_body(ctx: Any, params: Ingest) -> ValidatedPet:
    return ValidatedCat(value=1)


@pytest.fixture
def fork_app_module() -> Iterator[types.ModuleType]:
    module = types.ModuleType(MODULE_NAME)
    app_obj = WorkflowApp()

    @app_obj.workflow("fork_admin_flow")
    def fork_admin_flow() -> Promise[object]:
        src = step(_src_body, Ingest(doc_id="d1"), key="src")
        return build(step(_tail_body, src, key="tail"))

    @app_obj.workflow("fork_admin_map_flow")
    def fork_admin_map_flow() -> Promise[object]:
        src = step(_map_src_body, Ingest(doc_id="d1"), key="src")
        mapped = map_source(src, _map_item_body)
        return build(mapped)

    @app_obj.workflow("fork_admin_redacted_flow", redact=_mask_tenant)
    def fork_admin_redacted_flow() -> Promise[object]:
        return build(step(_redacted_body, Ingest(doc_id="d1"), key="secret"))

    @app_obj.workflow("fork_admin_validated_flow")
    def fork_admin_validated_flow() -> Promise[object]:
        return build(step(_validated_body, Ingest(doc_id="d1"), key="validated"))

    @app_obj.workflow("fork_admin_validated_union_flow")
    def fork_admin_validated_union_flow() -> Promise[object]:
        return build(step(_validated_pet_body, Ingest(doc_id="d1"), key="pet"))

    @app_obj.workflow("fork_admin_type_error_validated_flow")
    def fork_admin_type_error_validated_flow() -> Promise[object]:
        return build(step(_type_error_validated_body, Ingest(doc_id="d1"), key="validated"))

    @app_obj.workflow("fork_admin_serializer_error_flow")
    def fork_admin_serializer_error_flow() -> Promise[object]:
        return build(step(_serializer_error_body, Ingest(doc_id="d1"), key="validated"))

    @app_obj.workflow("fork_admin_custom_error_flow")
    def fork_admin_custom_error_flow() -> Promise[object]:
        return build(step(_custom_error_body, Ingest(doc_id="d1"), key="validated"))

    module.app = app_obj  # type: ignore[attr-defined]
    sys.modules[MODULE_NAME] = module
    yield module
    del sys.modules[MODULE_NAME]


def _fixed_auth() -> Any:
    async def _dependency() -> IdentityClaims:
        return _CLAIMS

    return _dependency


def _csrf_of(client: Any) -> str:
    token = client.cookies.get("taskq_csrf_token", "")
    assert token, "the GET must set the CSRF cookie before any POST"
    return token


async def _seed_run(
    pool: asyncpg.Pool, schema: str, app_obj: Any, *, name: str, drive: bool = True
) -> str:
    compiled = app_obj.get(name)
    runner = FlowRunner(compiled, pool, schema)
    claim = await runner.create_flow()
    if drive:
        await runner.drive(claim.flow_id)
    return str(claim.flow_id)


def _decode_detail(raw: object) -> dict[str, Any]:
    if isinstance(raw, str):
        return dict(json.loads(raw))
    return dict(raw) if isinstance(raw, dict) else {}


# ── unit: gates and request contract ────────────────────────────────────


async def test_fork_route_rejects_missing_or_invalid_csrf_before_any_work() -> None:
    app = admin_app(StubPool(), "taskq", workflow_app=object())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", "the-cookie-token")
        missing = await client.post(
            f"/api/runs/{new_uuid()}/nodes/src/fork",
            data={"override": '"value"', "reason": "no token"},
        )
        assert missing.status_code == 403
        assert "CSRF token missing" in missing.json()["detail"]
        mismatch = await client.post(
            f"/api/runs/{new_uuid()}/nodes/src/fork",
            data={"override": '"value"', "csrf_token": "wrong-token"},
        )
        assert mismatch.status_code == 403
        assert "CSRF token mismatch" in mismatch.json()["detail"]


async def test_fork_route_is_actions_gated_and_requires_mounted_definitions() -> None:
    disabled_app = admin_app(
        StubPool(), "taskq", workflow_app=object(), auth_dependency=_fixed_auth()
    )
    disabled_app.state.taskq_settings.admin_actions_enabled = False
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=disabled_app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", "token")
        refused = await client.post(
            f"/api/runs/{new_uuid()}/nodes/src/fork",
            data={"override": '"value"', "csrf_token": "token"},
        )
    assert refused.status_code == 403
    assert "Actions are disabled" in refused.json()["detail"]

    untyped_app = admin_app(StubPool(), "taskq")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=untyped_app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", "token")
        untyped = await client.post(
            f"/api/runs/{new_uuid()}/nodes/src/fork",
            data={"override": '"value"', "csrf_token": "token"},
        )
    assert untyped.status_code == 501
    assert "workflow_app" in untyped.json()["detail"]


def test_the_run_page_script_renders_the_fork_form_and_handles_result_and_refusal() -> None:
    facts = workflows_page_runtime_report()
    boot = facts["boot"]
    fork = facts["fork"]
    run_url = f"{boot['basePath']}/api/runs/{boot['runId']}"
    assert fork["failedHasForm"] is False, "only succeeded whole steps advertise fork"
    assert fork["action"] == f"{run_url}/nodes/done/fork", fork
    assert fork["method"] == "post", fork
    assert fork["csrf"] == "the-csrf-token", fork
    assert fork["overrideValue"] == json.dumps(facts["hostile"]["script"]), (
        "the result display pre-fills its JSON value as the editable override"
    )
    labels = {label["htmlFor"]: label["text"] for label in fork["labels"]}
    assert "Override result (JSON)" in labels.values(), fork
    assert "Reason for fork" in labels.values(), fork
    assert fork["describedById"] and fork["errorRole"] == "alert", fork
    assert fork["feedbackRole"] == "status" and fork["feedbackLive"] == "polite", fork

    # A dropped response fails visibly and re-enables the submit button; the
    # retry reuses the same idempotency key so the server adopts the
    # already-committed fork instead of creating a duplicate.
    assert "The fork failed: the network dropped the response" in fork["lostErrorText"], fork
    assert fork["lostErrorHidden"] is False, fork
    assert fork["lostButtonEnabled"] is True, fork
    assert fork["retryReusedKey"] is True, fork

    assert fork["requestUrl"] == f"{run_url}/nodes/done/fork", fork
    assert fork["requestFields"]["override"] == '{"note":"override"}', fork
    assert fork["requestFields"]["reason"] == "operator override", fork
    assert fork["requestFields"]["csrf_token"] == "the-csrf-token", fork
    assert fork["requestFields"]["idempotency_key"], fork
    assert fork["resultHref"] == f"{boot['basePath']}/workflows/run-forked-1", fork
    assert fork["resultLinkText"] == "open forked run", fork
    assert fork["errorHiddenAfterSuccess"] is True, fork
    assert "run-forked-1" in fork["successText"], fork

    # A completed attempt resolves the retry identity, so the next submit
    # carries a fresh key.
    assert fork["rotatedKeyAfterCompletion"] is True, fork
    assert "Fork refused: override is not valid JSON" in fork["refusedErrorText"], fork
    assert fork["refusedErrorHidden"] is False and fork["refusedErrorRole"] == "alert", fork
    assert fork["refusedStatusText"] == "", fork


def test_the_run_page_script_rotates_fork_idempotency_key_only_after_confirmed_success_or_edit() -> (
    None
):
    facts = workflows_page_runtime_report()
    fork = facts["fork"]
    assert fork["editRotatedKey"] is True, fork
    assert fork["retryAfterHttpErrorReusedKey"] is True, (
        "an HTTP 504 may follow a backend commit; retrying must reuse the idempotency key"
    )
    assert fork["retryAfterUnparseableBodyReusedKey"] is True, (
        "an unparseable 200 response must keep the idempotency key for safe retry"
    )


def test_the_run_page_script_never_pre_fills_a_redacted_or_truncated_result() -> None:
    facts = workflows_page_runtime_report()
    no_prefill = facts["fork"]["noPrefill"]

    for node_key, reason in (
        ("masked", "redacted"),
        ("cut", "display-truncated"),
        ("valueCut", "value-truncated"),
    ):
        case = no_prefill[node_key]
        assert case["formPresent"] is True, (node_key, case)
        assert case["overrideValue"] == "", (
            f"a {reason} result must never be pre-filled as the operator's own JSON"
        )
        assert case["noteText"] and "not pre-filled" in case["noteText"], (node_key, case)
        assert case["noteDescribesArea"] is True, (
            f"the {reason} pre-fill note must be referenced by the textarea's "
            f"aria-describedby: {case}"
        )


def _template_env(base_path: str = "/admin") -> Any:
    bundle = create_router(StubPool(), schema="taskq", base_path=base_path)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    return bundle.templates


def test_workflow_detail_template_renders_provenance_and_child_fork_links() -> None:
    env = _template_env("/admin")
    source_id = "11111111-1111-7111-8111-111111111111"
    run_id = "22222222-2222-7222-8222-222222222222"
    child_id = "33333333-3333-7333-8333-333333333333"
    run = SimpleNamespace(
        run_id=run_id,
        workflow="fork_admin_flow",
        root_status="succeeded",
        root_map_children=0,
        root_map_done=0,
        cancel_requested_at=None,
        created_at="2026-09-27T12:00:00+00:00",
        finished_at="2026-09-27T12:00:01+00:00",
        parent_flow_id=None,
        child_flows=[],
        fork_provenance=SimpleNamespace(
            source_run_id=source_id,
            overridden_steps=("src",),
            from_steps=(),
            input_replaced=False,
            reason="operator override",
        ),
    )
    html = env.get_template("workflow_detail.html").render(
        run=run,
        installed=True,
        derived="succeeded",
        refusal_banner=None,
        nodes=[],
        holds=[],
        events=[],
        child_forks=[
            {
                "run_id": child_id,
                "workflow": "fork_admin_flow",
                "status": "running",
                "created_at": "2026-09-27T12:00:02+00:00",
                "finished_at": None,
                "overridden_steps": ["src"],
                "from_steps": [],
                "input_replaced": False,
                "reason": "second override",
            }
        ],
        boot={},
        csrf_token="token",
        actions_enabled=False,
        realtime_mode="polling",
        mode_label="polling mode",
        suppress_refresh=True,
    )
    assert f"Forked from {source_id}" in html
    assert f'href="/admin/workflows/{source_id}"' in html
    assert f'href="/admin/workflows/{source_id}/diff/{run_id}"' in html
    assert f'href="/admin/workflows/{child_id}"' in html
    assert f'href="/admin/workflows/{run_id}/diff/{child_id}"' in html
    assert f'<span class="sr-only"> run {child_id}</span>' in html
    assert "operator override" in html and "second override" in html


def test_workflow_diff_template_renders_two_axis_table_and_selected_step_diff() -> None:
    env = _template_env("/admin")
    run_a = "11111111-1111-7111-8111-111111111111"
    run_b = "22222222-2222-7222-8222-222222222222"
    html = env.get_template("workflow_diff.html").render(
        run_a=run_a,
        run_b=run_b,
        steps=[
            {
                "step_key": "src",
                "map_index": None,
                "structural_status": "overridden",
                "value_status": "different",
                "a_status": "succeeded",
                "b_status": "succeeded",
                "inspect_href": f"/admin/workflows/{run_a}/diff/{run_b}?step=src#step-diff",
                "selected": True,
            }
        ],
        total_steps=1,
        compared_steps=1,
        diff_truncated=False,
        diff_steps_truncated=False,
        structural_summary=[{"status": "overridden", "count": 1}],
        value_summary=[{"status": "different", "count": 1}],
        selected_diff={
            "step_key": "src",
            "map_index": None,
            "truncated": False,
            "value_truncated": False,
            "ops": [
                {
                    "path": "$.result",
                    "kind": "changed",
                    "a_text": '"source-value"',
                    "b_text": '"override-value"',
                }
            ],
            "a": {"present": True, "status": "succeeded", "result_text": '"source-value"'},
            "b": {"present": True, "status": "succeeded", "result_text": '"override-value"'},
        },
        realtime_mode="polling",
        mode_label="polling mode",
    )
    assert "Run diff" in html
    assert f'href="/admin/workflows/{run_a}"' in html
    assert f'href="/admin/workflows/{run_b}"' in html
    assert f'href="/admin/workflows/{run_a}/diff/{run_b}?step=src#step-diff"' in html
    assert 'data-wf-diff-structural="overridden"' in html
    assert 'data-wf-diff-value="different"' in html
    assert 'scope="col"' in html
    assert 'data-wf="step-diff"' in html
    assert 'id="step-diff"' in html
    assert 'tabindex="-1"' in html
    assert 'data-wf-diff-selected="true"' in html
    assert 'aria-current="true"' in html
    assert f'href="/admin/workflows/{run_a}/diff/{run_b}#diff-steps"' in html
    assert 'id="diff-steps"' in html
    assert "$.result" in html and "override-value" in html
    assert 'role="region"' in html and 'aria-label="Run diff steps"' in html


def _render_diff_page(
    env: Any,
    *,
    diff_truncated: bool,
    diff_steps_truncated: bool,
    selected_diff: dict[str, Any] | None,
) -> str:
    run_a = "11111111-1111-7111-8111-111111111111"
    run_b = "22222222-2222-7222-8222-222222222222"
    return env.get_template("workflow_diff.html").render(
        run_a=run_a,
        run_b=run_b,
        steps=[
            {
                "step_key": "src",
                "map_index": None,
                "structural_status": "overridden",
                "value_status": "different",
                "a_status": "succeeded",
                "b_status": "succeeded",
                "inspect_href": f"/admin/workflows/{run_a}/diff/{run_b}?step=src#step-diff",
                "selected": True,
            }
        ],
        total_steps=3,
        compared_steps=2,
        diff_truncated=diff_truncated,
        diff_steps_truncated=diff_steps_truncated,
        structural_summary=[{"status": "overridden", "count": 1}],
        value_summary=[{"status": "different", "count": 1}],
        selected_diff=selected_diff,
        realtime_mode="polling",
        mode_label="polling mode",
    )


def _selected_diff_context(
    *,
    truncated: bool,
    value_truncated: bool,
    ops: list[dict[str, str]],
) -> dict[str, Any]:
    return {
        "step_key": "src",
        "map_index": None,
        "truncated": truncated,
        "value_truncated": value_truncated,
        "ops": ops,
        "a": {"present": True, "status": "succeeded", "result_text": '"source-value"'},
        "b": {"present": True, "status": "succeeded", "result_text": '"override-value"'},
    }


def test_workflow_diff_template_renders_service_cap_and_step_page_truncation_notices() -> None:
    env = _template_env("/admin")
    html = _render_diff_page(
        env,
        diff_truncated=True,
        diff_steps_truncated=True,
        selected_diff=None,
    )
    assert "diff service cap compares only the first" in html
    assert "2 of 3 step(s)" in html
    assert 'data-wf="diff-steps-truncated"' in html
    assert "Showing the first 1 of 2 compared steps" in html


def test_workflow_diff_template_renders_value_truncation_with_and_without_ops() -> None:
    env = _template_env("/admin")
    ops = [
        {
            "path": "$.result",
            "kind": "changed",
            "a_text": '"source-value"',
            "b_text": '"override-value"',
        }
    ]
    with_ops = _render_diff_page(
        env,
        diff_truncated=False,
        diff_steps_truncated=False,
        selected_diff=_selected_diff_context(truncated=False, value_truncated=True, ops=ops),
    )
    assert 'data-wf="step-diff-truncated"' in with_ops
    assert "cut by the walk budget, or an upstream parent was omitted" in with_ops
    assert "not a finding of equality" in with_ops
    assert 'data-wf="step-diff-empty"' not in with_ops

    without_ops = _render_diff_page(
        env,
        diff_truncated=False,
        diff_steps_truncated=False,
        selected_diff=_selected_diff_context(truncated=False, value_truncated=True, ops=[]),
    )
    assert 'data-wf="step-diff-empty"' in without_ops
    assert "cut by the walk budget or the upstream byte/parent limits" in without_ops
    assert "were not compared" in without_ops
    # The honest-empty wording never claims complete equality.
    assert "No structural path differences in the inspected fields." not in without_ops


def test_workflow_diff_template_renders_operation_limit_notice_without_value_truncation() -> None:
    env = _template_env("/admin")
    ops = [
        {
            "path": "$.result",
            "kind": "changed",
            "a_text": '"source-value"',
            "b_text": '"override-value"',
        }
    ]
    html = _render_diff_page(
        env,
        diff_truncated=False,
        diff_steps_truncated=False,
        selected_diff=_selected_diff_context(truncated=True, value_truncated=False, ops=ops),
    )
    assert "The structural diff stopped at the operation limit" in html
    assert "more changes exist" in html
    # The value-truncation wording belongs to the other branch.
    assert "walk budget" not in html


def test_workflow_diff_template_renders_both_truncation_notices_independently() -> None:
    env = _template_env("/admin")
    ops = [
        {
            "path": "$.result[0]",
            "kind": "changed",
            "a_text": '"a"',
            "b_text": '"b"',
        }
    ]
    html = _render_diff_page(
        env,
        diff_truncated=False,
        diff_steps_truncated=False,
        selected_diff=_selected_diff_context(truncated=True, value_truncated=True, ops=ops),
    )
    assert 'data-wf="step-diff-truncated"' in html
    assert 'data-wf="step-diff-ops-truncated"' in html
    assert "cut by the walk budget, or an upstream parent was omitted" in html
    assert "The structural diff stopped at the operation limit; more changes exist." in html


def test_selected_step_context_separates_ops_truncated_from_value_truncated() -> None:
    from taskq._ids import new_job_id
    from taskq._io_redact import BoundedValueView
    from taskq.web.admin._wf_diff import (  # pyright: ignore[reportPrivateUsage]  # Why: the unit seam under test is the admin module's own projection helper.
        _selected_step_context,
    )
    from taskq.workflows import StepDiffView, StepIOView, StepTarget

    # When only value truncation fired (StepDiffView.truncated=True, ops_truncated=False),
    # the Admin context must NOT claim the operation limit fired.
    value_only = StepDiffView(
        run_a=new_job_id(),
        run_b=new_job_id(),
        target=StepTarget.parse("fan.join"),
        a=StepIOView(
            job_id=new_job_id(),
            step_key="fan.join",
            status="succeeded",
            wf_collect_truncated={"count": 3},
            result=BoundedValueView(value=["a"], truncated=False),
        ),
        b=None,
        ops=(),
        truncated=True,
        ops_truncated=False,
    )
    value_only_ctx = _selected_step_context(value_only)
    assert value_only_ctx["value_truncated"] is True
    assert value_only_ctx["truncated"] is False

    # When both fired, both flags are true.
    both = StepDiffView(
        run_a=new_job_id(),
        run_b=new_job_id(),
        target=StepTarget.parse("fan.join"),
        a=value_only.a,
        b=None,
        ops=(),
        truncated=True,
        ops_truncated=True,
    )
    both_ctx = _selected_step_context(both)
    assert both_ctx["value_truncated"] is True
    assert both_ctx["truncated"] is True


def test_selected_step_context_maps_omitted_upstream_to_value_truncated() -> None:
    from taskq._ids import new_job_id
    from taskq.web.admin._wf_diff import (  # pyright: ignore[reportPrivateUsage]  # Why: the unit seam under test is the admin module's own projection helper.
        _selected_step_context,
    )
    from taskq.workflows import StepDiffView, StepIOView, StepTarget, UpstreamInput

    view = StepDiffView(
        run_a=new_job_id(),
        run_b=new_job_id(),
        target=StepTarget.parse("tail"),
        a=StepIOView(
            job_id=new_job_id(),
            step_key="tail",
            status="succeeded",
            upstream=(
                UpstreamInput(
                    parent_id=new_job_id(),
                    step_key="upstream",
                    status="succeeded",
                    result_size_bytes=600_000,
                    value=None,
                    omitted_reason="budget_exceeded",
                ),
            ),
        ),
        b=None,
        ops=(),
        truncated=False,
    )
    context = _selected_step_context(view)
    assert context["value_truncated"] is True, (
        "an omitted upstream parent must read as uninspected, not as equal"
    )
    assert context["truncated"] is False


def test_workflow_detail_template_renders_the_child_forks_truncation_notice() -> None:
    env = _template_env("/admin")
    run_id = "22222222-2222-7222-8222-222222222222"
    child_id = "33333333-3333-7333-8333-333333333333"
    run = SimpleNamespace(
        run_id=run_id,
        workflow="fork_admin_flow",
        root_status="succeeded",
        root_map_children=0,
        root_map_done=0,
        cancel_requested_at=None,
        created_at="2026-09-27T12:00:00+00:00",
        finished_at="2026-09-27T12:00:01+00:00",
        parent_flow_id=None,
        child_flows=[],
        fork_provenance=None,
    )
    html = env.get_template("workflow_detail.html").render(
        run=run,
        installed=True,
        derived="succeeded",
        refusal_banner=None,
        nodes=[],
        holds=[],
        events=[],
        child_forks=[
            {
                "run_id": child_id,
                "workflow": "fork_admin_flow",
                "status": "succeeded",
                "created_at": "2026-09-27T12:00:02+00:00",
                "finished_at": None,
                "overridden_steps": ["src"],
                "from_steps": [],
                "input_replaced": False,
                "reason": "first override",
            }
        ],
        child_forks_truncated=True,
        boot={},
        csrf_token="token",
        actions_enabled=False,
        realtime_mode="polling",
        mode_label="polling mode",
        suppress_refresh=True,
    )
    assert "More child forks exist beyond these first 1." in html


# ── integration: fork action, audit, provenance, and diff ────────────────


@pytest.mark.integration
async def test_admin_fork_creates_run_with_audit_and_renders_provenance_and_child_links(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    app = admin_app(module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        csrf = _csrf_of(client)
        panel = await client.get(f"/api/runs/{source_id}/nodes/src")
        assert panel.status_code == 200
        assert panel.json()["can_fork"] is True
        created = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={
                "csrf_token": csrf,
                "override": json.dumps("admin-override"),
                "reason": "operator override password=hunter2",
            },
        )
        assert created.status_code == 200, created.text
        created_body = created.json()
        assert created_body["status"] == "forked"
        fork_id = created_body["run_id"]
        assert fork_id != source_id
        assert created_body["url"] == f"/workflows/{fork_id}"

        audit = await clean_pg_conn.fetchrow(
            f"SELECT principal_subject, action, reason, target_id, detail "
            f'FROM "{schema}".admin_audit WHERE action = $1 AND target_id = $2 '
            "ORDER BY id DESC LIMIT 1",
            "workflow.fork",
            source_id,
        )
        assert audit is not None
        assert audit["principal_subject"] == _CLAIMS.subject
        assert audit["reason"] == "operator override password=hunter2"
        detail = _decode_detail(audit["detail"])
        assert detail["fork_run_id"] == fork_id
        assert detail["overridden_steps"] == ["src"]
        assert "refused" not in detail

        fork_row = await clean_pg_conn.fetchrow(
            f"SELECT status, result::text AS result_text, metadata->'wf_fork_seed' AS seed "
            f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 "
            "AND step_key = 'src'",
            uuid.UUID(fork_id),
        )
        assert fork_row is not None and fork_row["status"] == "succeeded"
        assert "admin-override" in (fork_row["result_text"] or "")
        seed = fork_row["seed"]
        if isinstance(seed, str):
            seed = json.loads(seed)
        assert seed["mode"] == "overridden"
        source_row = await clean_pg_conn.fetchrow(
            f'SELECT result::text AS result_text FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
            uuid.UUID(source_id),
        )
        assert source_row is not None and "source-value" in (source_row["result_text"] or "")

        fork_page = await client.get(f"/workflows/{fork_id}")
        assert fork_page.status_code == 200, fork_page.text[:500]
        assert f"Forked from {source_id}" in fork_page.text
        assert f'href="/workflows/{source_id}"' in fork_page.text
        assert f'href="/workflows/{source_id}/diff/{fork_id}"' in fork_page.text
        assert "overridden steps" in fork_page.text
        assert "hunter2" not in fork_page.text
        assert "***" in fork_page.text

        source_page = await client.get(f"/workflows/{source_id}")
        assert source_page.status_code == 200
        assert f'data-wf-child-fork="{fork_id}"' in source_page.text
        assert f'href="/workflows/{fork_id}"' in source_page.text
        assert f'href="/workflows/{source_id}/diff/{fork_id}"' in source_page.text
        assert "hunter2" not in source_page.text
        assert "***" in source_page.text


@pytest.mark.integration
async def test_admin_fork_gates_panel_and_route_on_actions_and_workflow_app(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    map_run_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_map_flow")
    before = await clean_pg_conn.fetchval(
        f"SELECT count(*)::int FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
    )

    no_wf_app = admin_app(module_pg_pool, schema, auth_dependency=_fixed_auth())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=no_wf_app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        csrf = _csrf_of(client)
        panel = await client.get(f"/api/runs/{source_id}/nodes/src")
        assert panel.status_code == 200 and panel.json()["can_fork"] is False
        refused = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={"csrf_token": csrf, "override": '"x"'},
        )
    assert refused.status_code == 501

    disabled_app = admin_app(
        module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth()
    )
    disabled_app.state.taskq_settings.admin_actions_enabled = False
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=disabled_app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        csrf = _csrf_of(client)
        panel = await client.get(f"/api/runs/{source_id}/nodes/src")
        assert panel.status_code == 200 and panel.json()["can_fork"] is False
        refused = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={"csrf_token": csrf, "override": '"x"'},
        )
    assert refused.status_code == 403

    enabled_app = admin_app(
        module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth()
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=enabled_app), base_url="http://test"
    ) as client:
        whole = await client.get(f"/api/runs/{map_run_id}/nodes/src")
        assert whole.status_code == 200 and whole.json()["can_fork"] is True
        child = await client.get(f"/api/runs/{map_run_id}/nodes/src.item?map_index=0")
        assert child.status_code == 200 and child.json()["can_fork"] is False
        tail = await client.get(f"/api/runs/{source_id}/nodes/tail")
        assert tail.status_code == 200 and tail.json()["can_fork"] is True
        # a second run that has not driven keeps its nodes non-succeeded and
        # hides the affordance.
        pending_run = await _seed_run(
            module_pg_pool, schema, app_obj, name="fork_admin_flow", drive=False
        )
        pending_panel = await client.get(f"/api/runs/{pending_run}/nodes/src")
        assert pending_panel.status_code == 200 and pending_panel.json()["can_fork"] is False

    after = await clean_pg_conn.fetchval(
        f"SELECT count(*)::int FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
    )
    # Only the pending_run created above is new; the two refused POSTs created none.
    assert after == before + 1


@pytest.mark.integration
async def test_admin_fork_refusals_are_audited_and_create_no_runs(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    non_terminal_id = await _seed_run(
        module_pg_pool, schema, app_obj, name="fork_admin_flow", drive=False
    )
    app = admin_app(module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth())
    before_roots = await clean_pg_conn.fetchval(
        f"SELECT count(*)::int FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
    )
    missing_id = str(new_uuid())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        csrf = _csrf_of(client)
        cases = [
            (
                missing_id,
                {"override": '"ok"', "reason": "missing source"},
                404,
                "missing source",
            ),
            (
                source_id,
                {"override": "{not json", "reason": "bad json"},
                400,
                "bad json",
            ),
            (
                source_id,
                {"override": "[" * 1100 + "]" * 1100, "reason": "deep json"},
                400,
                "deep json",
            ),
            (
                source_id,
                {"override": "{}", "reason": "bad shape"},
                422,
                "bad shape",
            ),
            (
                source_id,
                {"override": '"ok"', "map_index": "0", "reason": "bad target"},
                422,
                "bad target",
            ),
            (
                non_terminal_id,
                {"override": '"ok"', "reason": "not terminal"},
                409,
                "not terminal",
            ),
        ]
        for run_id, form, expected_status, reason in cases:
            resp = await client.post(
                f"/api/runs/{run_id}/nodes/src/fork",
                data={"csrf_token": csrf, **form},
            )
            assert resp.status_code == expected_status, (reason, resp.text)
            assert isinstance(resp.json().get("detail"), str), resp.text
            audit = await clean_pg_conn.fetchrow(
                f'SELECT principal_subject, reason, detail FROM "{schema}".admin_audit '
                "WHERE action = 'workflow.fork' AND target_id = $1 "
                "AND detail->>'refused' IS NOT NULL ORDER BY id DESC LIMIT 1",
                run_id,
            )
            assert audit is not None, f"{reason} refusal was not audited"
            assert audit["principal_subject"] == _CLAIMS.subject
            assert audit["reason"] == reason
            detail = _decode_detail(audit["detail"])
            assert detail["refused"]
            assert detail["node"] == "src"
            assert detail["run_id"] == run_id

    after_roots = await clean_pg_conn.fetchval(
        f"SELECT count(*)::int FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
    )
    assert after_roots == before_roots


@pytest.mark.integration
async def test_admin_fork_without_auth_records_anonymous_principal(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    app = admin_app(module_pg_pool, schema, workflow_app=app_obj)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        response = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={
                "csrf_token": _csrf_of(client),
                "override": '"anonymous-override"',
                "reason": "development fork",
            },
        )

    assert response.status_code == 200, response.text
    audit = await clean_pg_conn.fetchrow(
        f'SELECT principal_subject, detail FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.fork' AND target_id = $1 ORDER BY id DESC LIMIT 1",
        source_id,
    )
    assert audit is not None
    assert audit["principal_subject"] == "anonymous"
    assert _decode_detail(audit["detail"])["fork_run_id"] == response.json()["run_id"]


@pytest.mark.integration
async def test_admin_fork_backpressure_is_a_retryable_audited_refusal(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    capped_app = WorkflowApp()

    @capped_app.workflow("fork_admin_capacity_flow", max_active_runs=1)
    def _capacity_flow() -> Promise[object]:
        src = step(_src_body, Ingest(doc_id="d1"), key="src")
        return build(step(_tail_body, src, key="tail"))

    source_id = await _seed_run(module_pg_pool, schema, capped_app, name="fork_admin_capacity_flow")
    active_runner = FlowRunner(capped_app.get("fork_admin_capacity_flow"), module_pg_pool, schema)
    active_claim = await active_runner.create_flow()
    assert active_claim.created
    app = admin_app(module_pg_pool, schema, workflow_app=capped_app, auth_dependency=_fixed_auth())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        response = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={
                "csrf_token": _csrf_of(client),
                "override": '"capacity-override"',
                "reason": "capacity refusal",
            },
        )

    assert response.status_code == 429, response.text
    assert response.headers["retry-after"] == "2"
    audit = await clean_pg_conn.fetchrow(
        f'SELECT principal_subject, reason, detail FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.fork' AND target_id = $1 "
        "AND detail->>'refused' IS NOT NULL ORDER BY id DESC LIMIT 1",
        source_id,
    )
    assert audit is not None
    assert audit["principal_subject"] == _CLAIMS.subject
    assert audit["reason"] == "capacity refusal"
    assert _decode_detail(audit["detail"])["refused"]


@pytest.mark.integration
async def test_admin_fork_source_lock_timeout_is_a_retryable_audited_refusal(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    app = admin_app(
        module_pg_pool,
        schema,
        settings={"admin_acquire_timeout": 0.05},
        workflow_app=app_obj,
        auth_dependency=_fixed_auth(),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        csrf = _csrf_of(client)
        async with clean_pg_conn.transaction():
            await clean_pg_conn.fetchval(
                f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE',
                uuid.UUID(source_id),
            )
            response = await client.post(
                f"/api/runs/{source_id}/nodes/src/fork",
                data={
                    "csrf_token": csrf,
                    "override": '"override"',
                    "reason": "source lock refusal",
                },
            )

    assert response.status_code == 504, response.text
    assert response.headers["retry-after"] == "2"
    audit = await clean_pg_conn.fetchrow(
        f'SELECT principal_subject, reason, detail FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.fork' AND target_id = $1 "
        "AND detail->>'refused' IS NOT NULL ORDER BY id DESC LIMIT 1",
        source_id,
    )
    assert audit is not None
    assert audit["principal_subject"] == _CLAIMS.subject
    assert audit["reason"] == "source lock refusal"
    assert "busy" in _decode_detail(audit["detail"])["refused"]


@pytest.mark.integration
@pytest.mark.parametrize(
    ("workflow_name", "node_key", "override_doc", "reason", "expected_phrase"),
    [
        pytest.param(
            "fork_admin_flow",
            "src",
            {"note": "tenant-acme", "n": []},
            "bad shape",
            None,
            id="schema-validation",
        ),
        pytest.param(
            "fork_admin_validated_flow",
            "validated",
            {"note": "tenant-acme"},
            "custom validator refusal",
            "validation failed",
            id="custom-validator-message",
        ),
        pytest.param(
            "fork_admin_type_error_validated_flow",
            "validated",
            {"note": "tenant-acme"},
            "unwrapped validator refusal",
            "TypeError",
            id="unwrapped-validator-error",
        ),
        pytest.param(
            "fork_admin_serializer_error_flow",
            "validated",
            {"note": "tenant-acme"},
            "serializer refusal",
            "serialization raised PydanticSerializationError",
            id="serializer-error",
        ),
        pytest.param(
            "fork_admin_custom_error_flow",
            "validated",
            {"note": "tenant-acme"},
            "custom error type refusal",
            None,
            id="custom-error-type",
        ),
        pytest.param(
            "fork_admin_validated_union_flow",
            "pet",
            {"kind": "tenant-acme", "value": "not-an-int"},
            "invalid tagged union value",
            "validation failed",
            id="union-validation-location",
        ),
    ],
)
async def test_admin_fork_validation_refusal_does_not_persist_override_input(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
    workflow_name: str,
    node_key: str,
    override_doc: dict[str, object],
    reason: str,
    expected_phrase: str | None,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name=workflow_name)
    app = admin_app(module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        response = await client.post(
            f"/api/runs/{source_id}/nodes/{node_key}/fork",
            data={
                "csrf_token": _csrf_of(client),
                "override": json.dumps(override_doc),
                "reason": reason,
            },
        )

    assert response.status_code == 422, response.text
    if expected_phrase is not None:
        assert expected_phrase in response.text
    audit = await clean_pg_conn.fetchrow(
        f'SELECT detail FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.fork' AND target_id = $1 "
        "AND detail->>'refused' IS NOT NULL ORDER BY id DESC LIMIT 1",
        source_id,
    )
    assert audit is not None
    exposed = response.text + json.dumps(_decode_detail(audit["detail"]))
    assert "tenant-acme" not in exposed


@pytest.mark.integration
async def test_admin_fork_workflow_builder_value_error_is_not_a_client_refusal(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")

    class BrokenWorkflowApp:
        def has(self, name: str) -> bool:
            return name == "fork_admin_flow"

        def get(self, name: str) -> Any:
            raise ValueError(f"workflow compilation failed for tenant-acme: {name}")

    app = admin_app(
        module_pg_pool,
        schema,
        workflow_app=BrokenWorkflowApp(),
        auth_dependency=_fixed_auth(),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://test",
    ) as client:
        await client.get("/queues")
        response = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={
                "csrf_token": _csrf_of(client),
                "override": '"override"',
                "reason": "builder failure",
            },
        )

    assert response.status_code == 500, response.text
    assert "tenant-acme" not in response.text
    refusal_count = await clean_pg_conn.fetchval(
        f'SELECT count(*)::int FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.fork' AND target_id = $1",
        source_id,
    )
    assert refusal_count == 0


@pytest.mark.integration
async def test_workflow_diff_page_renders_diff_and_redacted_step_inspection_with_base_path(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    fork_app_module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.web.admin import _wf_diff

    monkeypatch.setattr(_wf_diff, "_DIFF_STEP_PAGE_SIZE", 1)
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    redacted_source_id = await _seed_run(
        module_pg_pool, schema, app_obj, name="fork_admin_redacted_flow"
    )
    from taskq.workflows import RunReviewer

    reviewer = RunReviewer(
        module_pg_pool,
        schema,
        workflow_app=app_obj,
        acquire_timeout=pool_acquire_timeout(module_pg_pool),
    )
    fork = await reviewer.fork_run(source_id, overrides={"src": "overridden"})
    fork_id = str(fork.claim.flow_id)
    redacted_fork = await reviewer.fork_run(
        redacted_source_id,
        overrides={"secret": {"note": "tenant-acme", "n": 2}},
    )
    redacted_fork_id = str(redacted_fork.claim.flow_id)

    app = admin_app(
        module_pg_pool,
        schema,
        workflow_app=app_obj,
        base_path="/admin",
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        page = await client.get(f"/admin/workflows/{source_id}/diff/{fork_id}")
        assert page.status_code == 200, page.text[:500]
        html = page.text
        assert f'href="/admin/workflows/{source_id}"' in html
        assert f'href="/admin/workflows/{fork_id}"' in html
        assert 'data-wf-diff-step="src"' in html
        assert 'data-wf-diff-structural="overridden"' in html
        assert f'href="/admin/workflows/{source_id}/diff/{fork_id}?step=src#step-diff"' in html, (
            "the inspect link honors base_path and targets the step-diff section"
        )
        assert 'data-wf="run-diff-table"' in html
        assert "data-wf-diff-value" in html
        assert 'data-wf-diff-step="tail"' not in html
        assert 'data-wf-diff-structural-count="status_changed"' in html
        assert 'data-wf="diff-steps-truncated"' in html
        assert "Showing the first 1 of 2 compared steps" in html
        assert "The summary covers every compared step" in html

        inspected = await client.get(f"/admin/workflows/{source_id}/diff/{fork_id}?step=src")
        assert inspected.status_code == 200, inspected.text[:500]
        inspected_html = inspected.text
        assert 'data-wf="step-diff"' in inspected_html
        assert 'id="step-diff"' in inspected_html
        assert 'tabindex="-1"' in inspected_html
        assert 'data-wf-diff-selected="true"' in inspected_html
        assert 'aria-current="true"' in inspected_html
        assert f'href="/admin/workflows/{source_id}/diff/{fork_id}#diff-steps"' in inspected_html
        assert 'data-wf="step-diff-ops"' in inspected_html
        assert "source-value" in inspected_html
        assert "overridden" in inspected_html

        redacted_page = await client.get(
            f"/admin/workflows/{redacted_source_id}/diff/{redacted_fork_id}?step=secret"
        )
        assert redacted_page.status_code == 200, redacted_page.text[:500]
        assert "tenant-acme" not in redacted_page.text
        assert "[tenant]" in redacted_page.text
        assert "$.result.n" in redacted_page.text

        missing = await client.get(f"/admin/workflows/{new_uuid()}/diff/{fork_id}")
        assert missing.status_code == 404
        unknown_param = await client.get(f"/admin/workflows/{source_id}/diff/{fork_id}?bogus=1")
        assert unknown_param.status_code == 400
        missing_step = await client.get(
            f"/admin/workflows/{source_id}/diff/{fork_id}?step=no_such_step"
        )
        assert missing_step.status_code == 404
        needs_step = await client.get(f"/admin/workflows/{source_id}/diff/{fork_id}?map_index=0")
        assert needs_step.status_code == 400

    assert not hasattr(module_pg_pool, "acquire_timeout"), (
        "the real asyncpg pool must stay usable through pool_acquire_timeout"
    )


@pytest.mark.integration
async def test_admin_node_panel_hides_fork_when_root_is_still_running(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    await clean_pg_conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'running' WHERE id = $1",
        uuid.UUID(source_id),
    )

    app = admin_app(module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        panel = await client.get(f"/api/runs/{source_id}/nodes/src")
    assert panel.status_code == 200
    assert panel.json()["status"] == "succeeded"
    assert panel.json()["can_fork"] is False


@pytest.mark.integration
async def test_workflow_diff_page_bounds_large_error_fields(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    run_a = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    run_b = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    huge_class = "E" * 12_000
    huge_message = "M" * 12_000
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs '
        "SET error_class = $1, error_message = $2 "
        "WHERE (metadata->>'flow_id')::uuid = $3 AND step_key = 'src'",
        huge_class,
        huge_message,
        uuid.UUID(run_a),
    )

    app = admin_app(module_pg_pool, schema, workflow_app=app_obj)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/workflows/{run_a}/diff/{run_b}?step=src")
    assert resp.status_code == 200
    assert huge_class not in resp.text
    assert huge_message not in resp.text
    assert "more characters" in resp.text or "truncated" in resp.text.lower()


@pytest.mark.integration
async def test_admin_fork_idempotency_key_replays_one_run_and_refuses_conflicts(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    roots_before = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    audit_before = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".admin_audit WHERE action = 'workflow.fork'"
        )
    )
    app = admin_app(module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        csrf = _csrf_of(client)
        form = {
            "csrf_token": csrf,
            "override": json.dumps("admin-override"),
            "reason": "retry after a dropped response",
            "idempotency_key": "admin-fork-nonce-1",
        }
        created = await client.post(f"/api/runs/{source_id}/nodes/src/fork", data=form)
        assert created.status_code == 200, created.text
        created_body = created.json()
        assert created_body["created"] is True
        fork_id = created_body["run_id"]

        # The lost-response retry adopts the already-committed fork: same
        # run, no duplicate, and zero duplicate audit rows.
        retried = await client.post(f"/api/runs/{source_id}/nodes/src/fork", data=form)
        assert retried.status_code == 200, retried.text
        retried_body = retried.json()
        assert retried_body["run_id"] == fork_id
        assert retried_body["created"] is False

        # Reusing the key with a different request is a conflict, audited.
        conflicted = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={**form, "override": json.dumps("different-override")},
        )
        assert conflicted.status_code == 409, conflicted.text

        # A malformed key is refused before any fork work.
        malformed = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={**form, "idempotency_key": "bad key"},
        )
        assert malformed.status_code == 400, malformed.text

        trailing_newline = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={**form, "idempotency_key": "looks-valid\n"},
        )
        assert trailing_newline.status_code == 400, trailing_newline.text

        duplicated = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={
                "csrf_token": csrf,
                "override": json.dumps("admin-override"),
                "reason": "duplicate nonce fields",
                "idempotency_key": ["first-nonce", "second-nonce"],
            },
        )
        assert duplicated.status_code == 400, duplicated.text
        assert "single value" in duplicated.json()["detail"]

    roots_after = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots_after == roots_before + 1, "the replay must not create a second fork"
    audit_rows = await clean_pg_conn.fetch(
        f"SELECT detail FROM \"{schema}\".admin_audit WHERE action = 'workflow.fork' "
        "AND target_id = $1 ORDER BY id",
        source_id,
    )
    assert len(audit_rows) == audit_before + 5, (
        "one applied fork, one audited 409 conflict, and three audited 400 refusals"
    )
    applied = _decode_detail(audit_rows[-5]["detail"])
    assert applied["fork_run_id"] == fork_id
    assert "refused" not in applied
    assert "already names a fork" in str(audit_rows[-4]["detail"])
    assert "idempotency_key" in str(audit_rows[-3]["detail"])
    assert "idempotency_key" in str(audit_rows[-2]["detail"])
    assert "single value" in str(audit_rows[-1]["detail"])


def test_node_panel_result_face_carries_walk_truncation_and_redaction_flags() -> None:
    from types import SimpleNamespace

    from taskq._io_redact import BoundedValueView
    from taskq.web.admin._wf_actions import (  # pyright: ignore[reportPrivateUsage]  # Why: the panel's JSON I/O face is this suite's owning contract.
        _PANEL_FIELD_CAP_CHARS,
        _panel_io_from_step_io,
    )

    def _face(
        result: BoundedValueView,
        *,
        wf_collect_truncated: dict[str, object] | None = None,
    ) -> dict[str, object]:
        return _panel_io_from_step_io(
            SimpleNamespace(
                input=None,
                result=result,
                capture=None,
                capture_suppressed=False,
                capture_pruned=False,
                wf_collect_truncated=wf_collect_truncated,
                status="succeeded",
            )
        )

    clean = _face(BoundedValueView(value={"n": 1}, truncated=False, redacted=False))
    assert clean["result"] == {
        "text": '{"n":1}',
        "truncated": False,
        "value_truncated": False,
        "redacted": False,
    }

    walk_cut = _face(BoundedValueView(value={"n": 1}, truncated=True, redacted=False))
    assert walk_cut["result"] == {
        "text": '{"n":1}',
        "truncated": False,
        "value_truncated": True,
        "redacted": False,
    }, (
        "a walk-truncated result keeps display truncated false when post-redaction "
        "text fits the panel cap, and sets value_truncated so fork pre-fill refuses it"
    )

    collect_cut = _face(
        BoundedValueView(value=["a", "b"], truncated=False, redacted=False),
        wf_collect_truncated={"count": 3},
    )
    assert collect_cut["result"] == {
        "text": '["a","b"]',
        "truncated": False,
        "value_truncated": True,
        "redacted": False,
    }, "a persistence-truncated bounded collect must never pre-fill as a complete override"

    display_cut = _face(
        BoundedValueView(
            value={"blob": "x" * (_PANEL_FIELD_CAP_CHARS + 50)},
            truncated=False,
            redacted=False,
        )
    )
    display_result = cast("dict[str, object]", display_cut["result"])
    assert display_result["truncated"] is True
    assert display_result["value_truncated"] is False
    assert display_result["redacted"] is False

    masked = _face(BoundedValueView(value={"token": "***"}, truncated=False, redacted=True))
    assert masked["result"] == {
        "text": '{"token":"***"}',
        "truncated": False,
        "value_truncated": False,
        "redacted": True,
    }, "the JS refuses to pre-fill mask text exactly when this flag is set"


@pytest.mark.integration
async def test_admin_node_panel_marks_persistence_truncated_collect_without_receipt(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    # Replace src's result with a bounded-collect envelope whose prefix fits the
    # display walk budget and whose metadata has no wf_collect_truncated receipt.
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs '
        "SET result = $1::jsonb, metadata = metadata - 'wf_collect_truncated' "
        "WHERE (metadata->>'flow_id')::uuid = $2 AND step_key = 'src'",
        json.dumps({"value": ["prefix-item"], "__truncated__": 5, "detail_home": "children"}),
        source_id,
    )

    app = admin_app(module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/runs/{source_id}/nodes/src")

    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["io"]["result"]["truncated"] is False
    assert payload["io"]["result"]["value_truncated"] is True
    assert "persistence cap" in payload["io"]["result"]["walk_note"]


@pytest.mark.integration
async def test_node_panel_enforces_actions_gate_on_http_and_fails_closed_on_direct_call(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
) -> None:
    from uuid import UUID

    from fastapi import FastAPI

    from taskq.web.admin import setup_admin_state

    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")

    enabled_app = admin_app(
        module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth()
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=enabled_app), base_url="http://test"
    ) as client:
        enabled_resp = await client.get(f"/api/runs/{source_id}/nodes/src")
    assert enabled_resp.status_code == 200, enabled_resp.text
    assert enabled_resp.json()["can_fork"] is True

    disabled_app = admin_app(
        module_pg_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth()
    )
    disabled_app.state.taskq_settings.admin_actions_enabled = False
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=disabled_app), base_url="http://test"
    ) as client:
        disabled_resp = await client.get(f"/api/runs/{source_id}/nodes/src")
    assert disabled_resp.status_code == 200, disabled_resp.text
    assert disabled_resp.json()["can_fork"] is False

    # Direct endpoint invocation without settings receives FastAPI's Depends
    # default and must fail closed on can_fork rather than raising AttributeError.
    bundle = create_router(
        module_pg_pool,
        schema=schema,
        base_path="",
        workflow_app=app_obj,
        auth_dependency=_fixed_auth(),
    )
    setup_admin_state(FastAPI(), bundle)
    endpoint = next(
        route.endpoint  # pyright: ignore[reportAttributeAccessIssue]  # Why: matched route is an APIRoute carrying endpoint.
        for route in bundle.router.routes
        if getattr(route, "name", "") == "node_panel"
    )
    direct = await endpoint(
        UUID(source_id), "src", pool=module_pg_pool, schema=schema, wf_app=app_obj
    )
    assert direct["key"] == "src"
    assert direct["can_fork"] is False


@pytest.mark.integration
async def test_admin_fork_answers_audited_504_when_the_write_times_out(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    fork_app_module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.workflows import fork as fork_module

    schema = module_pg_schema.schema_name
    app_obj = fork_app_module.app
    source_id = await _seed_run(module_pg_pool, schema, app_obj, name="fork_admin_flow")
    roots_before = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    monkeypatch.setattr(fork_module, "FORK_WRITE_TIMEOUT_SECONDS", 0.5)
    sql = fork_sql(schema)
    # Two real in-transaction pauses, each (300 ms server-side) under the
    # 500 ms per-statement ceiling, cumulatively past the 0.5 s outer
    # deadline (no row lock, so the deadline refusal cannot be pre-empted
    # by the lock timeout a competing FOR UPDATE would now fire first).
    pause_pool = InTransactionPausePool(
        module_pg_pool,
        pauses={
            sql.source_root_lock: 0.3,
            sql.source_node_snapshot: 0.3,
        },
    )
    app = admin_app(pause_pool, schema, workflow_app=app_obj, auth_dependency=_fixed_auth())

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        csrf = _csrf_of(client)
        timed_out = await client.post(
            f"/api/runs/{source_id}/nodes/src/fork",
            data={
                "csrf_token": csrf,
                "override": json.dumps("admin-override"),
                "reason": "must time out",
            },
        )

    assert timed_out.status_code == 504, timed_out.text
    assert timed_out.headers["retry-after"] == "2"
    assert "rolled back" in timed_out.json()["detail"]
    assert "retry" in timed_out.json()["detail"]
    assert (
        int(
            await clean_pg_conn.fetchval(
                f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    ), "the timed-out fork must leave zero committed rows"
    refusal = await clean_pg_conn.fetchrow(
        f"SELECT detail FROM \"{schema}\".admin_audit WHERE action = 'workflow.fork' "
        "AND target_id = $1 ORDER BY id DESC LIMIT 1",
        source_id,
    )
    assert refusal is not None
    assert "refused" in _decode_detail(refusal["detail"])
    assert "deadline" in str(refusal["detail"])
