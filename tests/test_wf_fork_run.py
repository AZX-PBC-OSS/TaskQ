# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier; every value is $-bound.
"""Behavioural contract for workflow run forking.

Unit cases cover compile-time return metadata, the reserved root metadata
key, pure DAG cut planning across static joins, skip predicates, loops, Exit
recovery and input replacement, and every typed refusal before a write
transaction. Real-PostgreSQL cases cover atomic fork creation and replay
through real ``FlowRunner`` workers, seeded-row invariants, cache bypass,
Exit recovery, input replacement, loop overrides, idempotency, admission,
audit and decision events, and source immutability.
"""

from __future__ import annotations

import asyncio
import enum
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel, ConfigDict, Field

from taskq._ids import new_uuid
from taskq._json import loads as _json_loads
from taskq.backend._protocol import JobId
from taskq.exceptions import MaxActiveRunsExceededError
from taskq.testing.otel import (
    counter_data_points,
    histogram_points,
    setup_meter,
)
from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    Done,
    Exit,
    FiniteReservationCohort,
    FlowRunner,
    ForkOverrideValidationError,
    ForkPlanTooLargeError,
    ForkRequestConflictError,
    ForkRunResult,
    ForkSourceNotFoundError,
    ForkSourceNotTerminalError,
    ForkSourceStateError,
    ForkTimeoutError,
    ForkWorkflowMismatchError,
    Promise,
    Refine,
    Route,
    RouteArm,
    RunReviewer,
    Step,
    StepContext,
    StepOverride,
    UnsupportedForkTargetError,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    gather,
    loop,
    map_source,
    read_map_aggregate,
    route,
    sink,
    step,
)
from taskq.workflows import fork as fork_module
from taskq.workflows._root_metadata import (
    RESERVED_ROOT_METADATA_KEYS,
    refuse_reserved_root_metadata,
)
from taskq.workflows._sql_fork import fork_sql
from taskq.workflows.api._app import CompiledWorkflow
from taskq.workflows.api._graph import BodyFn, NodeDecl, result_type_from_body
from taskq.workflows.fork import (
    ForkCut,
    ForkSourceRow,
    _preserve_copied_exit_skips,
    compute_fork_cut,
    enforce_fork_plan_budget,
    fork_plan_sizes,
    plan_fork,
    validate_fork_source_rows,
)
from taskq.workflows.targets import StepTarget
from tests._wf_fixtures import (
    InTransactionPausePool,
    SingleCheckoutTimeoutPool,
    StatementFaultPool,
    StatementRecordingPool,
    decode_json_metadata,
    snapshot_workflow_run,
    unique_wf_suffix,
    workflow_rows_by_step,
)

_suffix = unique_wf_suffix


def _controlled_ids(prefix: str, start: int, step: int) -> Any:
    current = start

    def next_id() -> UUID:
        nonlocal current
        value = UUID(f"{prefix}{current:012x}")
        current += step
        return value

    return next_id


def _meta(row: asyncpg.Record) -> dict[str, Any]:
    return decode_json_metadata(row["metadata"])


# ── Module-level bodies and models (their annotations must resolve) ─────


class ForkEntry(BaseModel):
    doc_id: str = "doc-1"
    factor: int = 2


class ForkReport(BaseModel):
    n: int
    note: str = ""


class ForkAliasedInput(BaseModel):
    tenant: str = Field(alias="tenantId")


class ForkItem(BaseModel):
    value: str


class ForkFatItem(BaseModel):
    idx: int
    pad: str


class ForkFatRange(BaseModel):
    start: int
    count: int


class ForkFatSummary(BaseModel):
    count: int
    indices: list[int]


class ForkAudio(BaseModel):
    doc_id: str


class ForkLoopCarry(BaseModel):
    count: int


class ForkLoopOutcome(BaseModel):
    total: int


class ForkChainOutcome(enum.Enum):
    OK = "ok"


class ForkLooseReport(BaseModel):
    model_config = ConfigDict(extra="allow")
    n: int = 0
    note: str = ""


class _OpaqueUnvalidatedType:
    """Custom runtime object with no Pydantic core schema."""


if TYPE_CHECKING:  # pragma: no cover - intentionally absent at runtime
    from decimal import Decimal as _ForwardOnlyDecimal


type _QuotedForwardListAlias = list["_QuotedForwardFinding"]
type _QuotedForwardBareAlias = "_QuotedForwardFinding"
type _QuotedForwardAnnotatedAlias = Annotated[list["_QuotedForwardFinding"], Field(min_length=1)]


class _QuotedForwardFinding(BaseModel):
    n: int


async def _u_quoted_forward_list_step(ctx: StepContext, factor: int) -> _QuotedForwardListAlias:
    return [_QuotedForwardFinding(n=factor)]


async def _u_quoted_forward_bare_step(ctx: StepContext, factor: int) -> _QuotedForwardBareAlias:
    return _QuotedForwardFinding(n=factor)


async def _u_quoted_forward_annotated_step(
    ctx: StepContext, factor: int
) -> _QuotedForwardAnnotatedAlias:
    return [_QuotedForwardFinding(n=factor)]


type _AliasedLoopReturn = Done[ForkLoopOutcome] | Refine[ForkLoopCarry]
type _AliasedExitReturn = ForkReport | Exit[ForkReport]
type _AliasedReportList = list[ForkReport]
type _GenericExitReturn[T] = T | Exit[T]
type _GenericReportList[T] = list[T]
type _RecursiveJsonValue = (
    str | int | float | bool | list[_RecursiveJsonValue] | dict[str, _RecursiveJsonValue] | None
)
type _RecursiveLoopReturn = Done[_RecursiveJsonValue] | Refine[ForkLoopCarry]
type _IdentityAlias[T] = T
type _ForwardOnlyListAlias = list[_ForwardOnlyDecimal]
type _ConstAlias[T] = int
type _UnusedAlias[A, B] = list[A]
type _ReorderAlias[A, B] = dict[B, A]


class _UnresolvedForwardModel(BaseModel):
    item: _ForwardOnlyDecimal


async def _u_recursive_json_step(ctx: StepContext, payload: str) -> _RecursiveJsonValue:
    return payload


async def _u_recursive_loop_body(ctx: StepContext, carry: ForkLoopCarry) -> _RecursiveLoopReturn:
    return Done(carry.count)


async def _u_identity_report_step(ctx: StepContext, entry: ForkEntry) -> _IdentityAlias[ForkReport]:
    return ForkReport(n=entry.factor, note="identity")


async def _u_forward_alias_step(ctx: StepContext) -> _ForwardOnlyListAlias:
    return []


async def _u_unresolved_forward_step(ctx: StepContext) -> _UnresolvedForwardModel:
    return _UnresolvedForwardModel.model_construct(item="placeholder")


async def _u_generic_exit_step(
    ctx: StepContext, entry: ForkEntry
) -> _GenericExitReturn[ForkReport]:
    return Exit(ForkReport(n=entry.factor, note="generic-exit"))


async def _u_generic_report_list(
    ctx: StepContext, entry: ForkEntry
) -> _GenericReportList[ForkReport]:
    return [ForkReport(n=entry.factor, note="generic-item")]


async def _u_aliased_loop_body(ctx: StepContext, carry: ForkLoopCarry) -> _AliasedLoopReturn:
    return Done(ForkLoopOutcome(total=carry.count))


async def _u_aliased_exit_step(ctx: StepContext, entry: ForkEntry) -> _AliasedExitReturn:
    return Exit(ForkReport(n=entry.factor, note="exit"))


async def _u_aliased_report_list(ctx: StepContext, entry: ForkEntry) -> _AliasedReportList:
    return [ForkReport(n=entry.factor, note="item")]


async def _u_annotated_positive(ctx: StepContext, entry: ForkEntry) -> Annotated[int, Field(gt=0)]:
    return entry.factor


async def _u_annotated_exit_positive(
    ctx: StepContext, entry: ForkEntry
) -> Exit[Annotated[int, Field(gt=0)]]:
    return Exit(entry.factor)


class ForkTagCounted(BaseModel):
    kind: Literal["cat"]
    n: int


class ForkTagDefault(BaseModel):
    kind: Literal["dog"] = "dog"
    note: str = "good"


async def _u_annotated_tagged(
    ctx: StepContext, entry: ForkEntry
) -> Annotated[ForkTagCounted | ForkTagDefault, Field(discriminator="kind")]:
    return ForkTagCounted(kind="cat", n=entry.factor)


async def _u_annotated_tagged_loop(
    ctx: StepContext, carry: ForkLoopCarry
) -> Annotated[Done[ForkTagCounted] | Refine[ForkLoopCarry], Field(discriminator="kind")]:
    return Done(ForkTagCounted(kind="cat", n=carry.count))


async def _u_opaque_return(ctx: StepContext, entry: ForkEntry) -> _OpaqueUnvalidatedType:
    return _OpaqueUnvalidatedType()


async def _u_loose_base(ctx: StepContext, entry: ForkEntry) -> ForkLooseReport:
    return ForkLooseReport(n=entry.factor, note="base")


async def _u_loose_stop(ctx: StepContext, report: ForkLooseReport) -> Exit[ForkLooseReport]:
    return Exit(ForkLooseReport(n=report.n + 100, note="exit"))


async def _u_loose_tail1(ctx: StepContext, report: ForkLooseReport) -> ForkLooseReport:
    return ForkLooseReport(n=report.n + 1, note=f"tail1:{report.note}")


async def _u_loose_tail2(ctx: StepContext, report: ForkLooseReport) -> ForkLooseReport:
    extras = dict(report.model_extra or {})
    return ForkLooseReport(n=report.n + 1, note=f"tail2-extras={extras}")


async def _u_tagged_report(ctx: StepContext, tag: str) -> ForkReport:
    return ForkReport(n=1, note=tag)


_CALLS: dict[str, int] = {}
_CACHE_CALLS: dict[str, int] = {}


def _bump(name: str) -> None:
    _CALLS[name] = _CALLS.get(name, 0) + 1


async def _u_base(ctx: StepContext, entry: ForkEntry) -> ForkReport:
    _bump("base")
    return ForkReport(n=entry.factor, note=f"{entry.doc_id}:base")


async def _u_left(ctx: StepContext, report: ForkReport) -> ForkReport:
    _bump("left")
    return ForkReport(n=report.n + 1, note="left")


async def _u_right(ctx: StepContext, report: ForkReport) -> ForkReport:
    _bump("right")
    return ForkReport(n=report.n + 2, note="right")


async def _u_combine(ctx: StepContext, reports: list[ForkReport]) -> ForkReport:
    _bump("combine")
    return ForkReport(
        n=sum(report.n for report in reports),
        note="+".join(report.note for report in reports),
    )


async def _u_after(ctx: StepContext, report: ForkReport) -> ForkReport:
    _bump("after")
    return ForkReport(n=report.n * 10, note=f"after:{report.note}")


async def _u_emit_fat_half(ctx: StepContext, spec: ForkFatRange) -> list[ForkFatItem]:
    return [ForkFatItem(idx=i, pad="p" * 500) for i in range(spec.start, spec.start + spec.count)]


async def _u_consume_fat(ctx: StepContext, items: list[ForkFatItem]) -> ForkFatSummary:
    _bump("fat_consumer")
    return ForkFatSummary(count=len(items), indices=[item.idx for item in items])


async def _u_emit_report_tuple(ctx: StepContext) -> tuple[ForkReport, ...]:
    return (ForkReport(n=1), ForkReport(n=2))


async def _u_emit_optional_report_list(ctx: StepContext) -> list[ForkReport] | None:
    return [ForkReport(n=1), ForkReport(n=2)]


async def _u_emit_report_sequence(ctx: StepContext) -> Sequence[ForkReport]:
    return [ForkReport(n=1), ForkReport(n=2)]


async def _u_skip_predicate_body(ctx: StepContext, report: ForkReport) -> ForkReport:
    _bump("skip_predicate")
    return ForkReport(n=report.n + 5, note="skipped")


def _always_skip(_state: object) -> bool:
    return True


def _skip_when_trigger_overrides_sibling(state: dict[str, object]) -> bool:
    results = cast("dict[str, dict[str, int]]", state["results"])
    return results["trigger"]["n"] != results["sibling"]["n"] - 2


async def _u_loop_body(
    ctx: StepContext, carry: ForkLoopCarry
) -> Done[ForkLoopOutcome] | Refine[ForkLoopCarry]:
    _bump("loop")
    return Done(ForkLoopOutcome(total=carry.count * 3))


async def _u_loop_after(ctx: StepContext, outcome: ForkLoopOutcome) -> ForkReport:
    _bump("loop_after")
    return ForkReport(n=outcome.total * 2, note="after-loop")


async def _u_exit_stop(ctx: StepContext, report: ForkReport) -> Exit[ForkReport]:
    _bump("exit_stop")
    return Exit(ForkReport(n=report.n + 100, note="exit"))


async def _u_exit_tail(ctx: StepContext, report: ForkReport) -> ForkReport:
    _bump("exit_tail")
    return ForkReport(n=report.n + 1, note="exit-tail-ran")


async def _u_fail(ctx: StepContext, report: ForkReport) -> ForkReport:
    _bump("fail")
    raise RuntimeError("source step failed")


async def _u_side_effect(ctx: StepContext, report: ForkReport) -> None:
    _bump("side_effect")


async def _u_input_reader(ctx: StepContext) -> ForkReport:
    _bump("input_reader")
    raw = ctx.input
    if isinstance(raw, dict):
        payload = cast("dict[str, object]", raw)
        doc_id = str(payload.get("doc_id", ""))
        factor = int(cast("int", payload.get("factor", 0)))
    else:
        doc_id = "missing"
        factor = 0
    return ForkReport(n=factor + 1, note=doc_id)


async def _u_map_source(ctx: StepContext, entry: ForkEntry) -> list[ForkItem]:
    _bump("map_source")
    return [ForkItem(value=entry.doc_id), ForkItem(value="second")]


async def _u_map_item(ctx: StepContext, item: ForkItem) -> ForkReport:
    _bump("map_item")
    return ForkReport(n=len(item.value), note=item.value)


def _u_map_total(values: list[dict[str, int]]) -> int:
    return sum(value["n"] for value in values)


async def _u_route_source(ctx: StepContext, entry: ForkEntry) -> list[ForkItem | ForkAudio]:
    return [ForkItem(value=entry.doc_id)]


async def _u_route_item(ctx: StepContext, item: ForkItem) -> ForkReport:
    return ForkReport(n=1, note=item.value)


async def _u_route_audio(ctx: StepContext, item: ForkAudio) -> ForkReport:
    return ForkReport(n=2, note=item.doc_id)


async def _u_chain_step(ctx: StepContext, item: object) -> ForkChainOutcome:
    return ForkChainOutcome.OK


async def _u_chain_source(ctx: StepContext) -> None:
    return None


async def _u_chain_after(ctx: StepContext, summary: ChainBarrierSummary) -> ForkReport:
    return ForkReport(n=1, note=str(type(summary).__name__))


_FORK_CHAIN = Chain(
    name="fork_chain_def",
    start="chain_step",
    steps={
        "chain_step": Step(
            body=_u_chain_step,
            outcomes=ForkChainOutcome,
            route=Route({ForkChainOutcome.OK: DONE}),
        )
    },
)


async def _cache_a(ctx: StepContext, entry: ForkEntry) -> ForkReport:
    return ForkReport(n=entry.factor, note=entry.doc_id)


async def _cache_b(ctx: StepContext, report: ForkReport) -> ForkReport:
    _CACHE_CALLS["b"] = _CACHE_CALLS.get("b", 0) + 1
    return ForkReport(n=report.n + 10, note="b")


async def _cache_c(ctx: StepContext, report: ForkReport) -> ForkReport:
    _CACHE_CALLS["c"] = _CACHE_CALLS.get("c", 0) + 1
    return ForkReport(n=report.n + 1, note="c")


@pytest.fixture(autouse=True)
def _reset_calls() -> None:
    _CALLS.clear()
    _CACHE_CALLS.clear()


# ── Workflow builders ───────────────────────────────────────────────────


def _static_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_static_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        base = step(_u_base, ForkEntry(), key="base")
        left = step(_u_left, base, key="left")
        right = step(_u_right, base, key="right")
        joined = gather([left, right])
        return build(step(_u_combine, joined, key="final"))

    app.get(workflow_name)
    return app, workflow_name


def _loop_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_loop_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        refined = loop(
            "refine",
            _u_loop_body,
            initial=ForkLoopCarry(count=1),
            max_iterations=3,
        )
        return build(step(_u_loop_after, refined, key="after_loop"))

    app.get(workflow_name)
    return app, workflow_name


def _exit_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_exit_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        head = step(_u_base, ForkEntry(), key="head")
        stop = step(_u_exit_stop, head, key="stop")
        tail = step(_u_exit_tail, stop, key="tail")
        return build(tail)

    app.get(workflow_name)
    return app, workflow_name


def _exit_recovery_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_exit_recovery_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        head = step(_u_base, ForkEntry(), key="head")
        stop = step(_u_exit_stop, head, key="stop")
        tail = step(_u_exit_tail, stop, key="tail")
        return build(step(_u_after, tail, key="final"))

    app.get(workflow_name)
    return app, workflow_name


def _exit_branch_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_exit_branch_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        head = step(_u_base, ForkEntry(), key="head")
        stop = step(_u_exit_stop, head, key="stop")
        sibling = step(_u_right, head, key="sibling")
        joined = gather([stop, sibling])
        return build(step(_u_combine, joined, key="final"))

    app.get(workflow_name)
    return app, workflow_name


def _failed_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_failed_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        base = step(_u_base, ForkEntry(), key="base")
        failed = step(_u_fail, base, key="failed", max_attempts=1)
        return build(failed)

    app.get(workflow_name)
    return app, workflow_name


def _input_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_input_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        reader = step(_u_input_reader, key="reader")
        return build(step(_u_after, reader, key="after"))

    app.get(workflow_name)
    return app, workflow_name


def _cache_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_cache_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        first = step(_cache_a, ForkEntry(doc_id="cache-doc", factor=2), key="a")
        cached = step(_cache_b, first, key="b", cache=True, cache_ttl=3600.0)
        return build(step(_cache_c, cached, key="c"))

    app.get(workflow_name)
    return app, workflow_name


def _map_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_map_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        source = step(_u_map_source, ForkEntry(), key="media")
        mapped = map_source(source, _u_map_item)
        return build(step(_u_combine, mapped, key="done"))

    app.get(workflow_name)
    return app, workflow_name


def _route_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_route_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        source = step(_u_route_source, ForkEntry(), key="media")
        routed = route(
            source,
            {
                ForkItem: RouteArm(body=_u_route_item),
                ForkAudio: RouteArm(body=_u_route_audio),
            },
        )
        return build(step(_u_combine, routed, key="done"))

    app.get(workflow_name)
    return app, workflow_name


def _chain_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_chain_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[ForkReport]:
        source = chain_source(_FORK_CHAIN, _u_chain_source, key="stream")
        barrier = chain_barrier(source)
        return build(step(_u_chain_after, barrier, key="after_chain"))

    app.get(workflow_name)
    return app, workflow_name


def _source_row(
    step_key: str,
    *,
    status: str = "succeeded",
    result: str | None = '{"value": {"n": 1}}',
    result_missing: bool = False,
    result_expired: bool = False,
    result_truncated: bool | None = None,
) -> ForkSourceRow:
    # result_truncated mirrors what the snapshot projection folds in SQL:
    # the marker probe on the loaded copy result, unless a test pins the
    # flag explicitly (the metadata-receipt arm).
    decoded: object = _json_loads(result) if isinstance(result, str) else result
    carries_marker = isinstance(decoded, dict) and "__truncated__" in decoded
    return ForkSourceRow(
        job_id=JobId(new_uuid()),
        step_key=step_key,
        status=status,
        attempt=1,
        result_size_bytes=None if result is None else len(result.encode("utf-8")),
        result_expires_at=None,
        result_missing=result_missing,
        result_expired=result_expired,
        metadata_md5="metadata",
        copy_result=result,
        copy_payload="{}",
        copy_loaded=True,
        metadata={},
        result_truncated=carries_marker if result_truncated is None else result_truncated,
    )


class _ConcurrentMutationPool(StatementRecordingPool):
    """Real-pool proxy that commits one concurrent source mutation mid-fork.

    The mutation runs on the write transaction's checkout (between the
    preflight snapshot and the locked re-read) through the caller's own
    side connection, exactly the concurrent-writer window the fingerprint
    comparison exists to catch.
    """

    def __init__(self, pool: asyncpg.Pool, *, mutate: Any) -> None:
        super().__init__(pool)
        self._mutate = mutate
        self._checkouts = 0

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
        self._checkouts += 1
        if self._checkouts == 2:
            # Checkout 1 is the preflight read region; checkout 2 opens the
            # write transaction, so the mutation lands between the snapshots.
            await self._mutate()
        async with super().acquire(**kwargs) as conn:
            yield conn


# ── Unit: compile-time metadata and reserved root metadata ──────────────


def test_compile_time_result_types_cover_step_gather_join_and_loop() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    assert compiled.nodes["base"].result_type is ForkReport
    assert compiled.nodes["final"].result_type is ForkReport
    gather_node = compiled.nodes["gather"]
    assert gather_node.result_type == list[ForkReport]
    assert result_type_from_body(_u_exit_stop) is ForkReport
    assert result_type_from_body(_u_loop_body) is not ForkReport  # helper only unwraps Exit
    loop_app, loop_name = _loop_workflow()
    loop_compiled = loop_app.get(loop_name)
    assert loop_compiled.nodes["refine"].result_type is ForkLoopOutcome
    map_app, map_name = _map_workflow()
    map_compiled = map_app.get(map_name)
    assert map_compiled.nodes["media.join"].result_type == list[ForkReport]
    route_app, route_name = _route_workflow()
    route_compiled = route_app.get(route_name)
    assert route_compiled.nodes["media.join"].result_type == list[ForkReport | ForkReport]


def test_reserved_root_metadata_rejects_wf_fork() -> None:
    assert "wf_fork" in RESERVED_ROOT_METADATA_KEYS
    with pytest.raises(ValueError, match="wf_fork"):
        refuse_reserved_root_metadata({"wf_fork": {"forked_from_run_id": "forged"}})


def test_pep695_type_aliases_and_schema_errors_honour_fork_override_validation() -> None:
    # 1. PEP 695 alias inside Done[...] must validate overrides instead of collapsing to object.
    loop_app = WorkflowApp()
    loop_name = f"wf_fork_alias_loop_{_suffix()}"

    @loop_app.workflow(loop_name)
    def _loop_flow() -> Promise[Any]:
        return build(loop("refine", _u_aliased_loop_body, initial=ForkLoopCarry(count=1)))

    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            loop_app.get(loop_name),
            source_run_id=JobId(new_uuid()),
            overrides={"refine": {"total": "not-an-int"}},
        )

    # 2. PEP 695 alias wrapping an Exit union must accept a valid data override.
    exit_app = WorkflowApp()
    exit_name = f"wf_fork_alias_exit_{_suffix()}"

    @exit_app.workflow(exit_name)
    def _exit_flow() -> Promise[_AliasedExitReturn]:
        return build(step(_u_aliased_exit_step, ForkEntry(), key="stop"))

    exit_plan = plan_fork(
        exit_app.get(exit_name),
        source_run_id=JobId(new_uuid()),
        overrides={"stop": ForkReport(n=5, note="override")},
    )
    assert exit_plan.overridden_steps == ("stop",)

    # 3. PEP 695 alias for a list parent in gather must accept a flattened list override.
    gather_app = WorkflowApp()
    gather_name = f"wf_fork_alias_gather_{_suffix()}"

    @gather_app.workflow(gather_name)
    def _gather_flow() -> Promise[ForkReport]:
        left = step(_u_aliased_report_list, ForkEntry(), key="left")
        right = step(_u_aliased_report_list, ForkEntry(), key="right")
        joined = gather([left, right])
        return build(step(_u_combine, joined, key="final"))

    gather_plan = plan_fork(
        gather_app.get(gather_name),
        source_run_id=JobId(new_uuid()),
        overrides={"gather": [ForkReport(n=7, note="flat")]},
    )
    assert gather_plan.overridden_steps == ("gather",)

    # 4. Schema-generation failures must surface as typed ForkOverrideValidationError.
    opaque_app = WorkflowApp()
    opaque_name = f"wf_fork_opaque_return_{_suffix()}"

    @opaque_app.workflow(opaque_name)
    def _opaque_flow() -> Promise[Any]:
        return build(step(_u_opaque_return, ForkEntry(), key="opaque"))

    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            opaque_app.get(opaque_name),
            source_run_id=JobId(new_uuid()),
            overrides={"opaque": {"any": "value"}},
        )


def test_parameterized_pep695_aliases_specialize_fork_result_types() -> None:
    exit_app = WorkflowApp()
    exit_name = f"wf_fork_generic_alias_exit_{_suffix()}"

    @exit_app.workflow(exit_name)
    def _exit_flow() -> Promise[_GenericExitReturn[ForkReport]]:
        return build(step(_u_generic_exit_step, ForkEntry(), key="stop"))

    exit_plan = plan_fork(
        exit_app.get(exit_name),
        source_run_id=JobId(new_uuid()),
        overrides={"stop": ForkReport(n=5, note="override")},
    )
    assert exit_plan.overridden_steps == ("stop",)

    gather_app = WorkflowApp()
    gather_name = f"wf_fork_generic_alias_gather_{_suffix()}"

    @gather_app.workflow(gather_name)
    def _gather_flow() -> Promise[ForkReport]:
        left = step(_u_generic_report_list, ForkEntry(), key="left")
        right = step(_u_generic_report_list, ForkEntry(), key="right")
        joined = gather([left, right])
        return build(step(_u_combine, joined, key="final"))

    gather_compiled = gather_app.get(gather_name)
    assert gather_compiled.nodes["gather"].result_type == list[ForkReport]
    gather_plan = plan_fork(
        gather_compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"gather": [ForkReport(n=7, note="flat")]},
    )
    assert gather_plan.overridden_steps == ("gather",)


def test_annotated_metadata_survives_to_fork_override_validation() -> None:
    # Field constraints and union discriminators ride ``Annotated`` metadata;
    # the alias-resolution walk must not strip the shell before the declared
    # result type reaches override validation.
    constraint_app = WorkflowApp()
    constraint_name = f"wf_fork_annotated_constraint_{_suffix()}"

    @constraint_app.workflow(constraint_name)
    def _constraint_flow() -> Promise[Any]:
        return build(step(_u_annotated_positive, ForkEntry(), key="positive"))

    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            constraint_app.get(constraint_name),
            source_run_id=JobId(new_uuid()),
            overrides={"positive": -1},
        )
    assert plan_fork(
        constraint_app.get(constraint_name),
        source_run_id=JobId(new_uuid()),
        overrides={"positive": 5},
    ).overridden_steps == ("positive",)

    # The same constraint under an ``Exit[...]`` payload shell.
    exit_wrapped_app = WorkflowApp()
    exit_wrapped_name = f"wf_fork_annotated_exit_{_suffix()}"

    @exit_wrapped_app.workflow(exit_wrapped_name)
    def _exit_wrapped_flow() -> Promise[Any]:
        return build(step(_u_annotated_exit_positive, ForkEntry(), key="stop"))

    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            exit_wrapped_app.get(exit_wrapped_name),
            source_run_id=JobId(new_uuid()),
            overrides={"stop": -1},
        )

    # A discriminated union's discriminator must survive: with it present, a
    # payload missing the tag key is refused, where the stripped union would
    # accept it through the member whose tag defaults.
    tagged_app = WorkflowApp()
    tagged_name = f"wf_fork_annotated_tagged_{_suffix()}"

    @tagged_app.workflow(tagged_name)
    def _tagged_flow() -> Promise[Any]:
        return build(step(_u_annotated_tagged, ForkEntry(), key="tagged"))

    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            tagged_app.get(tagged_name),
            source_run_id=JobId(new_uuid()),
            overrides={"tagged": {"note": "missing-kind"}},
        )
    assert plan_fork(
        tagged_app.get(tagged_name),
        source_run_id=JobId(new_uuid()),
        overrides={"tagged": {"kind": "cat", "n": 3}},
    ).overridden_steps == ("tagged",)

    # The whole-loop result type keeps the shell's discriminator through the
    # Done-payload extraction, so a whole-node override is held to the tag.
    loop_app = WorkflowApp()
    loop_name = f"wf_fork_annotated_loop_{_suffix()}"

    @loop_app.workflow(loop_name)
    def _tagged_loop_flow() -> Promise[Any]:
        return build(loop("refine", _u_annotated_tagged_loop, initial=ForkLoopCarry(count=1)))

    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            loop_app.get(loop_name),
            source_run_id=JobId(new_uuid()),
            overrides={"refine": {"n": 3}},
        )
    assert plan_fork(
        loop_app.get(loop_name),
        source_run_id=JobId(new_uuid()),
        overrides={"refine": {"kind": "cat", "n": 3}},
    ).overridden_steps == ("refine",)


def test_pep695_recursive_identity_and_forward_aliases_compile_cleanly() -> None:
    # Recursive, identity, and TYPE_CHECKING-only PEP 695 aliases are valid
    # Python return annotations and must never break ordinary workflow
    # compilation (step, cached step, loop, or gather).
    recursive_app = WorkflowApp()
    recursive_name = f"wf_fork_recursive_alias_{_suffix()}"

    @recursive_app.workflow(recursive_name)
    def _recursive_flow() -> Promise[_RecursiveJsonValue]:
        return build(step(_u_recursive_json_step, "x", key="parse"))

    recursive_compiled = recursive_app.get(recursive_name)
    assert "parse" in recursive_compiled.nodes

    recursive_loop_app = WorkflowApp()
    recursive_loop_name = f"wf_fork_recursive_loop_alias_{_suffix()}"

    @recursive_loop_app.workflow(recursive_loop_name)
    def _recursive_loop_flow() -> Promise[Any]:
        return build(loop("refine", _u_recursive_loop_body, initial=ForkLoopCarry(count=1)))

    recursive_loop_compiled = recursive_loop_app.get(recursive_loop_name)
    assert "refine" in recursive_loop_compiled.nodes

    identity_app = WorkflowApp()
    identity_name = f"wf_fork_identity_alias_{_suffix()}"

    @identity_app.workflow(identity_name)
    def _identity_flow() -> Promise[ForkReport]:
        return build(step(_u_identity_report_step, ForkEntry(), key="one"))

    identity_compiled = identity_app.get(identity_name)
    assert identity_compiled.nodes["one"].result_type is not None

    forward_app = WorkflowApp()
    forward_name = f"wf_fork_forward_alias_{_suffix()}"

    @forward_app.workflow(forward_name)
    def _forward_flow() -> Promise[object]:
        return build(step(_u_forward_alias_step, key="load"))

    forward_compiled = forward_app.get(forward_name)
    assert "load" in forward_compiled.nodes

    # Parameterized aliases substitute by parameter identity, never by
    # position: Const ignores its parameter, Unused drops the unapplied one,
    # and Reorder's dict[B, A] cannot silently swap the substituted
    # arguments.
    from taskq.workflows.api._graph import unwrap_type_alias

    assert unwrap_type_alias(_ConstAlias[int]) is int
    assert unwrap_type_alias(_UnusedAlias[int, str]) == list[int]
    assert unwrap_type_alias(_ReorderAlias[int, str]) == dict[str, int]

    # A CACHED step returning a recursive alias walks the declared return
    # for the cache-opt-in's exit refusal, the walk that previously looped
    # forever on the alias's self-reference.
    cached_app = WorkflowApp()
    cached_name = f"wf_fork_cached_recursive_alias_{_suffix()}"

    @cached_app.workflow(cached_name)
    def _cached_flow() -> Promise[Any]:
        return build(step(_u_recursive_json_step, "x", key="parse", cache=True))

    cached_compiled = cached_app.get(cached_name)
    assert "parse" in cached_compiled.nodes

    # A gather over a recursive-alias member resolves the JSON array element
    # walk (the union-of-aliases recursion that previously overflowed the
    # stack).
    gather_app = WorkflowApp()
    gather_name = f"wf_fork_recursive_gather_alias_{_suffix()}"

    @gather_app.workflow(gather_name)
    def _gather_flow() -> Promise[Any]:
        source = step(_u_recursive_json_step, "x", key="parse")
        return build(step(_u_combine, gather([source]), key="tail"))

    gather_compiled = gather_app.get(gather_name)
    assert "tail" in gather_compiled.nodes


def test_fork_override_validation_refuses_pydantic_user_error_without_echoing_input() -> None:
    app = WorkflowApp()
    name = f"wf_fork_unresolved_forward_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[Any]:
        return build(step(_u_unresolved_forward_step, key="unresolved"))

    canary = "secret-override-canary-value"
    with pytest.raises(ForkOverrideValidationError) as exc_info:
        plan_fork(
            app.get(name),
            source_run_id=JobId(new_uuid()),
            overrides={"unresolved": {"item": canary}},
        )
    assert canary not in str(exc_info.value)


def test_fork_invalid_input_for_keyed_admission_raises_override_validation_error() -> None:
    from datetime import timedelta

    from taskq.ratelimit.refs import KeyedRateLimitRef, KeyedReservationRef

    suffix = _suffix()
    run_ref = KeyedReservationRef.typed(
        ForkAliasedInput,
        base_name=f"run-lock-{suffix}",
        key_fn=lambda payload: payload.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    step_rl = KeyedRateLimitRef.typed(
        ForkAliasedInput,
        base_name=f"step-rl-{suffix}",
        key_fn=lambda payload: payload.tenant,
        capacity=10,
        refill_per_second=10.0,
    )
    app = WorkflowApp()
    name = f"wf_fork_keyed_invalid_input_{suffix}"

    @app.workflow(name, run_reservations=(run_ref,))
    def _flow() -> Promise[ForkReport]:
        return build(step(_u_base, ForkEntry(), key="entry", rate_limits=(step_rl,)))

    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            app.get(name),
            source_run_id=JobId(new_uuid()),
            input={"unexpected": "missing-tenant"},
        )


def test_fork_map_source_override_with_unkeyable_item_is_refused_before_the_transaction() -> None:
    from taskq.ratelimit.refs import KeyedRateLimitRef

    class _ItemKey(BaseModel):
        tenant: str

    suffix = _suffix()
    item_rl = KeyedRateLimitRef.typed(
        _ItemKey,
        base_name=f"map-item-rl-{suffix}",
        key_fn=lambda payload: payload.tenant,
        capacity=10,
        refill_per_second=10.0,
    )
    app = WorkflowApp()
    name = f"wf_fork_map_keyed_item_{suffix}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        source = step(_u_map_source, ForkEntry(), key="media")
        mapped = map_source(source, _u_map_item, rate_limits=(item_rl,))
        return build(step(_u_combine, mapped, key="done"))

    # The items satisfy the source's declared return type; the keyed refs
    # still cannot resolve a bucket from them, and that refusal must land
    # in plan_fork, before any connection or write transaction opens.
    with pytest.raises(ForkOverrideValidationError) as exc_info:
        plan_fork(
            app.get(name),
            source_run_id=JobId(new_uuid()),
            overrides={"media": [ForkItem(value="alpha")]},
        )
    assert "keyed admission" in str(exc_info.value)


def test_fork_route_source_override_with_unkeyable_element_is_refused_before_the_transaction() -> (
    None
):
    from taskq.ratelimit.refs import KeyedRateLimitRef

    class _ElementKey(BaseModel):
        tenant: str

    suffix = _suffix()
    arm_rl = KeyedRateLimitRef.typed(
        _ElementKey,
        base_name=f"route-arm-rl-{suffix}",
        key_fn=lambda payload: payload.tenant,
        capacity=10,
        refill_per_second=10.0,
    )
    app = WorkflowApp()
    name = f"wf_fork_route_keyed_element_{suffix}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        source = step(_u_route_source, ForkEntry(), key="media")
        routed = route(
            source,
            {
                ForkItem: RouteArm(body=_u_route_item, rate_limits=(arm_rl,)),
                ForkAudio: RouteArm(body=_u_route_audio),
            },
        )
        return build(step(_u_combine, routed, key="done"))

    # The element routes to a declared arm; the arm's keyed refs cannot
    # resolve their bucket from it, and the same arm-first fallback the
    # runner's route fork applies refuses here at plan time.
    with pytest.raises(ForkOverrideValidationError) as exc_info:
        plan_fork(
            app.get(name),
            source_run_id=JobId(new_uuid()),
            overrides={"media": [ForkItem(value="alpha")]},
        )
    assert "keyed admission" in str(exc_info.value)


def test_fork_finite_cohort_rejection_is_typed_and_does_not_echo_the_key() -> None:
    from datetime import timedelta

    from taskq.ratelimit.refs import KeyedReservationRef

    suffix = _suffix()
    run_ref = KeyedReservationRef.typed(
        ForkAliasedInput,
        base_name=f"run-lock-{suffix}",
        key_fn=lambda payload: payload.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    cohort = FiniteReservationCohort(ref=run_ref, keys=("acme",))
    app = WorkflowApp()
    name = f"wf_fork_finite_cohort_{suffix}"

    @app.workflow(name, run_reservations=(cohort,))
    def _flow() -> Promise[ForkReport]:
        return build(step(_u_base, ForkEntry(), key="entry"))

    with pytest.raises(ForkOverrideValidationError) as exc_info:
        plan_fork(
            app.get(name),
            source_run_id=JobId(new_uuid()),
            input=ForkAliasedInput(tenantId="not-allowed"),
        )
    assert "keyed admission" in str(exc_info.value)
    assert "not-allowed" not in str(exc_info.value)


# ── Unit: DAG cut planning ──────────────────────────────────────────────


def test_gather_override_type_matches_flattened_list_parents() -> None:
    app = WorkflowApp()
    name = f"wf_fork_list_gather_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkFatSummary]:
        left = step(_u_emit_fat_half, ForkFatRange(start=0, count=2), key="left")
        right = step(_u_emit_fat_half, ForkFatRange(start=2, count=2), key="right")
        joined = gather([left, right])
        return build(step(_u_consume_fat, joined, key="final"))

    compiled = app.get(name)
    assert compiled.nodes["gather"].result_type == list[ForkFatItem]
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"gather": [ForkFatItem(idx=10, pad="replacement")]},
    )
    assert plan.overridden_steps == ("gather",)
    assert plan.pending_steps == ("final",)


def test_gather_override_type_matches_tuple_parents_flattened_by_jsonb() -> None:
    app = WorkflowApp()
    name = f"wf_fork_tuple_gather_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        left = step(_u_emit_report_tuple, key="left")
        right = step(_u_emit_report_tuple, key="right")
        joined = gather([left, right])
        return build(step(_u_combine, joined, key="final"))

    compiled = app.get(name)
    assert compiled.nodes["gather"].result_type == list[ForkReport]
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"gather": [ForkReport(n=10)]},
    )
    assert plan.pending_steps == ("final",)


@pytest.mark.parametrize(
    ("body", "unflattened_value"),
    [
        (_u_emit_optional_report_list, [[ForkReport(n=10)], None]),
        (_u_emit_report_sequence, [[ForkReport(n=10)], [ForkReport(n=11)]]),
    ],
    ids=["optional-list", "sequence"],
)
def test_gather_override_type_covers_array_and_non_array_parent_shapes(
    body: BodyFn, unflattened_value: object
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_optional_gather_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        left = step(body, key="left")
        right = step(body, key="right")
        joined = gather([left, right])
        return build(step(_u_combine, joined, key="final"))

    compiled = app.get(name)
    flat = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"gather": [ForkReport(n=10)]},
    )
    unflattened = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"gather": unflattened_value},
    )
    assert flat.pending_steps == unflattened.pending_steps == ("final",)
    with pytest.raises(ForkOverrideValidationError):
        plan_fork(
            compiled,
            source_run_id=JobId(new_uuid()),
            overrides={"gather": [42]},
        )


def test_cut_plans_static_gather_override_with_required_prerequisites() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"left": ForkReport(n=99)},
    )
    assert plan.overridden_steps == ("left",)
    assert plan.pending_steps == ("final", "gather")
    assert plan.copied_steps == ("base", "right")
    assert plan.required_copied_steps == ("right",)


def test_cut_requires_a_sunk_copied_map_join_for_read_side_aggregates() -> None:
    app = WorkflowApp()
    name = f"wf_fork_sunk_map_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        source = step(_u_map_source, ForkEntry(), key="media")
        mapped = map_source(source, _u_map_item)
        sink(mapped)
        base = step(_u_base, ForkEntry(), key="base")
        return build(step(_u_after, base, key="done"))

    compiled = app.get(name)
    cut = compute_fork_cut(
        compiled,
        overridden_steps=(),
        from_steps=("done",),
        input_replaced=False,
    )

    assert "media.join" in cut.copied_steps
    assert "media.join" in cut.required_copied_steps


def test_cut_taints_skip_predicates_flow_state_prerequisites() -> None:
    app = WorkflowApp()
    name = f"wf_fork_skip_cut_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        base = step(_u_base, ForkEntry(), key="base")
        optional = step(_u_skip_predicate_body, base, key="optional", skip=_always_skip)
        return build(optional)

    compiled = app.get(name)
    # Override the base so the skip-predicate node is re-run; a sibling copied
    # node would become required because the predicate reads the whole state.
    base2 = WorkflowApp()
    name2 = f"wf_fork_skip_cut2_{_suffix()}"

    @base2.workflow(name2)
    def _flow2() -> Promise[ForkReport]:
        root = step(_u_base, ForkEntry(), key="root")
        sibling = step(_u_after, root, key="sibling")
        optional = step(_u_skip_predicate_body, root, key="optional", skip=_always_skip)
        combined = gather([sibling, optional])
        return build(step(_u_combine, combined, key="final"))

    compiled2 = base2.get(name2)
    cut = compute_fork_cut(
        compiled2,
        overridden_steps=("root",),
        from_steps=(),
        input_replaced=False,
    )
    assert cut.overridden_steps == ("root",)
    assert "optional" in cut.pending_steps
    assert cut.copied_steps == ()
    assert "final" in cut.pending_steps
    assert compiled.nodes["optional"].result_type is ForkReport


def test_cut_loop_override_and_exit_recovery_closure() -> None:
    loop_app, loop_name = _loop_workflow()
    loop_compiled = loop_app.get(loop_name)
    loop_plan = plan_fork(
        loop_compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"refine": ForkLoopOutcome(total=42)},
    )
    assert loop_plan.overridden_steps == ("refine",)
    assert loop_plan.pending_steps == ("after_loop",)
    assert loop_plan.copied_steps == ()

    exit_app, exit_name = _exit_workflow()
    exit_compiled = exit_app.get(exit_name)
    exit_plan = plan_fork(
        exit_compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"stop": ForkReport(n=5)},
    )
    assert exit_plan.overridden_steps == ("stop",)
    assert exit_plan.pending_steps == ("tail",)
    assert exit_plan.copied_steps == ("head",)

    rerun_plan = plan_fork(
        exit_compiled,
        source_run_id=JobId(new_uuid()),
        from_steps={"stop"},
    )
    assert rerun_plan.pending_steps == ("stop", "tail")
    assert rerun_plan.copied_steps == ("head",)


def test_preserve_copied_exit_skips_keeps_from_steps_closure_live() -> None:
    app, name = _exit_recovery_workflow()
    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        from_steps={"tail"},
    )
    rows = {key: _source_row(key) for key in ("head", "stop", "tail", "final")}
    for key in ("tail", "final"):
        rows[key].metadata["wf_skip"] = {"cause": "exit", "source": "stop"}

    adjusted = _preserve_copied_exit_skips(compiled, plan, rows)

    assert adjusted.pending_steps == ("final", "tail")
    assert adjusted.copied_steps == ("head", "stop")

    override_plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"tail": ForkReport(n=3)},
    )
    revived = _preserve_copied_exit_skips(compiled, override_plan, rows)
    assert revived.overridden_steps == ("tail",)
    assert revived.pending_steps == ("final",)


def test_cut_input_replacement_taints_parentless_and_opaque_bodies() -> None:
    input_app, input_name = _input_workflow()
    input_compiled = input_app.get(input_name)
    plan = plan_fork(
        input_compiled,
        source_run_id=JobId(new_uuid()),
        input=None,
    )
    assert plan.input_replaced is True
    assert set(plan.pending_steps) == {"reader", "after"}
    assert plan.copied_steps == ()

    opaque_body = cast("BodyFn", object())
    readable_body = cast("BodyFn", _u_base)
    nodes = {
        "opaque": NodeDecl(
            key="opaque",
            actor="wf",
            queue="default",
            body=opaque_body,
            parents=("external",),
        ),
        "readable": NodeDecl(
            key="readable",
            actor="wf",
            queue="default",
            body=readable_body,
            parents=("external",),
        ),
    }
    compiled = CompiledWorkflow(
        name=f"wf_fork_opaque_{_suffix()}", nodes=nodes, sunk=(), terminal=None
    )
    opaque_cut = compute_fork_cut(
        compiled,
        overridden_steps=(),
        from_steps=(),
        input_replaced=True,
    )
    assert opaque_cut.pending_steps == ("opaque",)
    assert opaque_cut.copied_steps == ("readable",)


# ── Unit: typed refusals and source state validation ────────────────────


def test_fork_accepts_sequence_overrides_with_canonical_request_hash() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    source_id = JobId(new_uuid())
    value = ForkReport(n=9, note="sequence")

    mapped = plan_fork(compiled, source_run_id=source_id, overrides={"left": value})
    sequenced = plan_fork(
        compiled,
        source_run_id=source_id,
        overrides=[StepOverride(StepTarget("left"), value)],
    )

    assert sequenced.override_results == mapped.override_results
    assert sequenced.request_hash == mapped.request_hash
    assert sequenced.cut == mapped.cut


def test_fork_request_alias_and_empty_request_validation() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    with pytest.raises(ValueError, match="at least one"):
        plan_fork(compiled, source_run_id=JobId(new_uuid()))
    with pytest.raises(ValueError, match="disagree"):
        runner = FlowRunner(compiled, cast("Any", object()), "taskq")
        import asyncio

        asyncio.run(runner.fork_run(JobId(new_uuid()), key="one", run_key="two"))


def test_fork_write_timeout_rejects_zero_before_opening_a_pool() -> None:
    app, name = _static_workflow()
    runner = FlowRunner(app.get(name), cast("Any", object()), "taskq")

    with pytest.raises(ValueError, match="write_timeout must be a positive finite number"):
        asyncio.run(
            runner.fork_run(
                JobId(new_uuid()),
                overrides={"left": ForkReport(n=1)},
                write_timeout=0,
            )
        )


async def test_reviewer_write_timeout_is_validated_before_reading_the_source() -> None:
    app, _ = _static_workflow()
    pool = SingleCheckoutTimeoutPool(cast("asyncpg.Pool", object()), fail_on=1)
    reviewer = RunReviewer(pool, "reviewer_timeout_validation", workflow_app=app)

    with pytest.raises(ValueError, match="write_timeout"):
        await reviewer.fork_run(
            JobId(new_uuid()),
            overrides={"left": ForkReport(n=1)},
            write_timeout=0,
        )
    assert pool.timeouts == []


async def test_fork_cap_above_declaration_is_validated_before_reading_the_source() -> None:
    app, name = _static_workflow()
    compiled = replace(app.get(name), max_active_runs=1)
    pool = SingleCheckoutTimeoutPool(cast("asyncpg.Pool", object()), fail_on=1)
    runner = FlowRunner(compiled, pool, "fork_cap_validation")

    with pytest.raises(ValueError, match="only tighten"):
        await runner.fork_run(
            JobId(new_uuid()),
            overrides={"left": ForkReport(n=1)},
            max_active_runs=2,
        )
    assert pool.timeouts == []


@pytest.mark.parametrize(
    ("target", "value"),
    [
        (StepTarget("left", map_index=1), ForkReport(n=1)),
        (StepTarget("left", iteration=1), ForkReport(n=1)),
        ("media.item", ForkReport(n=1)),
        ("media.item:app.Item", ForkReport(n=1)),
    ],
    ids=["map-index", "iteration", "item-key", "typed-item-key"],
)
def test_fork_rejects_option_b_targets(target: Any, value: object) -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    with pytest.raises(UnsupportedForkTargetError):
        plan_fork(
            compiled,
            source_run_id=JobId(new_uuid()),
            overrides={target: value},
        )


def test_fork_void_step_override_accepts_only_none() -> None:
    app = WorkflowApp()
    name = f"wf_fork_void_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[None]:
        base = step(_u_base, ForkEntry(), key="base")
        return build(step(_u_side_effect, base, key="side_effect"))

    compiled = app.get(name)
    assert compiled.nodes["side_effect"].result_type is type(None)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"side_effect": None},
    )
    assert plan.overridden_steps == ("side_effect",)
    with pytest.raises(ForkOverrideValidationError, match="declared return type"):
        plan_fork(
            compiled,
            source_run_id=JobId(new_uuid()),
            overrides={"side_effect": ForkReport(n=1)},
        )


def test_fork_rejects_exit_values_and_invalid_override_payloads() -> None:
    app, name = _exit_workflow()
    compiled = app.get(name)
    with pytest.raises(ForkOverrideValidationError, match="Exit"):
        plan_fork(
            compiled,
            source_run_id=JobId(new_uuid()),
            overrides={"head": Exit(ForkReport(n=1))},
        )
    with pytest.raises(ForkOverrideValidationError, match="declared return type"):
        plan_fork(
            compiled,
            source_run_id=JobId(new_uuid()),
            overrides={"head": {"n": "not-an-int", "note": "bad"}},
        )
    loop_app, loop_name = _loop_workflow()
    loop_compiled = loop_app.get(loop_name)
    with pytest.raises(ForkOverrideValidationError, match="declared return type"):
        plan_fork(
            loop_compiled,
            source_run_id=JobId(new_uuid()),
            overrides={"refine": ForkReport(n=1)},
        )


def test_fork_plans_dynamic_targets_and_rejects_join_from_steps_and_chain_targets() -> None:
    map_app, map_name = _map_workflow()
    map_compiled = map_app.get(map_name)
    source_plan = plan_fork(
        map_compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"media": [ForkItem(value="override")]},
    )
    assert source_plan.overridden_steps == ("media",)
    join_plan = plan_fork(
        map_compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"media.join": [ForkReport(n=1)]},
    )
    assert join_plan.overridden_steps == ("media.join",)
    with pytest.raises(UnsupportedForkTargetError):
        plan_fork(
            map_compiled,
            source_run_id=JobId(new_uuid()),
            from_steps={"media.join"},
        )
    with pytest.raises(UnsupportedForkTargetError):
        plan_fork(
            map_compiled,
            source_run_id=JobId(new_uuid()),
            from_steps={"media"},
        )
    route_app, route_name = _route_workflow()
    route_compiled = route_app.get(route_name)
    route_plan = plan_fork(
        route_compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"media": [ForkItem(value="route")]},
    )
    assert route_plan.overridden_steps == ("media",)
    chain_app, chain_name = _chain_workflow()
    chain_compiled = chain_app.get(chain_name)
    for target in ("stream", "stream.barrier"):
        with pytest.raises(UnsupportedForkTargetError):
            plan_fork(
                chain_compiled,
                source_run_id=JobId(new_uuid()),
                overrides={target: ForkReport(n=1)},
            )
    with pytest.raises(UnsupportedForkTargetError):
        plan_fork(
            chain_compiled,
            source_run_id=JobId(new_uuid()),
            from_steps={"stream"},
        )
    with pytest.raises(UnsupportedForkTargetError):
        plan_fork(
            chain_compiled,
            source_run_id=JobId(new_uuid()),
            from_steps={"chain_step"},
        )
    with pytest.raises(UnsupportedForkTargetError):
        plan_fork(
            chain_compiled,
            source_run_id=JobId(new_uuid()),
            input=ForkEntry(doc_id="new"),
        )


def test_fork_source_state_reports_every_failed_prerequisite() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    cut = ForkCut(
        overridden_steps=(),
        copied_steps=("base", "right"),
        required_copied_steps=("right",),
        pending_steps=("left",),
    )
    with pytest.raises(ForkSourceStateError) as exc_info:
        validate_fork_source_rows(
            compiled,
            cut,
            {
                "base": _source_row("base", status="failed"),
                "right": _source_row("right", result=None, result_missing=True),
            },
        )
    assert ("base", "failed") in exc_info.value.issues
    assert ("right", "result_expired") in exc_info.value.issues
    with pytest.raises(ForkSourceStateError) as missing_info:
        validate_fork_source_rows(
            compiled,
            cut,
            {"base": _source_row("base")},
        )
    assert ("right", "missing") in missing_info.value.issues


def test_fork_rejects_truncated_copied_map_join() -> None:
    app, name = _map_workflow()
    compiled = app.get(name)
    cut = ForkCut(
        overridden_steps=(),
        copied_steps=("media.join",),
        required_copied_steps=("media.join",),
        pending_steps=(),
    )
    truncated = _source_row(
        "media.join",
        result='{"value": [], "__truncated__": 4, "detail_home": "children"}',
    )
    with pytest.raises(UnsupportedForkTargetError, match="truncated"):
        validate_fork_source_rows(compiled, cut, {"media.join": truncated})


def test_fork_validates_nested_truncated_gather_detail_parents() -> None:
    app = WorkflowApp()
    name = f"wf_fork_nested_truncated_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        base = step(_u_base, ForkEntry(), key="base")
        left = step(_u_left, base, key="left")
        right = step(_u_right, base, key="right")
        inner = gather([left, right])
        tail = step(_u_after, base, key="tail")
        outer = gather([inner, tail])
        return build(step(_u_combine, outer, key="final"))

    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        from_steps={"final"},
    )
    gathers = sorted(key for key, node in compiled.nodes.items() if node.kind == "gather")
    assert len(gathers) == 2
    outer_key = next(
        key for key in gathers if any(parent in gathers for parent in compiled.nodes[key].parents)
    )
    inner_key = next(key for key in gathers if key != outer_key)
    truncated = '{"value": [], "__truncated__": 1, "detail_home": "parents"}'
    # A real terminal run carries a row for every static node, the pending
    # "final" included (the create path materializes the whole graph), so the
    # graph-drift fail-closed check sees the complete snapshot.
    rows = {
        "base": _source_row("base"),
        "left": _source_row("left"),
        "right": _source_row("right"),
        "tail": _source_row("tail"),
        "final": _source_row("final"),
        inner_key: _source_row(inner_key, result=truncated),
        outer_key: _source_row(outer_key, result=truncated),
    }
    validate_fork_source_rows(compiled, plan.cut, rows)

    rows["left"] = _source_row("left", result=None, result_missing=True, result_expired=True)
    with pytest.raises(ForkSourceStateError) as exc_info:
        validate_fork_source_rows(compiled, plan.cut, rows)
    assert exc_info.value.issues == (("left", "result_expired"),)


def test_fork_plan_budget_guard_reports_row_and_byte_limits() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"left": ForkReport(n=1, note="x" * 100)},
    )
    rows = {
        "base": _source_row("base"),
        "right": _source_row("right"),
    }
    row_count, byte_count = fork_plan_sizes(plan, rows)
    assert row_count > 1 and byte_count > 100
    with pytest.raises(ForkPlanTooLargeError, match="row budget"):
        enforce_fork_plan_budget(plan, rows, max_rows=1)
    with pytest.raises(ForkPlanTooLargeError, match="byte budget"):
        enforce_fork_plan_budget(plan, rows, max_bytes=10)


def test_fork_plan_budget_charges_copied_payload_bytes() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"left": ForkReport(n=1)},
    )
    rows = {
        "base": replace(
            _source_row("base", result='{"value": 1}'),
            payload_size_bytes=4096,
        ),
        "right": _source_row("right", result='{"value": 2}'),
    }

    _, byte_count = fork_plan_sizes(plan, rows)
    assert byte_count >= 4096
    with pytest.raises(ForkPlanTooLargeError, match="byte budget"):
        enforce_fork_plan_budget(plan, rows, max_bytes=2048)


def test_pep695_aliases_with_quoted_forward_refs_validate_overrides() -> None:
    app = WorkflowApp()
    name = f"wf_quoted_forward_alias_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[Any]:
        a = step(_u_quoted_forward_list_step, 1, key="listed")
        b = step(_u_quoted_forward_bare_step, 1, key="bare")
        c = step(_u_quoted_forward_annotated_step, 1, key="annotated")
        return build(gather([a, b, c]))

    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={
            "listed": [{"n": 3}],
            "bare": {"n": 4},
            "annotated": [{"n": 5}],
        },
    )
    assert plan.overridden_steps == ("annotated", "bare", "listed")

    with pytest.raises(ForkOverrideValidationError, match="validation failed"):
        plan_fork(
            compiled,
            source_run_id=JobId(new_uuid()),
            overrides={"annotated": []},
        )
    with pytest.raises(ForkOverrideValidationError, match="validation failed"):
        plan_fork(
            compiled,
            source_run_id=JobId(new_uuid()),
            overrides={"listed": [{"n": "not-an-int"}]},
        )


def test_fork_timeout_counter_description_does_not_advertise_phase_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taskq.obs._otel import record_workflow_fork_timeout

    reader = setup_meter(monkeypatch)
    record_workflow_fork_timeout(reason="deadline")
    data = reader.get_metrics_data()
    assert data is not None
    descriptions = [
        metric.description
        for rm in data.resource_metrics
        for sm in rm.scope_metrics
        for metric in sm.metrics
        if metric.name == "taskq.workflow.fork.timeouts"
    ]
    assert len(descriptions) == 1
    description = descriptions[0]
    assert description is not None
    assert "reason=" in description
    assert "phase=" not in description


def test_fork_plan_budget_counts_decoded_results_without_a_recorded_size() -> None:
    app, name = _static_workflow()
    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"left": ForkReport(n=1)},
    )
    decoded_result = {"value": {"note": "x" * 200}}
    rows = {
        "base": replace(
            _source_row("base"),
            result_size_bytes=None,
            copy_result=decoded_result,
        ),
        "right": _source_row("right"),
    }

    _, byte_count = fork_plan_sizes(plan, rows)

    assert byte_count > 200


# ── Integration helpers ─────────────────────────────────────────────────

_snapshot_run = snapshot_workflow_run
_rows_by_step = workflow_rows_by_step


async def _count(
    conn: asyncpg.Connection, schema: str, table: str, column: str, job_id: Any
) -> int:
    value = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".{table} WHERE {column} = $1', job_id
    )
    return int(value)


async def _run_source(
    app: WorkflowApp,
    name: str,
    pool: asyncpg.Pool,
    schema: str,
    *,
    flow_input: object,
) -> JobId:
    runner = FlowRunner(app.get(name), pool, schema)
    claim = await runner.create_flow(input=flow_input)
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    return claim.flow_id


# ── Integration: fork + real worker replay ──────────────────────────────


@pytest.mark.integration
async def test_fork_static_gather_via_runner_and_reviewer_preserves_source(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=ForkEntry(doc_id="doc-1", factor=2)
    )
    source_before = await _snapshot_run(wf_conn, wf_schema, source_id)
    assert _CALLS.get("base") == 1 and _CALLS.get("right") == 1
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".actor_config (actor, queue, result_ttl) '
        "VALUES ('wf', 'default', 3600) "
        "ON CONFLICT (actor) DO UPDATE SET result_ttl = EXCLUDED.result_ttl"
    )

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    first = await runner.fork_run(
        source_id,
        overrides={"left": ForkReport(n=100, note="override-left")},
    )
    assert first.claim.created is True
    assert first.overridden_steps == ("left",)
    assert first.pending_steps == ("final", "gather")
    assert first.seeded_steps == ("base", "left", "right")
    assert await runner.drive(first.claim.flow_id) == "terminal"
    assert await runner.result(first.claim.flow_id) == {
        "n": 104,
        "note": "override-left+right",
    }
    assert _CALLS.get("base") == 1
    assert _CALLS.get("right") == 1
    assert _CALLS.get("left") == 1

    rows = await _rows_by_step(wf_conn, wf_schema, first.claim.flow_id)
    for copied_key in ("base", "right"):
        row = rows[copied_key]
        assert row["status"] == "succeeded"
        assert row["attempt"] == 0
        assert row["started_at"] is None
        metadata = _meta(row)
        assert metadata["wf_fork_seed"]["mode"] == "copied"
        assert metadata["wf_result_hash"]["algorithm"] == "tors-content-hash-v1"
        assert "wf_cache_hit" not in metadata
        assert await _count(wf_conn, wf_schema, "wf_step_ledger", "job_id", row["id"]) == 0
        assert await _count(wf_conn, wf_schema, "job_attempts", "job_id", row["id"]) == 0
        assert await _count(wf_conn, wf_schema, "wf_join_fire", "join_job_id", row["id"]) == 0
        assert row["result_expires_at"] is not None
    left_row = rows["left"]
    assert left_row["attempt"] == 0
    assert left_row["started_at"] is None
    assert _meta(left_row)["wf_fork_seed"]["mode"] == "overridden"
    assert await _count(wf_conn, wf_schema, "wf_step_ledger", "job_id", left_row["id"]) == 0
    for pending_key in ("gather", "final"):
        assert rows[pending_key]["status"] == "succeeded"
        assert int(rows[pending_key]["attempt"]) == 1
        assert (
            await _count(wf_conn, wf_schema, "wf_step_ledger", "job_id", rows[pending_key]["id"])
            >= 1
        )
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)
    second = await reviewer.fork_run(
        source_id,
        overrides={"right": ForkReport(n=40, note="reviewer-right")},
    )
    assert second.claim.created is True
    assert second.overridden_steps == ("right",)
    assert await runner.drive(second.claim.flow_id) == "terminal"
    assert await runner.result(second.claim.flow_id) == {
        "n": 43,
        "note": "left+reviewer-right",
    }
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    rerun = await runner.fork_run(source_id, from_steps={"left"})
    assert rerun.pending_steps == ("final", "gather", "left")
    assert rerun.seeded_steps == ("base", "right")
    assert await runner.drive(rerun.claim.flow_id) == "terminal"
    assert await runner.result(rerun.claim.flow_id) == {
        "n": 7,
        "note": "left+right",
    }
    rerun_meta = _meta(
        await wf_conn.fetchrow(
            f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1',
            rerun.claim.flow_id,
        )
    )
    assert rerun_meta["wf_fork"]["from_steps"] == ["left"]
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    terminal = await runner.fork_run(
        source_id,
        overrides={"final": ForkReport(n=70, note="override-terminal")},
    )
    assert terminal.pending_steps == ()
    assert await runner.drive(terminal.claim.flow_id) == "terminal"
    terminal_rows = await _rows_by_step(wf_conn, wf_schema, terminal.claim.flow_id)
    seeded_gather = terminal_rows["gather"]
    assert seeded_gather["attempt"] == 0
    assert _meta(seeded_gather)["wf_fork_seed"]["mode"] == "copied"
    source_gather = (await _rows_by_step(wf_conn, wf_schema, source_id))["gather"]
    assert await _count(wf_conn, wf_schema, "wf_join_fire", "join_job_id", source_gather["id"]) == 1
    assert await _count(wf_conn, wf_schema, "wf_join_fire", "join_job_id", seeded_gather["id"]) == 0

    # A copied prefix node outside the required set may have an expired
    # result: its row is still seeded and its pending successors never read it.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = NULL WHERE '
        "(metadata->>'flow_id')::uuid = $1 AND step_key = 'base'",
        source_id,
    )
    unchecked = await runner.fork_run(
        source_id,
        overrides={"left": ForkReport(n=5, note="without-base")},
    )
    assert unchecked.claim.created
    assert await runner.drive(unchecked.claim.flow_id) == "terminal"
    assert await runner.result(unchecked.claim.flow_id) == {
        "n": 9,
        "note": "without-base+right",
    }


@pytest.mark.integration
async def test_fork_map_aggregate_reads_the_seeded_join_without_item_rows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_map_aggregate_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        source = step(_u_map_source, ForkEntry(), key="media")
        mapped = map_source(source, _u_map_item, aggregate=_u_map_total)
        return build(step(_u_combine, mapped, key="done"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source = await runner.create_flow(input=ForkEntry())
    assert source.created
    assert await runner.drive(source.flow_id) == "terminal"
    source_rows = await _rows_by_step(wf_conn, wf_schema, source.flow_id)
    aggregate = await read_map_aggregate(
        wf_pool,
        runner.wsql,
        source.flow_id,
        source_rows["media"]["id"],
    )
    assert aggregate.children == 2
    assert aggregate.value == 11
    forked = await runner.fork_run(source.flow_id, from_steps={"done"})
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    fork_rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert fork_rows["media.join"]["parent_id"] == fork_rows["media"]["id"]
    assert _meta(fork_rows["media.join"])["blocking_reason"] == "join"
    item_rows = int(
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 "
            "AND step_key LIKE 'media.item%'",
            forked.claim.flow_id,
        )
    )
    assert item_rows == 0

    fork_aggregate = await read_map_aggregate(
        wf_pool,
        runner.wsql,
        forked.claim.flow_id,
        fork_rows["media"]["id"],
    )

    assert fork_aggregate.children == 2
    assert fork_aggregate.value == 11


@pytest.mark.integration
async def test_fork_gather_replay_preserves_source_parent_order(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    source_id_seed = new_uuid()
    with monkeypatch.context() as controlled:
        controlled.setattr(
            "taskq.workflows.api._runner.new_uuid",
            _controlled_ids(source_id_seed.hex[:20], 100, 1),
        )
        source = await runner.create_flow(input=ForkEntry())
    assert source.created
    assert await runner.drive(source.flow_id) == "terminal"
    assert await runner.result(source.flow_id) == {"n": 7, "note": "left+right"}

    monkeypatch.setattr(
        "taskq.workflows.fork.new_uuid",
        _controlled_ids(source_id_seed.hex[:20], 205, -1),
    )
    forked = await runner.fork_run(source.flow_id, from_steps={"left"})

    assert forked.pending_steps == ("final", "gather", "left")
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {"n": 7, "note": "left+right"}


@pytest.mark.integration
async def test_fork_refuses_truncated_gather_with_expired_detail_before_writing(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_truncated_gather_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkFatSummary]:
        half_a = step(
            _u_emit_fat_half,
            ForkFatRange(start=0, count=100),
            key="half_a",
        )
        half_b = step(
            _u_emit_fat_half,
            ForkFatRange(start=100, count=100),
            key="half_b",
        )
        joined = gather([half_a, half_b])
        return build(step(_u_consume_fat, joined, key="consumer"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id_seed = new_uuid()
    with monkeypatch.context() as controlled:
        controlled.setattr(
            "taskq.workflows.api._runner.new_uuid",
            _controlled_ids(source_id_seed.hex[:20], 1, 1),
        )
        source = await runner.create_flow()
    assert source.created
    assert await runner.drive(source.flow_id) == "terminal"
    source_rows = await _rows_by_step(wf_conn, wf_schema, source.flow_id)
    gather_raw = source_rows["gather"]["result"]
    gather_result = _json_loads(gather_raw) if isinstance(gather_raw, str) else gather_raw
    assert isinstance(gather_result, dict) and "__truncated__" in gather_result

    # A healthy truncated gather rebuilds in wiring order from its copied
    # detail parents, independent of the fork's new job ids.
    fork_id_seed = new_uuid()
    monkeypatch.setattr(
        "taskq.workflows.fork.new_uuid",
        _controlled_ids(fork_id_seed.hex[:20], 6, -1),
    )
    healthy = await runner.fork_run(source.flow_id, from_steps={"consumer"})
    assert healthy.pending_steps == ("consumer",)
    assert await runner.drive(healthy.claim.flow_id) == "terminal"
    assert await runner.result(healthy.claim.flow_id) == {
        "count": 200,
        "indices": list(range(200)),
    }

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET result = NULL, result_size_bytes = NULL, "
        "result_expires_at = clock_timestamp() - interval '1 second' "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'half_a'",
        source.flow_id,
    )
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    with pytest.raises(ForkSourceStateError) as exc_info:
        await runner.fork_run(source.flow_id, from_steps={"consumer"})
    assert exc_info.value.issues == (("half_a", "result_expired"),)
    roots_after = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots_after == roots_before


@pytest.mark.integration
async def test_fork_detects_a_truncated_join_whose_receipt_was_lost(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_lost_receipt_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkFatSummary]:
        half_a = step(
            _u_emit_fat_half,
            ForkFatRange(start=0, count=100),
            key="half_a",
        )
        half_b = step(
            _u_emit_fat_half,
            ForkFatRange(start=100, count=100),
            key="half_b",
        )
        joined = gather([half_a, half_b])
        return build(step(_u_consume_fat, joined, key="consumer"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source = await runner.create_flow()
    assert source.created
    assert await runner.drive(source.flow_id) == "terminal"
    # Drop the best-effort truncation receipt, as a legacy row (or a lost
    # receipt write) presents: only the result's own marker remains, and
    # the SQL-side probe (never a Python decode inside the lock) must
    # still see it.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET metadata = metadata - 'wf_collect_truncated' "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'gather'",
        source.flow_id,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET result = NULL, result_size_bytes = NULL, "
        "result_expires_at = clock_timestamp() - interval '1 second' "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'half_a'",
        source.flow_id,
    )
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    with pytest.raises(ForkSourceStateError) as exc_info:
        await runner.fork_run(source.flow_id, from_steps={"consumer"})
    assert exc_info.value.issues == (("half_a", "result_expired"),)
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    ), "the refused fork must roll back to zero new rows"


@pytest.mark.integration
async def test_fork_legacy_null_result_sizes_charge_only_copied_rows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    huge = '{"value": {"note": "' + "x" * 4096 + '"}}'
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result_size_bytes = NULL, result = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'final'",
        source_id,
        huge,
    )

    # A legacy NULL-size PENDING row (final is re-run, never copied) is not
    # detoasted or charged: the byte budget survives where the ungated
    # octet_length fallback would have refused.
    monkeypatch.setattr(fork_module, "FORK_PLAN_MAX_BYTES", 2048)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(source_id, from_steps={"final"})
    assert forked.claim.created
    assert await runner.drive(forked.claim.flow_id) == "terminal"

    # The same legacy NULL-size row in the COPIED prefix is charged by its
    # real octet_length, so an oversized copy still refuses.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result_size_bytes = NULL, result = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'base'",
        source_id,
        huge,
    )
    with pytest.raises(ForkPlanTooLargeError):
        await runner.fork_run(source_id, overrides={"left": ForkReport(n=9)})


@pytest.mark.integration
async def test_fork_cache_bypass_skips_and_allows_warm_step_cache(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _cache_workflow()
    source_id = await _run_source(
        app,
        name,
        wf_pool,
        wf_schema,
        flow_input=ForkEntry(doc_id="cache-doc", factor=2),
    )
    assert _CACHE_CALLS.get("b") == 1
    cached_count = int(await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".wf_step_cache'))
    assert cached_count == 1
    override = ForkReport(n=2, note="cache-doc")

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    bypassed = await runner.fork_run(
        source_id,
        overrides={"a": override},
        bypass_cache=True,
    )
    assert await runner.drive(bypassed.claim.flow_id) == "terminal"
    assert _CACHE_CALLS.get("b") == 2
    bypass_rows = await _rows_by_step(wf_conn, wf_schema, bypassed.claim.flow_id)
    assert _meta(bypass_rows["b"])["wf_bypass_cache"] is True
    assert "wf_cache_hit" not in _meta(bypass_rows["b"])
    source_before = await _snapshot_run(wf_conn, wf_schema, source_id)

    cache_allowed = await runner.fork_run(
        source_id,
        overrides={"a": override},
        bypass_cache=False,
    )
    assert await runner.drive(cache_allowed.claim.flow_id) == "terminal"
    assert _CACHE_CALLS.get("b") == 2
    allowed_rows = await _rows_by_step(wf_conn, wf_schema, cache_allowed.claim.flow_id)
    assert _meta(allowed_rows["b"]).get("wf_cache_hit") is not None
    assert await runner.result(cache_allowed.claim.flow_id) == {"n": 13, "note": "c"}
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before


@pytest.mark.integration
async def test_fork_seeded_cache_nodes_do_not_write_or_copy_cache_receipts(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _cache_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    flow_input = ForkEntry(doc_id="cache-doc", factor=2)
    await _run_source(app, name, wf_pool, wf_schema, flow_input=flow_input)
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=flow_input)
    source_rows = await _rows_by_step(wf_conn, wf_schema, source_id)
    assert _meta(source_rows["b"]).get("wf_cache_hit") is not None
    assert _CACHE_CALLS.get("b") == 1

    async def cache_snapshot() -> list[tuple[object, ...]]:
        rows = await wf_conn.fetch(
            f"SELECT content_address, result::text AS result_text, run_id, expires_at "
            f'FROM "{wf_schema}".wf_step_cache ORDER BY content_address'
        )
        return [tuple(row) for row in rows]

    # Make an accidental overridden-value store visible instead of letting the
    # cache's fresh-row conflict rule mask it. The source row retains the real
    # cache-hit receipt needed for the copied-row assertion below.
    await wf_conn.execute(f'DELETE FROM "{wf_schema}".wf_step_cache')
    cache_before = await cache_snapshot()
    assert cache_before == []

    overridden = await runner.fork_run(
        source_id,
        overrides={"b": ForkReport(n=50, note="override")},
    )
    assert await runner.drive(overridden.claim.flow_id) == "terminal"
    assert await runner.result(overridden.claim.flow_id) == {"n": 51, "note": "c"}
    assert _CACHE_CALLS.get("b") == 1
    assert await cache_snapshot() == cache_before

    copied = await runner.fork_run(
        source_id,
        overrides={"c": ForkReport(n=60, note="override-terminal")},
    )
    assert await runner.drive(copied.claim.flow_id) == "terminal"
    copied_rows = await _rows_by_step(wf_conn, wf_schema, copied.claim.flow_id)
    assert _meta(copied_rows["b"])["wf_fork_seed"]["mode"] == "copied"
    assert "wf_cache_hit" not in _meta(copied_rows["b"])
    assert await cache_snapshot() == cache_before


@pytest.mark.integration
async def test_fork_exit_override_recovers_previously_skipped_descendants(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _exit_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    source_rows = await _rows_by_step(wf_conn, wf_schema, source_id)
    assert _meta(source_rows["tail"])["wf_skip"] == {"cause": "exit", "source": "stop"}

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(
        source_id,
        overrides={"stop": ForkReport(n=7, note="override")},
    )
    assert forked.pending_steps == ("tail",)
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {"n": 8, "note": "exit-tail-ran"}
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert rows["tail"]["status"] == "succeeded"
    assert "wf_skip" not in _meta(rows["tail"])
    assert _CALLS.get("exit_tail") == 1
    assert _meta(rows["stop"])["wf_fork_seed"]["mode"] == "overridden"


@pytest.mark.integration
async def test_fork_from_steps_recovers_exit_descendant_closure(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _exit_recovery_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    source_rows = await _rows_by_step(wf_conn, wf_schema, source_id)
    for skipped_key in ("tail", "final"):
        assert _meta(source_rows[skipped_key])["wf_skip"] == {
            "cause": "exit",
            "source": "stop",
        }

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(source_id, from_steps={"tail"})
    assert forked.pending_steps == ("final", "tail")
    assert forked.seeded_steps == ("head", "stop")
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {
        "n": 1030,
        "note": "after:exit-tail-ran",
    }
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    for replayed_key in ("tail", "final"):
        assert rows[replayed_key]["status"] == "succeeded"
        assert "wf_skip" not in _meta(rows[replayed_key])
    assert _CALLS.get("exit_tail") == 1
    assert _CALLS.get("after") == 1


@pytest.mark.integration
async def test_fork_from_steps_below_preserved_exit_skip_does_not_feed_skip_envelope(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_exit_deep_recovery_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkLooseReport]:
        head = step(_u_loose_base, ForkEntry(), key="head")
        stop = step(_u_loose_stop, head, key="stop")
        tail1 = step(_u_loose_tail1, stop, key="tail1")
        tail2 = step(_u_loose_tail2, tail1, key="tail2")
        return build(tail2)

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow(input=ForkEntry())
    assert await runner.drive(claim.flow_id) == "terminal"

    # tail2's declared parent tail1 holds an internal skip envelope (the exit
    # skipped it), so re-running tail2 from below the skip must fail closed
    # naming tail1 rather than feeding the envelope as parent data.
    with pytest.raises(ForkSourceStateError) as exc_info:
        await runner.fork_run(claim.flow_id, from_steps={"tail2"})
    assert ("tail1", "exit_skipped") in exc_info.value.issues

    roots = await wf_pool.fetch(
        f"SELECT count(*)::int AS roots FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
    )
    assert roots[0]["roots"] == 1, "the refused fork must write no rows"


@pytest.mark.integration
async def test_fork_after_additive_graph_change_does_not_reorder_gather_inputs(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    name = f"wf_fork_additive_gather_{_suffix()}"

    v1_app = WorkflowApp()

    @v1_app.workflow(name)
    def _flow_v1() -> Promise[ForkReport]:
        existing = step(_u_tagged_report, "x", key="x")
        joined = gather([existing])
        return build(step(_u_combine, joined, key="final"))

    v1_runner = FlowRunner(v1_app.get(name), wf_pool, wf_schema)
    source_claim = await v1_runner.create_flow()
    assert await v1_runner.drive(source_claim.flow_id) == "terminal"

    # Simulate a redeployed process registering the evolved workflow definition.
    from taskq.workflows.definitions import get_registry

    get_registry()._workflows.pop(name, None)  # pyright: ignore[reportPrivateUsage]  # Why: redeploy replaces the process-wide definition registry entry.

    v2_app = WorkflowApp()

    @v2_app.workflow(name)
    def _flow_v2() -> Promise[ForkReport]:
        added = step(_u_tagged_report, "aa", key="aa")
        existing = step(_u_tagged_report, "x", key="x")
        joined = gather([added, existing])
        return build(step(_u_combine, joined, key="final"))

    v2_runner = FlowRunner(v2_app.get(name), wf_pool, wf_schema)
    fresh_claim = await v2_runner.create_flow()
    assert await v2_runner.drive(fresh_claim.flow_id) == "terminal"
    fresh_result = await v2_runner.result(fresh_claim.flow_id)

    # The evolved graph's new "aa" node has no source row, so the fork fails
    # closed naming it: accepting it would mix UUID epochs and reorder the
    # gather's inputs ([x, aa] instead of [aa, x]).
    with pytest.raises(ForkSourceStateError) as exc_info:
        await v2_runner.fork_run(source_claim.flow_id, from_steps={"aa"})
    assert ("aa", "missing") in exc_info.value.issues

    roots = await wf_pool.fetch(
        f"SELECT count(*)::int AS roots FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
    )
    assert roots[0]["roots"] == 2, "source + fresh run only; the refused fork wrote no rows"
    assert fresh_result == {"n": 2, "note": "aa+x"}


@pytest.mark.integration
async def test_fork_preserves_exit_skip_from_a_copied_parallel_branch(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _exit_branch_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_result = await runner.result(source_id)
    assert _CALLS.get("combine") is None

    forked = await runner.fork_run(
        source_id,
        overrides={"sibling": ForkReport(n=40, note="override")},
        run_key="exit-branch-fork",
    )

    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == source_result
    assert _CALLS.get("combine") is None
    replayed = await runner.fork_run(
        source_id,
        overrides={"sibling": ForkReport(n=40, note="override")},
        run_key="exit-branch-fork",
    )
    assert replayed.claim.created is False
    assert replayed.seeded_steps == forked.seeded_steps
    assert replayed.pending_steps == forked.pending_steps
    final_row = await wf_pool.fetchrow(
        f'SELECT metadata FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'final'",
        forked.claim.flow_id,
    )
    assert final_row is not None
    assert _meta(final_row)["wf_skip"] == {"cause": "exit", "source": "stop"}


@pytest.mark.integration
async def test_fork_skip_predicate_reads_overridden_and_copied_results(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_skip_replay_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkReport]:
        base = step(_u_base, ForkEntry(), key="base")
        sibling = step(_u_right, base, key="sibling")
        trigger = step(_u_base, ForkEntry(), key="trigger")
        optional = step(
            _u_skip_predicate_body,
            trigger,
            key="optional",
            skip=_skip_when_trigger_overrides_sibling,
        )
        sink(sibling)
        return build(optional)

    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    assert await runner.result(source_id) == {"n": 7, "note": "skipped"}

    forked = await runner.fork_run(
        source_id,
        overrides={"trigger": ForkReport(n=10, note="override")},
    )

    assert forked.seeded_steps == ("base", "sibling", "trigger")
    assert forked.pending_steps == ("optional",)
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {"skipped": True}
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert _meta(rows["optional"])["wf_skip"] == {
        "cause": "predicate",
        "source": "optional",
    }
    assert _CALLS.get("base") == 2
    assert _CALLS.get("right") == 1
    assert _CALLS.get("skip_predicate") == 1


@pytest.mark.integration
async def test_fork_failed_source_overrides_the_failed_step(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _failed_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow(input=ForkEntry())
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    assert (
        await wf_pool.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', claim.flow_id
        )
        == "failed"
    )
    forked = await runner.fork_run(
        claim.flow_id,
        overrides={"failed": ForkReport(n=42, note="recovered")},
    )
    assert forked.overridden_steps == ("failed",)
    assert forked.pending_steps == ()
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {"n": 42, "note": "recovered"}


@pytest.mark.integration
async def test_fork_input_replacement_reruns_input_reading_steps(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_conn: asyncpg.Connection,
) -> None:
    app, name = _input_workflow()
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=ForkEntry(doc_id="old", factor=1)
    )
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(
        source_id,
        input=ForkEntry(doc_id="new", factor=5),
    )
    assert forked.pending_steps == ("after", "reader")
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {
        "n": 60,
        "note": "after:new",
    }
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert rows["reader"]["attempt"] == 1
    assert rows["after"]["attempt"] == 1
    assert _CALLS.get("input_reader") == 2
    source_meta = await wf_conn.fetchval(
        f"SELECT metadata FROM \"{wf_schema}\".jobs WHERE id = $1 AND step_key = '__flow__'",
        forked.claim.flow_id,
    )
    fork_meta = _meta(
        await wf_conn.fetchrow(
            f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1',
            forked.claim.flow_id,
        )
    )["wf_fork"]
    assert fork_meta["input_replaced"] is True
    assert fork_meta["forked_from_run_id"] == str(source_id)
    assert isinstance(source_meta, str | bytes | dict)


@pytest.mark.integration
async def test_fork_loop_override_validates_done_payload_and_feeds_downstream(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _loop_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=None)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(
        source_id,
        overrides={"refine": ForkLoopOutcome(total=9)},
    )
    assert forked.overridden_steps == ("refine",)
    assert forked.pending_steps == ("after_loop",)
    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {
        "n": 18,
        "note": "after-loop",
    }
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert rows["refine"]["attempt"] == 0
    assert _meta(rows["refine"])["wf_fork_seed"]["mode"] == "overridden"
    assert rows["after_loop"]["attempt"] == 1
    assert _CALLS.get("loop") == 1


# ── Integration: validation, idempotency, admission, audit ──────────────


@pytest.mark.integration
async def test_fork_inherited_aliased_input_resolves_run_and_parentless_admission(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    from datetime import timedelta

    from taskq.ratelimit.refs import KeyedReservationRef

    suffix = _suffix()
    run_ref = KeyedReservationRef.typed(
        ForkAliasedInput,
        base_name=f"run-lock-{suffix}",
        key_fn=lambda payload: payload.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    node_ref = KeyedReservationRef.typed(
        ForkAliasedInput,
        base_name=f"node-lock-{suffix}",
        key_fn=lambda payload: payload.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )
    app = WorkflowApp()
    name = f"wf_fork_aliased_{suffix}"

    @app.workflow(name, run_reservations=(run_ref,))
    def _flow() -> Promise[ForkReport]:
        return build(
            step(
                _u_base,
                ForkEntry(),
                key="entry",
                reservations=(node_ref,),
            )
        )

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source = await runner.create_flow(input=ForkAliasedInput(tenantId="acme"))
    assert source.created
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "
        "finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1",
        source.flow_id,
    )

    forked = await runner.fork_run(source.flow_id, from_steps={"entry"})
    assert forked.pending_steps == ("entry",)
    root_meta = _meta(
        await wf_conn.fetchrow(
            f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1',
            forked.claim.flow_id,
        )
    )
    assert root_meta["run_reservations"] == [f"run-lock-{suffix}:acme"]
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert _meta(rows["entry"])["reservations"] == [f"node-lock-{suffix}:acme"]


@pytest.mark.integration
async def test_fork_source_lookup_and_workflow_mismatch_refuse_before_writes(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    with pytest.raises(ForkSourceNotFoundError):
        await runner.fork_run(JobId(new_uuid()), overrides={"left": ForkReport(n=1)})
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )

    other_app, other_name = _static_workflow()
    other_runner = FlowRunner(other_app.get(other_name), wf_pool, wf_schema)
    with pytest.raises(ForkWorkflowMismatchError):
        await other_runner.fork_run(source_id, overrides={"left": ForkReport(n=1)})
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )

    reviewer_without_app = RunReviewer(wf_pool, wf_schema)
    with pytest.raises(ForkWorkflowMismatchError):
        await reviewer_without_app.fork_run(source_id, overrides={"left": ForkReport(n=1)})
    other_reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=other_app)
    with pytest.raises(ForkWorkflowMismatchError):
        await other_reviewer.fork_run(source_id, overrides={"left": ForkReport(n=1)})

    broken_app = WorkflowApp()

    @broken_app.workflow(name)
    def _broken_flow() -> Promise[ForkReport]:
        raise KeyError("workflow compilation failed")

    broken_reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=broken_app)
    with pytest.raises(KeyError, match="workflow compilation failed"):
        await broken_reviewer.fork_run(source_id, overrides={"left": ForkReport(n=1)})
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )

    non_terminal_runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await non_terminal_runner.create_flow(input=ForkEntry())
    assert claim.created
    with pytest.raises(ForkSourceNotTerminalError):
        await non_terminal_runner.fork_run(claim.flow_id, overrides={"left": ForkReport(n=1)})


@pytest.mark.integration
async def test_fork_source_lock_wait_is_bounded(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    reader = setup_meter(monkeypatch)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema, acquire_timeout=0.05)

    async with wf_conn.transaction():
        await wf_conn.fetchval(
            f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
            source_id,
        )
        fork_task = asyncio.create_task(
            runner.fork_run(source_id, overrides={"left": ForkReport(n=4)})
        )
        try:
            with pytest.raises(ForkTimeoutError) as exc_info:
                await asyncio.wait_for(fork_task, timeout=2.0)
        finally:
            if not fork_task.done():
                fork_task.cancel()
            await asyncio.gather(fork_task, return_exceptions=True)

    # Routine source-row contention is a typed, retryable refusal with its
    # own reason, never a raw LockNotAvailableError escaping to the web
    # outage handlers, and never a nameless deadline report.
    assert exc_info.value.reason == "lock_timeout"
    assert exc_info.value.phase == "write"
    assert exc_info.value.source_run_id == source_id
    timeout_points = counter_data_points(reader, "taskq.workflow.fork.timeouts")
    assert [point.attributes for point in timeout_points] == [{"reason": "lock_timeout"}]
    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [{"outcome": "timeout"}]


@pytest.mark.integration
async def test_fork_run_key_idempotency_and_conflict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    reader = setup_meter(monkeypatch)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    first = await runner.fork_run(
        source_id,
        overrides={"left": ForkReport(n=4)},
        run_key="fork-idem",
        principal="operator-alice",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = NULL WHERE '
        "(metadata->>'flow_id')::uuid = $1 AND step_key IN ('base', 'right')",
        source_id,
    )
    duplicate = await runner.fork_run(
        source_id,
        overrides={"left": ForkReport(n=4)},
        run_key="fork-idem",
        principal="operator-alice",
    )
    assert duplicate.claim.created is False
    assert duplicate.claim.flow_id == first.claim.flow_id
    assert (
        int(
            await wf_conn.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".admin_audit '
                "WHERE action = 'workflow.fork' AND target_id = $1",
                str(source_id),
            )
        )
        == 1
    )
    assert (
        int(
            await wf_conn.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".job_events '
                "WHERE job_id = $1 AND kind = 'decision' AND detail->>'name' = 'run.forked'",
                first.claim.flow_id,
            )
        )
        == 1
    )
    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [
        {"outcome": "created"},
        {"outcome": "replayed"},
    ]
    roots = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots == 2
    with pytest.raises(ForkRequestConflictError):
        await runner.fork_run(
            source_id,
            overrides={"left": ForkReport(n=99)},
            run_key="fork-idem",
        )
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots
    )


@pytest.mark.integration
async def test_fork_empty_run_key_is_honored_and_adopted_on_retry(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    first = await runner.fork_run(
        source_id,
        overrides={"left": ForkReport(n=4)},
        run_key="",
    )
    replayed = await runner.fork_run(
        source_id,
        overrides={"left": ForkReport(n=4)},
        run_key="",
    )

    assert first.claim.created is True
    assert replayed.claim.created is False
    assert replayed.claim.flow_id == first.claim.flow_id
    root_key = await wf_pool.fetchval(
        f'SELECT idempotency_key FROM "{wf_schema}".jobs WHERE id = $1',
        first.claim.flow_id,
    )
    assert root_key == ""


@pytest.mark.integration
async def test_fork_admission_priority_hook_audit_and_decision(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    with pytest.raises(MaxActiveRunsExceededError):
        await runner.fork_run(
            source_id,
            overrides={"left": ForkReport(n=1)},
            max_active_runs=0,
        )
    active = await runner.create_flow(input=ForkEntry())
    assert active.created
    with pytest.raises(MaxActiveRunsExceededError):
        await runner.fork_run(
            source_id,
            overrides={"left": ForkReport(n=1)},
            max_active_runs=1,
        )
    forked = await runner.fork_run(
        source_id,
        overrides={"left": ForkReport(n=6)},
        priority=7,
        principal="operator-alice",
        reason="replay with corrected result",
    )
    assert forked.claim.created
    root_row = await wf_conn.fetchrow(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1',
        forked.claim.flow_id,
    )
    root_meta = _meta(root_row)
    assert root_meta["wf_priority"] == 7
    assert root_meta["wf_fork"]["forked_from_run_id"] == str(source_id)
    assert root_meta["wf_fork"]["overridden_steps"] == ["left"]
    assert root_meta["wf_fork"]["reason"] == "replay with corrected result"
    assert root_meta["wf_fork"]["principal"] == "operator-alice"
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert all(int(row["priority"]) == 7 for row in rows.values())
    audit = await wf_conn.fetchrow(
        f"SELECT principal_subject, action, target_type, target_id, reason, detail "
        f'FROM "{wf_schema}".admin_audit ORDER BY id DESC LIMIT 1'
    )
    assert audit is not None
    assert audit["principal_subject"] == "operator-alice"
    assert audit["action"] == "workflow.fork"
    assert audit["target_type"] == "workflow_run"
    assert audit["target_id"] == str(source_id)
    assert audit["reason"] == "replay with corrected result"
    events = await wf_conn.fetch(
        f'SELECT e.detail FROM "{wf_schema}".job_events e '
        f'JOIN "{wf_schema}".jobs j ON j.id = e.job_id '
        "WHERE e.kind = 'decision' AND j.id = $1 ORDER BY e.id",
        forked.claim.flow_id,
    )
    assert events
    detail = (
        _json_loads(events[-1]["detail"])
        if isinstance(events[-1]["detail"], str)
        else events[-1]["detail"]
    )
    assert detail["name"] == "run.forked"
    assert detail["origin"] == "engine"
    assert detail["outcome"] == "forked"
    assert detail["data"]["source_run_id"] == str(source_id)


@pytest.mark.integration
async def test_fork_run_reservations_and_source_state_validation(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_reserve_{_suffix()}"

    @app.workflow(name, run_reservations=("fork-lock",))
    def _flow() -> Promise[ForkReport]:
        return build(step(_u_base, ForkEntry(), key="base"))

    driver = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await driver.create_flow(input=ForkEntry())
    assert claim.created
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = clock_timestamp() "
        "WHERE (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    forked = await driver.fork_run(
        claim.flow_id,
        overrides={"base": ForkReport(n=11)},
    )
    meta = _meta(
        await wf_conn.fetchrow(
            f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1',
            forked.claim.flow_id,
        )
    )
    assert meta["run_reservations"] == ["fork-lock"]
    root_schema = await wf_conn.fetchval(
        f'SELECT required_worker_schema FROM "{wf_schema}".jobs WHERE id = $1',
        forked.claim.flow_id,
    )
    assert root_schema is not None and int(root_schema) >= 3

    # A required copied prerequisite with a missing result fails closed before
    # any new fork root is committed.
    state_app, state_name = _static_workflow()
    state_source = await _run_source(
        state_app, state_name, wf_pool, wf_schema, flow_input=ForkEntry()
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = NULL WHERE '
        "(metadata->>'flow_id')::uuid = $1 AND step_key = 'base'",
        state_source,
    )
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    state_runner = FlowRunner(state_app.get(state_name), wf_pool, wf_schema)
    with pytest.raises(ForkSourceStateError) as exc_info:
        await state_runner.fork_run(state_source, from_steps={"left"})
    assert ("base", "result_expired") in exc_info.value.issues
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )


# ── Integration: plan budget before detoasting, legacy sizes, failure
# injection, and the bounded write transaction ────────────────────────────


@pytest.mark.integration
async def test_fork_plan_budget_refuses_oversized_source_before_reading_results(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    huge = "x" * 200_000
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = $1, result_size_bytes = $2 '
        "WHERE (metadata->>'flow_id')::uuid = $3 AND step_key = 'base'",
        f'{{"value": {{"note": "{huge}", "n": 1}}}}',
        200_000,
        source_id,
    )
    monkeypatch.setattr(fork_module, "FORK_PLAN_MAX_BYTES", 1024)
    recording_pool = StatementRecordingPool(wf_pool)
    runner = FlowRunner(app.get(name), recording_pool, wf_schema)

    with pytest.raises(ForkPlanTooLargeError, match="byte budget"):
        await runner.fork_run(source_id, from_steps={"final"})

    preflight_statements = [sql for sql, _ in recording_pool.statements if "octet_length" in sql]
    assert len(preflight_statements) == 1, "the preflight must be the single sizing read"
    prepared = await wf_conn.prepare(preflight_statements[0])
    projected = {attribute.name for attribute in prepared.get_attributes()}
    assert {"payload", "result", "result_md5", "payload_md5"}.isdisjoint(projected), (
        f"the preflight must not project result or payload columns: {projected}"
    )
    # The write transaction never opens: no FOR SHARE lock and no copy-loaded
    # snapshot ran before the refusal.
    assert not any("FOR SHARE" in sql for sql, _ in recording_pool.statements)
    assert not any("copy_result" in sql for sql, _ in recording_pool.statements)
    roots = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots == 1


@pytest.mark.integration
async def test_fork_seeds_legacy_null_result_sizes_with_exact_byte_length(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    # Legacy rows predate the result_size_bytes stamp: the fork must still
    # enforce and seed the exact uncompressed byte length.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result_size_bytes = NULL '
        "WHERE (metadata->>'flow_id')::uuid = $1",
        source_id,
    )
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(source_id, from_steps={"final"})
    assert await runner.drive(forked.claim.flow_id) == "terminal"

    seeded = await wf_conn.fetch(
        f'SELECT step_key, result, result_size_bytes FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND metadata ? 'wf_fork_seed'",
        forked.claim.flow_id,
    )
    assert seeded
    for row in seeded:
        if row["result"] is None:
            assert row["result_size_bytes"] is None
        else:
            exact = await wf_conn.fetchval("SELECT octet_length($1::jsonb::text)", row["result"])
            assert row["result_size_bytes"] == exact, row["step_key"]


@pytest.mark.integration
async def test_fork_does_not_size_legacy_results_for_pending_exit_descendants(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _exit_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result_size_bytes = NULL '
        "WHERE (metadata->>'flow_id')::uuid = $1",
        source_id,
    )
    sql = fork_sql(wf_schema)

    # Overriding the exit source leaves its skipped descendant pending. That
    # row cannot be promoted into the copied prefix, so its legacy result
    # must not be detoasted merely to compute a size the plan never charges.
    rows = await wf_conn.fetch(
        sql.source_node_preflight,
        source_id,
        ["head"],
        ["head", "stop", "tail"],
    )
    by_step = {str(row["step_key"]): row for row in rows}
    assert by_step["head"]["result_size_bytes"] is not None
    assert by_step["tail"]["result_size_bytes"] is None

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(
        source_id,
        overrides={"stop": ForkReport(n=7, note="override")},
    )
    assert await runner.drive(forked.claim.flow_id) == "terminal"


@pytest.mark.integration
async def test_fork_refuses_when_source_mutates_between_preflight_and_lock(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )

    async def _mutate_source_step() -> None:
        # A concurrent re-execution of the source's base step: new attempt,
        # new result, new hash receipt: every fingerprint leg changes.
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET attempt = attempt + 1, result = $1, '
            "result_size_bytes = $2, "
            "metadata = jsonb_set(metadata, '{wf_result_hash,value}', to_jsonb($3::text)) "
            "WHERE (metadata->>'flow_id')::uuid = $4 AND step_key = 'base'",
            '{"value": {"n": 41, "note": "replayed"}}',
            34,
            "replayed-hash",
            source_id,
        )

    mutating_pool = _ConcurrentMutationPool(wf_pool, mutate=_mutate_source_step)
    runner = FlowRunner(app.get(name), mutating_pool, wf_schema)

    with pytest.raises(ForkSourceStateError) as exc_info:
        await runner.fork_run(source_id, from_steps={"final"})
    assert exc_info.value.issues == ((str(source_id), "changed"),)
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )


@pytest.mark.integration
async def test_fork_mid_transaction_failure_rolls_back_every_fork_row_and_audit(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    from taskq.audit import _INSERT_SQL  # pyright: ignore[reportPrivateUsage]  # Why: the fault must land on the exact production audit INSERT, the seam's own statement, not a hand-restated copy.

    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    audit_before = int(await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".admin_audit'))
    # The fault fires AFTER the in-transaction audit insert executes, so the
    # rollback proof covers a committed-looking audit row too (the write
    # order's last statement, where moving the audit post-commit would
    # otherwise survive invisibly).
    audit_insert_sql = _INSERT_SQL.format(schema=wf_schema)
    fault_pool = StatementFaultPool(
        wf_pool,
        fault_statement=audit_insert_sql,
        fault=asyncpg.InterfaceError("the connection dropped after the audit insert"),
        fault_after=True,
    )
    runner = FlowRunner(app.get(name), fault_pool, wf_schema)

    with pytest.raises(asyncpg.InterfaceError, match="connection dropped"):
        await runner.fork_run(
            source_id,
            overrides={"left": ForkReport(n=4)},
            principal="operator-alice",
            reason="must not survive a mid-transaction failure",
        )
    assert fault_pool.faulted, "the fault must have fired on the audit insert itself"
    assert audit_insert_sql in fault_pool.observed, (
        "the in-transaction audit insert must actually run before the fault"
    )
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )
    assert not await wf_conn.fetchval(
        f"SELECT EXISTS (SELECT 1 FROM \"{wf_schema}\".jobs WHERE metadata ? 'wf_fork_seed')"
    ), "a rolled-back fork must leave zero seeded rows"
    assert int(await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".admin_audit')) == (
        audit_before
    ), "the executed audit insert rolls back with every fork row"


@pytest.mark.integration
async def test_concurrent_same_run_key_forks_create_one_run_or_refuse_conflict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    identical = await asyncio.gather(
        runner.fork_run(source_id, overrides={"left": ForkReport(n=4)}, run_key="race-identical"),
        runner.fork_run(source_id, overrides={"left": ForkReport(n=4)}, run_key="race-identical"),
    )
    created = [result.claim.created for result in identical]
    assert created.count(True) == 1, identical
    assert created.count(False) == 1, identical
    assert {result.claim.flow_id for result in identical} == {identical[0].claim.flow_id}, (
        "the losing racer must adopt the winner's run"
    )

    conflicting = await asyncio.gather(
        runner.fork_run(source_id, overrides={"left": ForkReport(n=5)}, run_key="race-conflict"),
        runner.fork_run(source_id, overrides={"left": ForkReport(n=6)}, run_key="race-conflict"),
        return_exceptions=True,
    )
    outcomes = {type(outcome) for outcome in conflicting}
    assert outcomes <= {ForkRunResult, ForkRequestConflictError}
    assert any(isinstance(outcome, ForkRequestConflictError) for outcome in conflicting)
    assert (
        sum(
            1
            for outcome in conflicting
            if isinstance(outcome, ForkRunResult) and outcome.claim.created
        )
        == 1
    )

    roots = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots == 3, "source + one identical-race fork + one conflicting-race fork"


@pytest.mark.integration
async def test_fork_write_deadline_rolls_back_and_records_timeout_telemetry(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    reader = setup_meter(monkeypatch)
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    sql = fork_sql(wf_schema)
    # Two real in-transaction pauses, each (300 ms server-side) under the
    # 500 ms per-statement ceiling, cumulatively past the 0.5 s outer
    # deadline: the deadline cancels the second pause and the whole
    # transaction rolls back (no row lock involved, so the deadline reason
    # cannot be pre-empted by a lock_timeout firing first).
    pause_pool = InTransactionPausePool(
        wf_pool,
        pauses={
            sql.source_root_lock: 0.3,
            sql.source_node_snapshot: 0.3,
        },
    )
    runner = FlowRunner(app.get(name), pause_pool, wf_schema)

    with pytest.raises(ForkTimeoutError) as exc_info:
        await runner.fork_run(
            source_id,
            overrides={"left": ForkReport(n=4)},
            write_timeout=0.5,
        )
    assert exc_info.value.reason == "deadline"
    assert exc_info.value.phase == "write"
    assert exc_info.value.source_run_id == source_id

    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )
    timeout_points = counter_data_points(reader, "taskq.workflow.fork.timeouts")
    assert [point.attributes for point in timeout_points] == [{"reason": "deadline"}]
    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [{"outcome": "timeout"}]


@pytest.mark.integration
async def test_fork_statement_timeout_rolls_back_with_typed_refusal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    reader = setup_meter(monkeypatch)
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    sql = fork_sql(wf_schema)
    # One real in-transaction pg_sleep of 1.5 s with the statement ceiling
    # tightened to 400 ms (the deadline stays at 2 s, so the outer deadline
    # cannot race it): PostgreSQL itself cancels the sleep server-side
    # (57014): the statement-timeout reason is reached on real GUCs, not
    # an injected exception.
    monkeypatch.setattr(fork_module, "FORK_STATEMENT_TIMEOUT_MS", 400)
    pause_pool = InTransactionPausePool(wf_pool, pauses={sql.source_root_lock: 1.5})
    runner = FlowRunner(app.get(name), pause_pool, wf_schema)

    with pytest.raises(ForkTimeoutError) as exc_info:
        await runner.fork_run(
            source_id,
            overrides={"left": ForkReport(n=4)},
            write_timeout=2.0,
        )
    assert exc_info.value.reason == "statement_timeout"
    assert exc_info.value.phase == "write"
    assert exc_info.value.timeout_s == 0.4
    # The ceilings the fork actually armed inside the transaction:
    # statement_timeout tightened to 400 ms, and lock_timeout derived inside
    # both it and the shipped 5 s pool bound (80% of 400 ms).
    assert pause_pool.observed_gucs == [("400ms", "320ms")]

    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )
    timeout_points = counter_data_points(reader, "taskq.workflow.fork.timeouts")
    assert [point.attributes for point in timeout_points] == [{"reason": "statement_timeout"}]


@pytest.mark.integration
async def test_fork_arms_unclamped_and_deadline_clamped_ceilings(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    sql = fork_sql(wf_schema)
    # A zero-second pause only observes the armed GUCs. At the defaults the
    # full statement ceiling survives (15 s) and the lock budget sits inside
    # both it and the shipped 5 s pool bound (80% share = 4 s), so a
    # contended row lock fires 55P03 before any client-side timer.
    default_pool = InTransactionPausePool(wf_pool, pauses={sql.source_root_lock: 0.0})
    runner = FlowRunner(app.get(name), default_pool, wf_schema)

    forked = await runner.fork_run(source_id, overrides={"left": ForkReport(n=4)})
    assert forked.claim.created
    assert default_pool.observed_gucs == [("15s", "4s")]

    # A smaller write_timeout clamps the statement ceiling with it (2 s
    # instead of 15 s) and the lock budget follows inside the tighter
    # ceiling (80% of 2 s).
    clamped_pool = InTransactionPausePool(wf_pool, pauses={sql.source_root_lock: 0.0})
    clamped = await FlowRunner(app.get(name), clamped_pool, wf_schema).fork_run(
        source_id,
        overrides={"right": ForkReport(n=4)},
        write_timeout=2.0,
    )
    assert clamped.claim.created
    assert clamped_pool.observed_gucs == [("2s", "1600ms")]


@pytest.mark.integration
async def test_fork_lock_budget_stays_inside_the_shipped_pool_with_a_longer_checkout_bound(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    sql = fork_sql(wf_schema)
    bounded_pool = await asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        min_size=1,
        max_size=2,
        command_timeout=5.0,
    )
    try:
        pause_pool = InTransactionPausePool(bounded_pool, pauses={sql.source_root_lock: 0.0})
        runner = FlowRunner(app.get(name), pause_pool, wf_schema, acquire_timeout=10.0)

        forked = await runner.fork_run(source_id, overrides={"left": ForkReport(n=4)})

        assert forked.claim.created
        assert pause_pool.observed_gucs == [("15s", "4s")]
    finally:
        await asyncio.wait_for(bounded_pool.close(), timeout=5.0)


@pytest.mark.integration
async def test_fork_pool_command_timeout_reports_measured_statement_wait(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    reader = setup_meter(monkeypatch)
    sql = fork_sql(wf_schema)
    # A pool whose client command_timeout (0.3 s) is tighter than both the
    # server-side ceilings (statement 5 s under the 5 s deadline, lock 4 s):
    # the client timer fires first, and the refusal must report the measured
    # wait (the statement_timeout reason with a real elapsed figure), never
    # a false 5 s write-deadline report.
    bounded_pool = await asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        min_size=1,
        max_size=2,
        command_timeout=0.3,
    )
    try:
        pause_pool = InTransactionPausePool(bounded_pool, pauses={sql.source_root_lock: 2.0})
        runner = FlowRunner(app.get(name), pause_pool, wf_schema)

        with pytest.raises(ForkTimeoutError) as exc_info:
            await runner.fork_run(
                source_id,
                overrides={"left": ForkReport(n=4)},
                write_timeout=5.0,
            )
        assert exc_info.value.reason == "statement_timeout"
        assert exc_info.value.phase == "write"
        assert 0 < exc_info.value.timeout_s < 5.0, (
            "a pool command_timeout firing first reports the measured wait, "
            f"not the unreached write deadline (got {exc_info.value.timeout_s})"
        )
    finally:
        await asyncio.wait_for(bounded_pool.close(), timeout=5.0)
    timeout_points = counter_data_points(reader, "taskq.workflow.fork.timeouts")
    assert [point.attributes for point in timeout_points] == [{"reason": "statement_timeout"}]


@pytest.mark.integration
async def test_fork_pre_write_read_is_bounded_on_a_plain_pool(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    sql = fork_sql(wf_schema)
    # A slow PRE-WRITE read on a plain pool (no command_timeout of its own):
    # the preflight's own transaction-local statement ceiling (200 ms here,
    # well under the 0.8 s deadline) cancels the sleep server-side, so the
    # pre-write phase can never stall indefinitely before the write opens.
    monkeypatch.setattr(fork_module, "FORK_STATEMENT_TIMEOUT_MS", 200)
    pause_pool = InTransactionPausePool(wf_pool, pauses={sql.source_root: 1.5})
    runner = FlowRunner(app.get(name), pause_pool, wf_schema)

    with pytest.raises(ForkTimeoutError) as exc_info:
        await runner.fork_run(
            source_id,
            overrides={"left": ForkReport(n=4)},
            write_timeout=0.8,
        )
    assert exc_info.value.reason == "statement_timeout"
    assert exc_info.value.phase == "preflight"
    assert exc_info.value.timeout_s == 0.2
    # A pre-write refusal must never claim a write or a rollback.
    assert "rolled back" not in str(exc_info.value)
    assert "refused before any write" in str(exc_info.value)
    # The preflight's own ceilings were armed inside its READ ONLY
    # transaction, independently of the write phase.
    assert pause_pool.observed_gucs == [("200ms", "160ms")]
    assert pause_pool.observed_read_only == ["on"]


async def test_fork_validation_refusal_records_duration_telemetry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    reader = setup_meter(monkeypatch)
    runner = FlowRunner(app.get(name), cast("asyncpg.Pool", object()), "validation_only")

    with pytest.raises(ForkOverrideValidationError):
        await runner.fork_run(
            JobId(new_uuid()),
            overrides={"left": {"n": "not-an-integer"}},
        )

    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [{"outcome": "error"}]


@pytest.mark.integration
async def test_reviewer_source_refusal_records_duration_telemetry(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, _ = _static_workflow()
    reader = setup_meter(monkeypatch)
    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)

    with pytest.raises(ForkSourceNotFoundError):
        await reviewer.fork_run(JobId(new_uuid()), overrides={"left": ForkReport(n=4)})

    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [{"outcome": "error"}]


@pytest.mark.integration
async def test_reviewer_source_resolution_uses_the_fork_deadline(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    reader = setup_meter(monkeypatch)
    sql = fork_sql(wf_schema)
    pause_pool = InTransactionPausePool(wf_pool, pauses={sql.source_root: 1.5})
    reviewer = RunReviewer(pause_pool, wf_schema, workflow_app=app)

    with pytest.raises(ForkTimeoutError) as exc_info:
        await reviewer.fork_run(
            source_id,
            overrides={"left": ForkReport(n=4)},
            write_timeout=0.2,
        )

    assert exc_info.value.reason == "deadline"
    assert exc_info.value.phase == "preflight"
    assert pause_pool.observed.count(sql.source_root) == 1, (
        "the workflow-resolution read must be cancelled by the caller's deadline "
        "rather than running to completion before execute_fork starts"
    )
    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [{"outcome": "timeout"}]
    timeout_points = counter_data_points(reader, "taskq.workflow.fork.timeouts")
    assert [point.attributes for point in timeout_points] == [{"reason": "deadline"}]


@pytest.mark.integration
async def test_reviewer_fork_records_one_lifecycle_duration(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    reader = setup_meter(monkeypatch)
    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)

    forked = await reviewer.fork_run(source_id, overrides={"left": ForkReport(n=4)})

    assert forked.claim.created
    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [{"outcome": "created"}]


@pytest.mark.integration
async def test_fork_pre_write_refusal_records_duration_telemetry(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    reader = setup_meter(monkeypatch)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    # A source that does not exist is refused in the pre-write read pass:
    # the old lifecycle started recording only after that pass, so a
    # rejecting fleet was invisible on the duration histogram.
    with pytest.raises(ForkSourceNotFoundError):
        await runner.fork_run(JobId(new_uuid()), overrides={"left": ForkReport(n=4)})

    duration_points = histogram_points(reader, "taskq.workflow.fork.duration_seconds")
    assert [point.attributes for point in duration_points] == [{"outcome": "error"}]


@pytest.mark.integration
async def test_fork_seeded_rows_match_freshly_created_rows_on_shared_columns(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    fresh = await runner.create_flow(input=ForkEntry())
    assert await runner.drive(fresh.flow_id) == "terminal"
    forked = await runner.fork_run(source_id, from_steps={"final"})
    assert await runner.drive(forked.claim.flow_id) == "terminal"

    shared_columns = (
        "step_key, actor, queue, payload, max_attempts, retry_kind, priority, "
        "start_to_close, retry_base_seconds, retry_cap_seconds, retry_backoff, "
        "retry_jitter, metadata->'rate_limits' AS rate_limits, "
        "metadata->'reservations' AS reservations"
    )
    fresh_rows = {
        row["step_key"]: row
        for row in await wf_conn.fetch(
            f'SELECT {shared_columns} FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND map_index IS NULL "
            "AND step_key <> '__flow__'",
            fresh.flow_id,
        )
    }
    seeded_rows = await wf_conn.fetch(
        f'SELECT {shared_columns} FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND metadata ? 'wf_fork_seed' "
        "AND step_key = ANY($2::text[])",
        forked.claim.flow_id,
        ["base", "left", "right"],
    )
    assert {row["step_key"] for row in seeded_rows} == {"base", "left", "right"}, (
        "the fork must seed the whole copied prefix"
    )
    for row in seeded_rows:
        twin = fresh_rows[row["step_key"]]
        for column in (
            "actor",
            "queue",
            "payload",
            "max_attempts",
            "retry_kind",
            "priority",
            "start_to_close",
            "retry_base_seconds",
            "retry_cap_seconds",
            "retry_backoff",
            "retry_jitter",
            "rate_limits",
            "reservations",
        ):
            assert row[column] == twin[column], (row["step_key"], column)


@pytest.mark.integration
async def test_fork_write_phase_runs_read_write_while_preflight_is_read_only(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    sql = fork_sql(wf_schema)
    pause_pool = InTransactionPausePool(
        wf_pool,
        pauses={sql.source_root: 0.0, sql.source_root_lock: 0.0},
    )
    runner = FlowRunner(app.get(name), pause_pool, wf_schema)

    forked = await runner.fork_run(source_id, overrides={"left": ForkReport(n=4)})
    assert forked.claim.created
    assert pause_pool.observed_read_only == ["on", "off"]


@pytest.mark.integration
async def test_fork_inherited_input_validates_keyed_admission_before_write_lock(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    from taskq.ratelimit.refs import KeyedRateLimitRef

    class _OriginalInput(BaseModel):
        doc_id: str

    class _RenamedInput(BaseModel):
        tenant_id: str

    async def _seed_body(ctx: StepContext) -> ForkReport:
        _ = ctx
        return ForkReport(n=1)

    async def _tail_body(ctx: StepContext, upstream: ForkReport) -> ForkReport:
        _ = ctx
        return ForkReport(n=upstream.n + 1)

    suffix = _suffix()
    name = f"wf_fork_inherited_keyed_{suffix}"
    v1_app = WorkflowApp()

    @v1_app.workflow(name)
    def _v1_flow() -> Promise[ForkReport]:
        first = step(_seed_body, key="first")
        return build(step(_tail_body, first, key="tail"))

    source_id = await _run_source(
        v1_app, name, wf_pool, wf_schema, flow_input=_OriginalInput(doc_id="d1")
    )

    # Definition evolved to require a keyed rate limit on tenant_id; the
    # source run's stored input lacks tenant_id. Forking with inherited input
    # must fail closed with ForkOverrideValidationError BEFORE locking the root.
    step_rl = KeyedRateLimitRef.typed(
        _RenamedInput,
        base_name=f"tenant-rl-{suffix}",
        key_fn=lambda item: item.tenant_id,
        capacity=10,
        refill_per_second=10.0,
    )
    v2_app = WorkflowApp()

    @v2_app.workflow(name)
    def _v2_flow() -> Promise[ForkReport]:
        first = step(_seed_body, key="first", rate_limits=(step_rl,))
        return build(step(_tail_body, first, key="tail"))

    recording_pool = StatementRecordingPool(wf_pool)
    runner = FlowRunner(v2_app.get(name), recording_pool, wf_schema)
    sql = fork_sql(wf_schema)

    with pytest.raises(ForkOverrideValidationError) as exc_info:
        await runner.fork_run(source_id, overrides={"tail": ForkReport(n=99)})

    assert exc_info.value.step_key == "first"
    assert "inherited input" in str(exc_info.value)
    assert "supplied payload" not in str(exc_info.value)
    assert sql.source_root_lock not in recording_pool.observed


@pytest.mark.integration
async def test_fork_preflight_refuses_oversized_copied_payload_before_write_lock(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app, name = _static_workflow()
    big_doc_id = "p" * 4096
    source_id = await _run_source(
        app,
        name,
        wf_pool,
        wf_schema,
        flow_input=ForkEntry(doc_id=big_doc_id, factor=2),
    )
    # Tight enough that base's ~4 KiB copied payload exceeds the budget even
    # though base's result is tiny (~30 bytes).
    monkeypatch.setattr(fork_module, "FORK_PLAN_MAX_BYTES", 2048)
    recording_pool = StatementRecordingPool(wf_pool)
    runner = FlowRunner(app.get(name), recording_pool, wf_schema)
    sql = fork_sql(wf_schema)

    with pytest.raises(ForkPlanTooLargeError, match="byte budget"):
        await runner.fork_run(source_id, overrides={"left": ForkReport(n=5)})

    assert sql.source_root_lock not in recording_pool.observed


@pytest.mark.integration
async def test_reviewer_resolution_lock_timeout_reports_measured_wait_and_no_fake_workflow(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    import structlog

    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())
    sql = fork_sql(wf_schema)
    fault_pool = StatementFaultPool(
        wf_pool,
        fault_statement=sql.source_root,
        fault=asyncpg.exceptions.LockNotAvailableError("canceling due to lock timeout"),
    )
    reviewer = RunReviewer(fault_pool, wf_schema, workflow_app=app)

    with structlog.testing.capture_logs() as logs, pytest.raises(ForkTimeoutError) as exc_info:
        await reviewer.fork_run(
            source_id,
            overrides={"left": ForkReport(n=4)},
            write_timeout=30.0,
        )

    assert exc_info.value.reason == "lock_timeout"
    assert exc_info.value.phase == "preflight"
    # bounded_read_session arms no lock_timeout, so the refusal reports the
    # measured wait rather than fabricating the 30s write_timeout.
    assert exc_info.value.timeout_s < 5.0
    timeout_logs = [entry for entry in logs if entry.get("event") == "workflow-fork-timeout"]
    assert len(timeout_logs) == 1
    assert timeout_logs[0]["workflow"] is None
    assert timeout_logs[0]["timeout_s"] < 5.0


@pytest.mark.integration
async def test_fork_commit_boundary_does_not_cancel_commit_and_reports_commit_ambiguity(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    from contextlib import asynccontextmanager

    app, name = _static_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=ForkEntry())

    class _CommitBoundaryTx:
        def __init__(
            self, conn: asyncpg.Connection, inner: Any, *, mode: str, delay_s: float = 0.0
        ) -> None:
            self._conn = conn
            self._inner = inner
            self._mode = mode
            self._delay_s = delay_s

        async def __aenter__(self) -> Any:
            return await self._inner.__aenter__()

        async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
            if exc_type is None:
                if self._mode == "slow_commit":
                    gate = asyncio.Event()
                    asyncio.get_running_loop().call_later(self._delay_s, gate.set)
                    await gate.wait()
                    return await self._inner.__aexit__(None, None, None)
                if self._mode == "timeout_after_commit":
                    await self._inner.__aexit__(None, None, None)
                    raise TimeoutError("client command_timeout while awaiting COMMIT")
            return await self._inner.__aexit__(exc_type, exc, tb)

    class _CommitBoundaryConn:
        def __init__(self, inner: asyncpg.Connection, *, mode: str, delay_s: float = 0.0) -> None:
            self._inner = inner
            self._mode = mode
            self._delay_s = delay_s

        def transaction(self, *args: object, **kwargs: object) -> Any:
            raw_tx = self._inner.transaction(*args, **kwargs)  # type: ignore[arg-type]
            if kwargs.get("readonly"):
                return raw_tx
            return _CommitBoundaryTx(self._inner, raw_tx, mode=self._mode, delay_s=self._delay_s)

        def __getattr__(self, attr: str) -> object:
            return getattr(self._inner, attr)

    class _CommitBoundaryPool:
        def __init__(self, pool: asyncpg.Pool, *, mode: str, delay_s: float = 0.0) -> None:
            self._pool = pool
            self._mode = mode
            self._delay_s = delay_s

        @asynccontextmanager
        async def acquire(self, **kwargs: object) -> AsyncGenerator[Any]:
            async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]
                yield _CommitBoundaryConn(conn, mode=self._mode, delay_s=self._delay_s)

    # 1. Once the transaction body finishes within write_deadline, COMMIT runs
    # outside write_deadline and completes cleanly instead of cancelling mid-commit.
    slow_commit_pool = _CommitBoundaryPool(wf_pool, mode="slow_commit", delay_s=0.35)
    runner_slow = FlowRunner(app.get(name), slow_commit_pool, wf_schema)
    committed = await runner_slow.fork_run(
        source_id,
        overrides={"left": ForkReport(n=11)},
        write_timeout=0.25,
    )
    assert committed.claim.created

    # 2. If COMMIT itself times out (for example via client command_timeout
    # after PostgreSQL already committed), ForkTimeoutError reports
    # commit_ambiguous=True and never claims the fork was rolled back.
    ambiguous_pool = _CommitBoundaryPool(wf_pool, mode="timeout_after_commit")
    runner_ambiguous = FlowRunner(app.get(name), ambiguous_pool, wf_schema)
    retry_key = f"commit-ambiguous-{_suffix()}"
    with pytest.raises(ForkTimeoutError) as exc_info:
        await runner_ambiguous.fork_run(
            source_id,
            overrides={"left": ForkReport(n=12)},
            run_key=retry_key,
        )
    assert exc_info.value.phase == "write"
    assert exc_info.value.commit_ambiguous is True
    assert "rolled back" not in str(exc_info.value)
    assert "may have committed" in str(exc_info.value)

    # Retrying with the same run_key adopts the fork that actually committed.
    runner_real = FlowRunner(app.get(name), wf_pool, wf_schema)
    adopted = await runner_real.fork_run(
        source_id,
        overrides={"left": ForkReport(n=12)},
        run_key=retry_key,
    )
    assert adopted.claim.created is False
    assert adopted.claim.dedup_reason == "run_key"
    roots = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE step_key = '__flow__' AND idempotency_key = $1",
        retry_key,
    )
    assert int(roots) == 1
