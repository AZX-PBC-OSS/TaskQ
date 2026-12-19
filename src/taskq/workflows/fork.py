"""Best-effort workflow run forking.

A fork creates a new workflow run linked to its source through
``metadata.wf_fork`` without mutating any source row. Upstream prefix nodes
are seeded as terminal ``succeeded`` rows (copied or overridden) with zero
attempts and zero ledger rows; the tainted downstream closure is materialized
as fresh ``pending`` rows ready for ordinary ``FlowRunner`` workers.

Target parsing, override validation against the compile-time return types,
and DAG cut planning all run before the write transaction opens. The single
write transaction locks the source root ``FOR SHARE``, re-verifies its
terminal status and fingerprint, honors run-key idempotency and admission
controls, materializes the rows and edges, writes the root's fork provenance,
and audits a supplied principal.
"""

from __future__ import annotations

import hashlib
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final, cast

from pydantic import ValidationError

from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str, dumps_str
from taskq._json import loads as _json_loads
from taskq.actor_config import UNSET
from taskq.audit import bound_reason, principal_subject, record_admin_action
from taskq.backend._protocol import ConnLike, JobId
from taskq.constants import SMALLINT_MAX, check_priority_domain
from taskq.workflows._admission import (
    DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS,
    admit_active_run,
    resolve_max_active_runs,
)
from taskq.workflows._cache import BYPASS_CACHE_KEY, result_hash_metadata
from taskq.workflows._capability import (
    RUN_RESERVATIONS_SCHEMA,
    WF_RUN_RESERVATION_LINEAGE_KEY,
    required_workflow_schema,
    validate_required_worker_schema,
)
from taskq.workflows._decision_events import emit_run_forked
from taskq.workflows._effects import (
    WF_ON_TERMINAL_KEY,
    WF_ON_TERMINAL_PENDING_KEY,
    collect_terminal_effects,
    run_terminal_binding_template,
    run_terminal_effect,
)
from taskq.workflows._fork import insert_fork
from taskq.workflows._machinery import (
    machinery_checkout,
    machinery_region,
    machinery_statement,
    machinery_transaction,
)
from taskq.workflows._policy import (
    RetrySpec,
    resolve_reservation_names,
    row_retry_curve,
)
from taskq.workflows._sql import BLOCKING_REASON_JOIN
from taskq.workflows._sql_barrier import WF_CHAIN_BARRIER_KEY
from taskq.workflows._sql_fork import ForkSql, fork_sql
from taskq.workflows._types import MAP_INDEX_CEILING, _jsonb, _row_metadata
from taskq.workflows.api._fork_specs import (
    build_map_fork,
    build_route_fork,
    node_retry_spec,
    resolve_priority,
)
from taskq.workflows.api._graph import (
    NodeDecl,
    keyed_rate_limit_names,
    rate_limit_names,
)
from taskq.workflows.api._hints import ctx_input_reads
from taskq.workflows.api._runner_codec import (
    WF_NODE_KIND_KEY,
    decode_flow_input,
    encode_data_arg,
)
from taskq.workflows.api._sql_runner import INPUT_KEY, WF_ARGS_KEY
from taskq.workflows.definitions import MAX_FAN_IN_PER_JOIN
from taskq.workflows.ledger import (
    RunClaim,
    insert_flow_run,
    run_idempotency_scope,
    step_idempotency_key,
    step_idempotency_scope,
)
from taskq.workflows.targets import StepOverride, StepTarget, StepTargetLike

if TYPE_CHECKING:
    from taskq.workflows._policy import PolicyReservation
    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows.api._app import CompiledWorkflow

__all__ = [
    "FORK_PLAN_MAX_BYTES",
    "FORK_PLAN_MAX_ROWS",
    "ForkOverrideValidationError",
    "ForkPlan",
    "ForkPlanLimits",
    "ForkPlanTooLargeError",
    "ForkRequestConflictError",
    "ForkRunResult",
    "ForkSourceNotFoundError",
    "ForkSourceNotTerminalError",
    "ForkSourceRow",
    "ForkSourceStateError",
    "ForkWorkflowMismatchError",
    "UnsupportedForkTargetError",
    "WorkflowForkError",
]

#: Default aggregate bounds for one fork plan: rows materialized (root plus
#: node rows) and seeded result bytes. Configurable through :class:`ForkPlanLimits`
#: or by overriding these module defaults.
FORK_PLAN_MAX_ROWS: Final[int] = 65_536
FORK_PLAN_MAX_BYTES: Final[int] = 256 * 1024 * 1024

_FORK_TERMINAL_STATUSES: Final[frozenset[str]] = frozenset({"succeeded", "failed", "cancelled"})
_DERIVED_ITEM_MARKER: Final[str] = ".item"
_CHAIN_TARGET_KINDS: Final[frozenset[str]] = frozenset({"chain_source", "chain_barrier"})
_COPIED_METADATA_KEYS: Final[tuple[str, ...]] = (
    "wf_route",
    "wf_skip",
    "wf_exit",
    "wf_loop_outcome",
    WF_NODE_KIND_KEY,
    "join_shape",
    "wf_collect_truncated",
    "rate_limits",
    "reservations",
    "wf_retry",
    "blocking_reason",
)


class WorkflowForkError(Exception):
    """Base class for typed workflow fork refusals."""


class ForkSourceNotFoundError(WorkflowForkError):
    """The named source run does not exist as a workflow root."""

    def __init__(self, source_run_id: JobId) -> None:
        self.source_run_id = source_run_id
        super().__init__(f"source workflow run {source_run_id} was not found")


class ForkSourceNotTerminalError(WorkflowForkError):
    """The source run has not reached a terminal status supported for forking."""

    def __init__(self, source_run_id: JobId, status: str) -> None:
        self.source_run_id = source_run_id
        self.status = status
        super().__init__(
            f"source workflow run {source_run_id} is {status!r}; a fork requires "
            "a terminal status (succeeded, failed, or cancelled)"
        )


class ForkWorkflowMismatchError(WorkflowForkError):
    """The source run belongs to a different or unresolvable workflow."""

    def __init__(
        self,
        source_run_id: JobId,
        *,
        expected_workflow: str | None,
        source_workflow: str | None,
    ) -> None:
        self.source_run_id = source_run_id
        self.expected_workflow = expected_workflow
        self.source_workflow = source_workflow
        if expected_workflow is None:
            detail = (
                f"source run {source_run_id}'s declared workflow {source_workflow!r} "
                "cannot be resolved against workflow_app"
            )
        else:
            detail = (
                f"source run {source_run_id} belongs to workflow {source_workflow!r}, "
                f"not the fork workflow {expected_workflow!r}"
            )
        super().__init__(detail)


class ForkOverrideValidationError(WorkflowForkError):
    """An override target or value failed pre-transaction validation."""

    def __init__(self, message: str, *, step_key: str | None = None) -> None:
        self.step_key = step_key
        super().__init__(message)


class _ForkOptionValidationError(ForkOverrideValidationError, ValueError):
    """A client-correctable fork option, retaining the Python ValueError contract."""


class ForkSourceStateError(WorkflowForkError):
    """One or more required source prerequisites are unmet.

    ``issues`` lists every failing prerequisite as ``(step_key, status)``
    where status is the source row's status, ``"missing"``, or
    ``"result_expired"``.
    """

    def __init__(self, issues: Sequence[tuple[str, str]]) -> None:
        self.issues: tuple[tuple[str, str], ...] = tuple(issues)
        rendered = ", ".join(f"{key} ({status})" for key, status in self.issues)
        super().__init__(f"fork source prerequisites are not satisfied: {rendered}")


class UnsupportedForkTargetError(WorkflowForkError):
    """The target or live closure uses a topology this fork slice refuses."""

    def __init__(self, target: object, detail: str) -> None:
        self.target = target
        self.detail = detail
        super().__init__(f"unsupported fork target {target!r}: {detail}")


class ForkPlanTooLargeError(WorkflowForkError):
    """The fork plan exceeds the configured row or byte budget."""

    def __init__(self, *, rows: int, max_rows: int, bytes_: int, max_bytes: int) -> None:
        self.rows = rows
        self.max_rows = max_rows
        self.bytes = bytes_
        self.max_bytes = max_bytes
        reasons: list[str] = []
        if rows > max_rows:
            reasons.append(f"{rows} rows exceeds the {max_rows}-row budget")
        if bytes_ > max_bytes:
            reasons.append(f"{bytes_} result bytes exceeds the {max_bytes}-byte budget")
        super().__init__("fork plan too large: " + "; ".join(reasons))


class ForkRequestConflictError(WorkflowForkError):
    """A run key was already used for a fork with a different request."""

    def __init__(
        self,
        run_key: str,
        *,
        existing_run_id: JobId | None = None,
        existing_hash: str | None = None,
        requested_hash: str | None = None,
    ) -> None:
        self.run_key = run_key
        self.existing_run_id = existing_run_id
        self.existing_hash = existing_hash
        self.requested_hash = requested_hash
        existing = f" (run {existing_run_id})" if existing_run_id is not None else ""
        super().__init__(
            f"run key {run_key!r} already names a fork{existing} with a different "
            "canonical request hash"
        )


@dataclass(frozen=True, slots=True)
class ForkPlanLimits:
    """Configurable row and aggregate result-byte bounds for one fork plan."""

    max_rows: int = field(default_factory=lambda: FORK_PLAN_MAX_ROWS)
    max_bytes: int = field(default_factory=lambda: FORK_PLAN_MAX_BYTES)


@dataclass(frozen=True, slots=True)
class ForkRunResult:
    """The created (or idempotently adopted) forked run and its node partition."""

    claim: RunClaim
    source_run_id: JobId
    seeded_steps: tuple[str, ...]
    overridden_steps: tuple[str, ...]
    pending_steps: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ForkCut:
    """The planned node partition for a fork."""

    overridden_steps: tuple[str, ...]
    copied_steps: tuple[str, ...]
    required_copied_steps: tuple[str, ...]
    pending_steps: tuple[str, ...]


def _empty_override_values() -> Mapping[str, object]:
    return {}


def _empty_child_counts() -> Mapping[str, int]:
    return {}


# ``ForkPlan`` is the public-ish name around the cut and validated overrides.
@dataclass(frozen=True, slots=True)
class ForkPlan:
    """One planned fork: its cut, validated override results, and request hash."""

    cut: ForkCut
    override_results: Mapping[str, str]
    input_replaced: bool
    request_hash: str
    requested_from_steps: tuple[str, ...] = ()
    override_values: Mapping[str, object] = field(default_factory=_empty_override_values)
    spawned_child_counts: Mapping[str, int] = field(default_factory=_empty_child_counts)

    @property
    def overridden_steps(self) -> tuple[str, ...]:
        return self.cut.overridden_steps

    @property
    def copied_steps(self) -> tuple[str, ...]:
        return self.cut.copied_steps

    @property
    def required_copied_steps(self) -> tuple[str, ...]:
        return self.cut.required_copied_steps

    @property
    def pending_steps(self) -> tuple[str, ...]:
        return self.cut.pending_steps


@dataclass(frozen=True, slots=True)
class _SourceRoot:
    flow_id: JobId
    status: str
    metadata: dict[str, object]
    payload_raw: object
    required_worker_schema: int | None
    finished_at: object
    payload_md5: str | None
    metadata_md5: str | None


@dataclass(frozen=True, slots=True)
class ForkSourceRow:
    job_id: JobId
    step_key: str
    status: str
    attempt: int
    max_attempts: int
    payload_raw: object
    payload_md5: str | None
    result_size_bytes: int | None
    result_expires_at: object
    result_missing: bool
    result_expired: bool
    result_md5: str | None
    metadata_md5: str | None
    copy_result: object
    copy_payload: object
    metadata: dict[str, object]

    def fingerprint(self) -> tuple[object, ...]:
        return (
            self.step_key,
            str(self.job_id),
            self.status,
            self.attempt,
            self.result_missing,
            self.result_size_bytes,
            self.result_expires_at,
            self.result_md5,
            self.metadata_md5,
            self.payload_md5,
        )


def _decode_object(raw: object) -> dict[str, object]:
    decoded: object = _json_loads(raw) if isinstance(raw, str) else raw
    if isinstance(decoded, dict):
        return cast("dict[str, object]", decoded)
    return {}


def _result_json_has_truncation(raw: object) -> bool:
    if raw is None:
        return False
    decoded: object = _json_loads(raw) if isinstance(raw, str) else raw
    return isinstance(decoded, dict) and "__truncated__" in decoded


def _chain_step_keys(compiled: CompiledWorkflow) -> frozenset[str]:
    return frozenset(str(step_key) for chain in compiled.chains for step_key in chain.steps)


def _validate_target(
    compiled: CompiledWorkflow,
    target: StepTarget,
    *,
    chain_step_keys: frozenset[str],
    what: str,
    allow_dynamic_override: bool,
) -> NodeDecl:
    """Validate one fork target against the supported topology scope."""
    if target.map_index is not None or target.iteration is not None:
        raise UnsupportedForkTargetError(
            target,
            "per-item map/iteration targets are not supported by the fork engine",
        )
    key = target.step_key
    if key.endswith(_DERIVED_ITEM_MARKER) or f"{_DERIVED_ITEM_MARKER}:" in key:
        raise UnsupportedForkTargetError(
            target,
            "derived map/route item rows are not addressable fork targets",
        )
    if key in chain_step_keys:
        raise UnsupportedForkTargetError(
            target,
            "streaming chain step targets are not supported",
        )
    node = compiled.nodes.get(key)
    if node is None:
        raise ForkOverrideValidationError(
            f"{what} target {key!r} is not a node of workflow {compiled.name!r}",
            step_key=key,
        )
    if node.kind in _CHAIN_TARGET_KINDS or node.chain is not None:
        raise UnsupportedForkTargetError(
            target,
            "streaming chain_source and chain_barrier nodes are not supported",
        )
    if node.is_fork_spawned_join:
        source_key = node.parents[0] if node.parents else None
        source_node = compiled.nodes.get(source_key) if source_key is not None else None
        valid_derived_join = (
            source_node is not None
            and source_node.is_fan_out_source
            and key == f"{source_key}.join"
        )
        if not allow_dynamic_override:
            raise UnsupportedForkTargetError(
                target,
                "derived <source>.join rows cannot be named in from_steps; override the join directly",
            )
        if not valid_derived_join:
            raise ForkOverrideValidationError(
                f"{what} target {key!r} is not a derived fan-out join of workflow {compiled.name!r}",
                step_key=key,
            )
        return node
    if node.is_fan_out_source and not allow_dynamic_override:
        raise UnsupportedForkTargetError(
            target,
            "map_source and route source nodes cannot be re-run via from_steps; override the source with a new list or restart a downstream step",
        )
    return node


def _normalize_overrides(
    compiled: CompiledWorkflow,
    overrides: Mapping[StepTargetLike, object] | Sequence[StepOverride] | None,
    *,
    chain_step_keys: frozenset[str],
) -> dict[StepTarget, object]:
    parsed: dict[StepTarget, object] = {}
    if overrides is None:
        return parsed
    if isinstance(overrides, Mapping):
        entries: Sequence[tuple[object, object]] = list(
            cast("Mapping[object, object]", overrides).items()
        )
    else:
        raw_overrides: object = overrides
        if isinstance(raw_overrides, str | bytes):
            raise TypeError(
                "overrides must be a Mapping, a Sequence of StepOverride, or None, "
                f"got {type(raw_overrides).__name__}"
            )
        entries = []
        for entry in cast("Sequence[object]", raw_overrides):
            if not isinstance(entry, StepOverride):
                raise TypeError(
                    "overrides sequence entries must be StepOverride instances, "
                    f"got {type(entry).__name__}"
                )
            entries.append((entry.target, entry.value))
    for raw_target, value in entries:
        try:
            target = StepTarget.parse(cast("StepTargetLike", raw_target))
        except (TypeError, ValueError) as exc:
            raise ForkOverrideValidationError(str(exc)) from exc
        if target in parsed:
            raise ForkOverrideValidationError(
                f"duplicate override for step {target.step_key!r}",
                step_key=target.step_key,
            )
        _validate_target(
            compiled,
            target,
            chain_step_keys=chain_step_keys,
            what="override",
            allow_dynamic_override=True,
        )
        parsed[target] = value
    return parsed


def _normalize_from_steps(
    compiled: CompiledWorkflow,
    from_steps: Collection[StepTargetLike] | str,
    *,
    chain_step_keys: frozenset[str],
) -> tuple[str, ...]:
    if isinstance(from_steps, str):
        raw_steps: Sequence[object] = [from_steps]
    else:
        raw_steps = list(cast("Collection[object]", from_steps))
    keys: set[str] = set()
    for raw in raw_steps:
        try:
            target = StepTarget.parse(cast("StepTargetLike", raw))
        except (TypeError, ValueError) as exc:
            raise ForkOverrideValidationError(str(exc)) from exc
        node = _validate_target(
            compiled,
            target,
            chain_step_keys=chain_step_keys,
            what="from_steps",
            allow_dynamic_override=False,
        )
        keys.add(node.key)
    return tuple(sorted(keys))


def _contains_exit_value(value: object, *, depth: int = 0) -> bool:
    from taskq.workflows.api._graph import Exit

    if isinstance(value, Exit):
        return True
    if depth >= 8:
        return False
    if isinstance(value, list | tuple | set | frozenset):
        return any(
            _contains_exit_value(item, depth=depth + 1)
            for item in cast("Sequence[object] | Collection[object]", value)
        )
    if isinstance(value, dict):
        return any(
            _contains_exit_value(item, depth=depth + 1)
            for item in cast("dict[object, object]", value).values()
        )
    return False


def _validate_fan_in_ceiling(
    key: str,
    node: NodeDecl,
    count: int,
    *,
    what: str,
) -> None:
    if count > SMALLINT_MAX:
        raise ForkOverrideValidationError(
            f"{what} for step {key!r} fans in {count} children, above "
            f"jobs.deps_pending's smallint domain ({SMALLINT_MAX})",
            step_key=key,
        )
    if count > MAX_FAN_IN_PER_JOIN and not node.map_child_driven:
        raise ForkOverrideValidationError(
            f"{what} for step {key!r} fans in {count} children, above the "
            f"declared maximum fan-in per join ({MAX_FAN_IN_PER_JOIN}); declare "
            "child_driven or partition the source",
            step_key=key,
        )


def _validate_dynamic_override_counts(key: str, node: NodeDecl, count: int) -> None:
    if node.map_arms is not None:
        _validate_fan_in_ceiling(key, node, count, what="route source override")
        return
    if node.map_item is not None:
        if count > MAP_INDEX_CEILING + 1:
            raise ForkOverrideValidationError(
                f"map_source override for step {key!r} carries {count} "
                f"items, past the map_index identity ceiling ({MAP_INDEX_CEILING})",
                step_key=key,
            )
        _validate_fan_in_ceiling(key, node, count, what="map_source override")


def _validate_route_override_elements(
    key: str,
    node: NodeDecl,
    validated: list[object],
) -> None:
    if node.map_arms is None:
        return
    from taskq.workflows.chain import type_tag

    for index, element in enumerate(validated):
        tag = type_tag(type(element))
        if tag not in node.map_arms:
            raise ForkOverrideValidationError(
                f"route source override for step {key!r} element #{index} "
                f"has type tag {tag!r} with no declared route arm",
                step_key=key,
            )


def _validate_dynamic_override_combination(
    compiled: CompiledWorkflow,
    overrides: Mapping[StepTarget, object],
) -> None:
    override_keys = {target.step_key for target in overrides}
    for key in sorted(override_keys):
        node = compiled.nodes[key]
        if not node.is_fan_out_source:
            continue
        join_key = f"{key}.join"
        if join_key in override_keys:
            raise ForkOverrideValidationError(
                f"cannot override both fan-out source {key!r} and its derived join "
                f"{join_key}: an overridden source materializes its own children and join",
                step_key=join_key,
            )
        join_node = compiled.nodes.get(join_key)
        nested_join_key = f"{join_key}.join"
        if (
            join_node is not None
            and join_node.is_fan_out_source
            and nested_join_key in override_keys
        ):
            raise ForkOverrideValidationError(
                f"cannot override fan-out source {key!r} and nested derived join "
                f"{nested_join_key}: the live intermediate join is itself a fan-out "
                "source and would spawn that nested join",
                step_key=nested_join_key,
            )


def _validate_override_values(
    compiled: CompiledWorkflow,
    overrides: Mapping[StepTarget, object],
) -> tuple[dict[str, str], dict[str, object]]:
    from taskq.workflows.api._runner_codec import type_adapter_for

    results: dict[str, str] = {}
    values: dict[str, object] = {}
    for target in sorted(overrides, key=lambda item: item.step_key):
        key = target.step_key
        node = compiled.nodes[key]
        value = overrides[target]
        if _contains_exit_value(value):
            raise ForkOverrideValidationError(
                f"override value for step {key!r} must not be an Exit(...) sentinel; "
                "supply the plain result value",
                step_key=key,
            )
        dynamic_target = node.is_fan_out_source or node.is_fork_spawned_join
        if dynamic_target:
            if not isinstance(value, list):
                label = (
                    "route source"
                    if node.map_arms is not None
                    else "map_source"
                    if node.map_item is not None
                    else "derived join"
                )
                raise ForkOverrideValidationError(
                    f"{label} override for step {key!r} must be a list, got {type(value).__name__}",
                    step_key=key,
                )
            _validate_dynamic_override_counts(key, node, len(cast("list[object]", value)))
        result_type = node.result_type if node.result_type is not None else object
        validated: object = cast("object", value)
        if result_type is not object and result_type is not Any:
            try:
                validated = cast("object", type_adapter_for(result_type).validate_python(value))
            except ValidationError as exc:
                # Validator messages, context, union locations, and custom error
                # types can echo the rejected value. Keep diagnostics generic.
                raise ForkOverrideValidationError(
                    f"override value for step {key!r} does not satisfy its declared "
                    f"return type {result_type!r}: validation failed",
                    step_key=key,
                ) from exc
            except (ValueError, TypeError) as exc:
                # Author validators can raise outside Pydantic's ValidationError
                # wrapper. Their messages are not input-free either.
                raise ForkOverrideValidationError(
                    f"override value for step {key!r} does not satisfy its declared "
                    f"return type {result_type!r}: validation raised {type(exc).__name__}",
                    step_key=key,
                ) from exc
        validated_object: object = validated
        if dynamic_target:
            if not isinstance(validated, list):
                raise ForkOverrideValidationError(
                    f"override value for step {key!r} must validate to a list",
                    step_key=key,
                )
            validated_list = cast("list[object]", validated)
            _validate_route_override_elements(key, node, validated_list)
            validated_object = validated_list
        try:
            envelope = {"value": encode_data_arg(validated_object)}
            result_json = dumps_jsonb_str(envelope)
        except (TypeError, ValueError) as exc:
            raise ForkOverrideValidationError(
                f"override value for step {key!r} is not JSON-serializable: "
                f"serialization raised {type(exc).__name__}",
                step_key=key,
            ) from exc
        results[key] = result_json
        values[key] = validated_object
    return results, values


def _children_map(compiled: CompiledWorkflow) -> dict[str, set[str]]:
    children: dict[str, set[str]] = {}
    for key, node in compiled.nodes.items():
        for parent in node.waits_on:
            children.setdefault(parent, set()).add(key)
    return children


def _input_tainted_keys(compiled: CompiledWorkflow) -> set[str]:
    """Nodes a replaced run input re-runs: parentless and input-reading ones."""
    tainted: set[str] = set()
    for key, node in compiled.nodes.items():
        if not node.parents:
            tainted.add(key)
            continue
        body: object = node.body if node.body is not None else node.loop_body
        reads = ctx_input_reads(body) if body is not None else None
        if reads is not False:
            tainted.add(key)
    return tainted


def _descendant_closure(children: Mapping[str, set[str]], roots: set[str]) -> set[str]:
    closure: set[str] = set()
    stack = list(roots)
    while stack:
        current = stack.pop()
        if current in closure:
            continue
        closure.add(current)
        stack.extend(children.get(current, ()))
    return closure


def compute_fork_cut(
    compiled: CompiledWorkflow,
    *,
    overridden_steps: Sequence[str],
    from_steps: Sequence[str],
    input_replaced: bool,
) -> ForkCut:
    """Compute the static DAG cut (O, R, K, K_req) for one fork request."""
    nodes = compiled.nodes
    overridden = set(overridden_steps)
    children = _children_map(compiled)
    frontier: set[str] = set()
    for key in overridden:
        frontier.update(children.get(key, ()))
    frontier.update(from_steps)
    if input_replaced:
        frontier.update(_input_tainted_keys(compiled))

    closure = _descendant_closure(children, frontier)
    pending = closure - overridden

    chain_step_keys = _chain_step_keys(compiled)
    for key in sorted(pending):
        node = nodes[key]
        if key in chain_step_keys:
            raise UnsupportedForkTargetError(
                key, "a live fork closure cannot include streaming chain steps"
            )
        if node.kind in _CHAIN_TARGET_KINDS or node.chain is not None:
            raise UnsupportedForkTargetError(
                key, "a live fork closure cannot include streaming chain nodes"
            )
        if node.is_fork_spawned_join:
            source_key = node.parents[0] if node.parents else None
            source_node = nodes.get(source_key) if source_key is not None else None
            if (
                source_key is None
                or source_node is None
                or not source_node.is_fan_out_source
                or key != f"{source_key}.join"
                or source_key not in overridden
            ):
                raise UnsupportedForkTargetError(
                    key,
                    "a live fork closure cannot include a derived join row without overriding its fan-out source",
                )
            continue
        if node.map_item is not None or node.map_arms is not None:
            raise UnsupportedForkTargetError(
                key,
                "a live fork closure cannot include a dynamic fan-out source unless it is overridden",
            )

    copied = set(nodes) - overridden - pending
    required = _required_copied_steps(compiled, copied=copied, pending=pending)
    return ForkCut(
        overridden_steps=tuple(sorted(overridden)),
        copied_steps=tuple(sorted(copied)),
        required_copied_steps=tuple(sorted(required)),
        pending_steps=tuple(sorted(pending)),
    )


def _required_copied_steps(
    compiled: CompiledWorkflow,
    *,
    copied: set[str],
    pending: set[str],
) -> set[str]:
    required: set[str] = set()
    for key in pending:
        for parent in compiled.nodes[key].parents:
            if parent in copied:
                required.add(parent)
    if any(compiled.nodes[key].skip is not None for key in pending):
        # A dispatch-time predicate reads the whole flow state, so every copied
        # successor result must remain available to it.
        required.update(copied)
    # Read-side map aggregates can address any copied source, including a
    # sunk one, so every copied derived join must retain its full result.
    required.update(key for key in copied if compiled.nodes[key].is_fork_spawned_join)
    if compiled.terminal is not None and compiled.terminal in copied:
        required.add(compiled.terminal)
    return required


def _truncated_detail_parents(
    compiled: CompiledWorkflow,
    cut: ForkCut,
    rows: Mapping[str, ForkSourceRow],
) -> set[str]:
    """Copied parents needed to rebuild truncated required joins.

    A bounded collect stores only its prefix and truncation marker on the join
    row; decoding the full value reads the join's parent rows, recursively for
    nested truncated joins. The pure cut only sees the static graph, so this
    source-dependent closure is resolved here when rows are available.
    """
    copied = set(cut.copied_steps)
    extra: set[str] = set()
    frontier = list(cut.required_copied_steps)
    seen: set[str] = set()
    while frontier:
        key = frontier.pop()
        if key in seen:
            continue
        seen.add(key)
        row = rows.get(key)
        if row is None or not _result_json_has_truncation(row.copy_result):
            continue
        for parent in compiled.nodes[key].parents:
            if parent in copied:
                extra.add(parent)
                frontier.append(parent)
    return extra


def _is_copied_exit_skip(row: ForkSourceRow | None, copied: set[str]) -> bool:
    if row is None:
        return False
    raw_skip: object = row.metadata.get("wf_skip")
    if not isinstance(raw_skip, dict):
        return False
    skip = cast("dict[str, object]", raw_skip)
    if skip.get("cause") != "exit":
        return False
    source = skip.get("source")
    return isinstance(source, str) and source in copied


def _preserve_copied_exit_skips(
    compiled: CompiledWorkflow,
    plan: ForkPlan,
    rows: Mapping[str, ForkSourceRow],
) -> ForkPlan:
    """Keep descendants skipped by a copied, actually-taken Exit terminal.

    Explicit recovery requests stay live with their full downstream closure:
    every ``from_steps`` target, every overridden node that replaces a
    copied exit-skipped row, and every input-tainted node when the input is
    replaced. Other tainted descendants retain the source control-flow outcome
    instead of executing merely because a sibling changed.
    """
    copied = set(plan.copied_steps)
    pending = set(plan.pending_steps)
    children = _children_map(compiled)
    recovery_roots = set(plan.requested_from_steps)
    if plan.input_replaced:
        recovery_roots.update(_input_tainted_keys(compiled))
    for key in plan.overridden_steps:
        if _is_copied_exit_skip(rows.get(key), copied):
            recovery_roots.add(key)
    recovered = _descendant_closure(children, recovery_roots)
    preserved: set[str] = set()
    for key in pending - recovered:
        if _is_copied_exit_skip(rows.get(key), copied):
            preserved.add(key)
    if not preserved:
        return plan
    copied.update(preserved)
    pending.difference_update(preserved)
    return ForkPlan(
        cut=ForkCut(
            overridden_steps=plan.overridden_steps,
            copied_steps=tuple(sorted(copied)),
            required_copied_steps=tuple(
                sorted(_required_copied_steps(compiled, copied=copied, pending=pending))
            ),
            pending_steps=tuple(sorted(pending)),
        ),
        override_results=plan.override_results,
        input_replaced=plan.input_replaced,
        request_hash=plan.request_hash,
        requested_from_steps=plan.requested_from_steps,
        override_values=plan.override_values,
        spawned_child_counts=plan.spawned_child_counts,
    )


def validate_fork_source_rows(
    compiled: CompiledWorkflow,
    cut: ForkCut,
    rows: Mapping[str, ForkSourceRow],
) -> None:
    """Validate every copied prerequisite against the source snapshot."""
    issues: dict[str, str] = {}

    def _add(key: str, status: str) -> None:
        issues.setdefault(key, status)

    for key in cut.copied_steps:
        row = rows.get(key)
        if row is None:
            _add(key, "missing")
            continue
        if row.status != "succeeded":
            _add(key, row.status)
            continue
        node = compiled.nodes[key]
        if node.is_fork_spawned_join and _result_json_has_truncation(row.copy_result):
            raise UnsupportedForkTargetError(
                key,
                "a copied truncated <source>.join result cannot rebuild its detail rows",
            )
    required = set(cut.required_copied_steps) | _truncated_detail_parents(compiled, cut, rows)
    for key in sorted(required):
        row = rows.get(key)
        if row is None:
            _add(key, "missing")
            continue
        if row.status != "succeeded":
            _add(key, row.status)
            continue
        if row.result_missing or row.result_expired or row.copy_result is None:
            _add(key, "result_expired")
    if issues:
        raise ForkSourceStateError([(key, issues[key]) for key in sorted(issues)])


def fork_plan_sizes(
    plan: ForkPlan,
    rows: Mapping[str, ForkSourceRow],
) -> tuple[int, int]:
    """Return ``(materialized row count, seeded result bytes)`` for *plan*."""
    spawned_children = sum(plan.spawned_child_counts.values())
    row_count = (
        1
        + len(plan.overridden_steps)
        + len(plan.copied_steps)
        + len(plan.pending_steps)
        + spawned_children
    )
    override_bytes = sum(len(value.encode("utf-8")) for value in plan.override_results.values())
    copied_bytes = 0
    for key in plan.copied_steps:
        row = rows.get(key)
        if row is None or row.result_missing:
            continue
        if row.result_size_bytes is not None:
            copied_bytes += row.result_size_bytes
        elif row.copy_result is not None:
            encoded = (
                row.copy_result
                if isinstance(row.copy_result, str)
                else dumps_jsonb_str(row.copy_result)
            )
            copied_bytes += len(encoded.encode("utf-8"))
    return row_count, override_bytes + copied_bytes


def enforce_fork_plan_budget(
    plan: ForkPlan,
    rows: Mapping[str, ForkSourceRow],
    limits: ForkPlanLimits | None = None,
) -> None:
    """Raise :class:`ForkPlanTooLargeError` when the plan exceeds its bounds."""
    effective = limits
    if effective is None:
        effective = ForkPlanLimits(
            max_rows=FORK_PLAN_MAX_ROWS,
            max_bytes=FORK_PLAN_MAX_BYTES,
        )
    rows_used, bytes_used = fork_plan_sizes(plan, rows)
    if rows_used > effective.max_rows or bytes_used > effective.max_bytes:
        raise ForkPlanTooLargeError(
            rows=rows_used,
            max_rows=effective.max_rows,
            bytes_=bytes_used,
            max_bytes=effective.max_bytes,
        )


def _request_hash(
    *,
    source_run_id: JobId,
    override_results: Mapping[str, str],
    route_override_type_tags: Mapping[str, Sequence[str]],
    from_steps: Sequence[str],
    input_replaced: bool,
    encoded_input: object,
    bypass_cache: bool,
    priority: int | None,
    max_active_runs: int | None,
    reason: str | None,
) -> str:
    document: dict[str, object] = {
        "source_run_id": str(source_run_id),
        "overrides": [
            [key, _json_loads(override_results[key])] for key in sorted(override_results)
        ],
        "from_steps": sorted(from_steps),
        "input_replaced": input_replaced,
        "input": encoded_input if input_replaced else None,
        "bypass_cache": bypass_cache,
        "priority": priority,
        "max_active_runs": max_active_runs,
        "reason": reason,
    }
    if route_override_type_tags:
        document["route_override_type_tags"] = {
            key: list(tags) for key, tags in sorted(route_override_type_tags.items())
        }
    canonical = dumps_str(document, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def normalize_run_key_argument(key: str | None, run_key: str | None) -> str | None:
    """Apply the ``key``/``run_key`` alias rule, returning one key or ``None``."""
    if run_key is None:
        return key
    if key is not None and key != run_key:
        raise ValueError(
            f"fork_run: key={key!r} and run_key={run_key!r} are both given and "
            "disagree; the run key is one value, so pass one spelling"
        )
    return run_key


def plan_fork(
    compiled: CompiledWorkflow,
    *,
    source_run_id: JobId,
    overrides: Mapping[StepTargetLike, object] | Sequence[StepOverride] | None = None,
    from_steps: Collection[StepTargetLike] | str = (),
    input: object = UNSET,
    bypass_cache: bool = True,
    priority: int | None = None,
    max_active_runs: int | None = None,
    reason: str | None = None,
) -> ForkPlan:
    """Validate targets/overrides and compute the fork cut before any DB read."""
    chain_keys = _chain_step_keys(compiled)
    normalized_overrides = _normalize_overrides(compiled, overrides, chain_step_keys=chain_keys)
    normalized_from = _normalize_from_steps(compiled, from_steps, chain_step_keys=chain_keys)
    input_replaced = input is not UNSET
    if not normalized_overrides and not normalized_from and not input_replaced:
        raise ValueError("fork_run requires at least one of overrides, from_steps, or input")
    _validate_dynamic_override_combination(compiled, normalized_overrides)
    override_results, override_values = _validate_override_values(compiled, normalized_overrides)
    cut = compute_fork_cut(
        compiled,
        overridden_steps=tuple(item.step_key for item in normalized_overrides),
        from_steps=normalized_from,
        input_replaced=input_replaced,
    )
    spawned_child_counts: dict[str, int] = {}
    route_override_type_tags: dict[str, list[str]] = {}
    for target in normalized_overrides:
        node = compiled.nodes[target.step_key]
        if node.is_fan_out_source:
            validated = override_values[target.step_key]
            spawned_child_counts[target.step_key] = (
                len(cast("list[object]", validated)) if isinstance(validated, list) else 0
            )
            if node.map_arms is not None and isinstance(validated, list):
                from taskq.workflows.chain import type_tag

                route_override_type_tags[target.step_key] = [
                    type_tag(type(element)) for element in cast("list[object]", validated)
                ]
    encoded_input: object = None
    if input_replaced:
        try:
            encoded_input = encode_data_arg(input)
            dumps_jsonb_str({"value": encoded_input})
        except (TypeError, ValueError) as exc:
            raise ForkOverrideValidationError(
                f"fork input is not JSON-serializable: {exc}"
            ) from exc
    digest = _request_hash(
        source_run_id=source_run_id,
        override_results=override_results,
        route_override_type_tags=route_override_type_tags,
        from_steps=normalized_from,
        input_replaced=input_replaced,
        encoded_input=encoded_input,
        bypass_cache=bypass_cache,
        priority=priority,
        max_active_runs=max_active_runs,
        reason=reason,
    )
    return ForkPlan(
        cut=cut,
        override_results=override_results,
        input_replaced=input_replaced,
        request_hash=digest,
        requested_from_steps=normalized_from,
        override_values=override_values,
        spawned_child_counts=spawned_child_counts,
    )


# ── source row decoding ──────────────────────────────────────────────────


def _source_root_from_record(rec: Any) -> _SourceRoot:
    metadata_raw = rec["metadata"]
    return _SourceRoot(
        flow_id=JobId(rec["id"]),
        status=str(rec["status"]),
        metadata=_decode_object(metadata_raw),
        payload_raw=rec["payload"],
        required_worker_schema=rec["required_worker_schema"],
        finished_at=rec["finished_at"],
        payload_md5=rec["payload_md5"],
        metadata_md5=rec["metadata_md5"],
    )


def _source_node_from_record(rec: Any) -> ForkSourceRow:
    return ForkSourceRow(
        job_id=JobId(rec["id"]),
        step_key=str(rec["step_key"]),
        status=str(rec["status"]),
        attempt=int(rec["attempt"] or 0),
        max_attempts=int(rec["max_attempts"] or 1),
        payload_raw=rec["payload"],
        payload_md5=rec["payload_md5"],
        result_size_bytes=rec["result_size_bytes"],
        result_expires_at=rec["result_expires_at"],
        result_missing=bool(rec["result_missing"]),
        result_expired=bool(rec["result_expired"]),
        result_md5=rec["result_md5"],
        metadata_md5=rec["metadata_md5"],
        copy_result=rec["copy_result"],
        copy_payload=rec["copy_payload"],
        metadata=_decode_object(rec["metadata"]),
    )


def _source_rows_fingerprint(rows: Mapping[str, ForkSourceRow]) -> tuple[object, ...]:
    return tuple(rows[key].fingerprint() for key in sorted(rows))


def _root_fingerprint(root: _SourceRoot) -> tuple[object, ...]:
    return (
        root.status,
        root.finished_at,
        root.required_worker_schema,
        root.payload_md5,
        root.metadata_md5,
    )


# ── row builders ─────────────────────────────────────────────────────────


def _static_payload(node: NodeDecl, new_input: object) -> dict[str, object]:
    data_args = [value for kind, value in node.args if kind == "d"]
    payload: dict[str, object] = {}
    if not node.parents:
        payload[INPUT_KEY] = encode_data_arg(new_input)
    if data_args:
        payload[WF_ARGS_KEY] = [encode_data_arg(value) for value in data_args]
    return payload


def _admission_terms(node: NodeDecl, new_input: object) -> tuple[tuple[str, ...], tuple[str, ...]]:
    declared_args = tuple(value for kind, value in node.args if kind == "d")
    key_payloads = (new_input, *declared_args) if not node.parents else declared_args
    limits = rate_limit_names(
        node.rate_limits, what=f"step {node.key!r}'s rate_limits"
    ) + keyed_rate_limit_names(
        node.rate_limits, key_payloads, what=f"step {node.key!r}'s rate_limits"
    )
    reservations = resolve_reservation_names(
        cast("Sequence[PolicyReservation]", tuple(node.reservations)),
        key_payloads,
        what=f"step {node.key!r}'s reservations",
    )
    return limits, reservations


def _seeded_metadata(
    *,
    new_flow_id: JobId,
    source_run_id: JobId,
    node: NodeDecl,
    mode: str,
    source_row: ForkSourceRow | None,
    new_input: object,
    retry_spec: RetrySpec | None,
    result_json: str | None,
) -> dict[str, object]:
    limits, reservations = _admission_terms(node, new_input)
    metadata = _row_metadata(
        new_flow_id,
        rate_limits=limits,
        reservations=reservations,
        retry=retry_spec,
    )
    if mode == "copied" and source_row is not None:
        for key in _COPIED_METADATA_KEYS:
            if key in source_row.metadata:
                metadata[key] = source_row.metadata[key]
    if node.parents and "blocking_reason" not in metadata:
        metadata["blocking_reason"] = BLOCKING_REASON_JOIN
    metadata["wf_fork_seed"] = {
        "mode": mode,
        "source_run_id": str(source_run_id),
        "source_step_key": node.key,
        **({"source_job_id": str(source_row.job_id)} if source_row is not None else {}),
    }
    if result_json is not None:
        metadata["wf_result_hash"] = result_hash_metadata(result_json)
    return metadata


def _pending_metadata(
    *,
    new_flow_id: JobId,
    node: NodeDecl,
    new_input: object,
    retry_spec: RetrySpec | None,
    bypass_cache: bool,
    has_materialized_parent: bool,
    source_job_id: JobId | None,
) -> dict[str, object]:
    limits, reservations = _admission_terms(node, new_input)
    metadata = _row_metadata(
        new_flow_id,
        rate_limits=limits,
        reservations=reservations,
        retry=retry_spec,
    )
    if bypass_cache:
        metadata[BYPASS_CACHE_KEY] = True
    if source_job_id is not None:
        metadata["wf_fork_source_job_id"] = str(source_job_id)
    if node.kind == "gather" and node.body is None:
        metadata[WF_NODE_KIND_KEY] = "gather"
    if has_materialized_parent:
        metadata["blocking_reason"] = BLOCKING_REASON_JOIN
    return metadata


def _build_root_metadata(
    *,
    compiled: CompiledWorkflow,
    source_root: _SourceRoot,
    plan: ForkPlan,
    priority: int | None,
    new_input: object,
    principal: object,
    reason: str | None,
) -> dict[str, object]:
    wf_fork: dict[str, object] = {
        "forked_from_run_id": str(source_root.flow_id),
        "overridden_steps": list(plan.overridden_steps),
        "from_steps": list(plan.requested_from_steps),
        "input_replaced": plan.input_replaced,
        "request_hash": plan.request_hash,
    }
    if reason is not None:
        wf_fork["reason"] = bound_reason(reason, 500)
    if principal is not None:
        wf_fork["principal"] = principal_subject(principal)
    extra: dict[str, object] = {"wf_fork": wf_fork}
    if compiled.run_reservations:
        names = tuple(
            sorted(
                dict.fromkeys(
                    resolve_reservation_names(
                        cast("Sequence[PolicyReservation]", compiled.run_reservations),
                        (new_input,),
                        what=f"workflow {compiled.name!r}'s run_reservations",
                    )
                )
            )
        )
        if names:
            extra["run_reservations"] = list(names)
    if bool(compiled.run_reservations) or (
        source_root.metadata.get(WF_RUN_RESERVATION_LINEAGE_KEY) is True
    ):
        extra[WF_RUN_RESERVATION_LINEAGE_KEY] = True
    if priority is not None:
        extra["wf_priority"] = priority
    if any(node.kind == "chain_barrier" for node in compiled.nodes.values()):
        extra[WF_CHAIN_BARRIER_KEY] = True
    effects = collect_terminal_effects(compiled)
    on_terminal = run_terminal_effect(effects)
    if on_terminal is not None:
        extra[WF_ON_TERMINAL_KEY] = run_terminal_binding_template(on_terminal)
        extra[WF_ON_TERMINAL_PENDING_KEY] = True
    return extra


def _required_schema_for(
    compiled: CompiledWorkflow,
    source_root: _SourceRoot,
) -> int | None:
    effects = collect_terminal_effects(compiled)
    declared_kinds = frozenset(item.kind for item in effects.values())
    floor = required_workflow_schema(
        on_exhaustion="exhaustion" in declared_kinds,
        run_reservations=bool(compiled.run_reservations),
        on_terminal="run_terminal" in declared_kinds,
    )
    lineage = bool(compiled.run_reservations) or (
        source_root.metadata.get(WF_RUN_RESERVATION_LINEAGE_KEY) is True
    )
    declared: int | None = floor
    if lineage:
        declared = max(declared or 0, RUN_RESERVATIONS_SCHEMA)
    if source_root.required_worker_schema is not None:
        declared = max(declared or 0, int(source_root.required_worker_schema))
    if declared is not None:
        validate_required_worker_schema(declared)
    return declared


async def _read_existing_fork_hash(
    conn: ConnLike,
    sql: ForkSql,
    *,
    by_key: bool,
    run_scope: str,
    run_key: str,
    flow_id: JobId | None,
) -> str | None:
    if by_key:
        row = await conn.fetchrow(sql.existing_root_by_key, run_scope, run_key)
    else:
        row = await conn.fetchrow(sql.existing_root_by_id, flow_id)
    if row is None:
        return None
    metadata = _decode_object(row["metadata"])
    fork_meta = metadata.get("wf_fork")
    existing_hash = (
        cast("dict[str, object]", fork_meta).get("request_hash")
        if isinstance(fork_meta, dict)
        else None
    )
    return existing_hash if isinstance(existing_hash, str) else None


async def execute_fork(
    compiled: CompiledWorkflow,
    pool: Any,
    schema: str,
    *,
    source_run_id: JobId,
    overrides: Mapping[StepTargetLike, object] | Sequence[StepOverride] | None = None,
    from_steps: Collection[StepTargetLike] | str = (),
    input: object = UNSET,
    key: str | None = None,
    run_key: str | None = None,
    priority: int | None = None,
    max_active_runs: int | None = None,
    bypass_cache: bool = True,
    principal: object = None,
    reason: str | None = None,
    acquire_timeout: float | None = None,
    wsql: WorkflowSql | None = None,
) -> ForkRunResult:
    """Create one forked run atomically, or adopt an identical existing one."""
    from taskq.inspection import coerce_job_id
    from taskq.workflows._admission import validate_max_active_runs
    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows.api._runner_codec import FlowEntryShim

    source_run_id = coerce_job_id(source_run_id, what="source_run_id")
    run_key = normalize_run_key_argument(key, run_key)
    try:
        if priority is not None:
            check_priority_domain(priority, what="the forked run's priority override")
        if max_active_runs is not None:
            validate_max_active_runs(max_active_runs, what="fork_run's max_active_runs")
        plan = plan_fork(
            compiled,
            source_run_id=source_run_id,
            overrides=overrides,
            from_steps=from_steps,
            input=input,
            bypass_cache=bypass_cache,
            priority=priority,
            max_active_runs=max_active_runs,
            reason=reason,
        )
    except ValueError as exc:
        raise _ForkOptionValidationError(str(exc)) from exc
    effective_wsql = wsql if wsql is not None else WorkflowSql.build(schema)
    sql = fork_sql(schema)
    all_node_keys = tuple(sorted(compiled.nodes))
    copied_keys = plan.copied_steps
    from_steps_list = list(plan.requested_from_steps)
    run_scope = run_idempotency_scope(compiled.name)
    provided_run_key = run_key
    final_run_key = provided_run_key or f"flow:{new_uuid()}"

    # Pre-transaction read: validate the source state and build the plan
    # without holding a write lock across validation. A committed run key
    # with the same request hash adopts the existing fork lock-free before
    # the source snapshot is re-read, so a replay stays idempotent even if
    # source results have since aged out.
    async with machinery_region(
        pool, timeout=acquire_timeout, operation="fork validation"
    ) as read_conn:
        if provided_run_key is not None:
            existing_rec = await read_conn.fetchrow(
                sql.existing_root_by_key, run_scope, provided_run_key
            )
            if existing_rec is not None:
                existing_meta = _decode_object(existing_rec["metadata"])
                raw_fork = existing_meta.get("wf_fork")
                existing_hash = (
                    cast("dict[str, object]", raw_fork).get("request_hash")
                    if isinstance(raw_fork, dict)
                    else None
                )
                if existing_hash != plan.request_hash:
                    raise ForkRequestConflictError(
                        provided_run_key,
                        existing_run_id=JobId(existing_rec["id"]),
                        existing_hash=existing_hash if isinstance(existing_hash, str) else None,
                        requested_hash=plan.request_hash,
                    )
                existing_flow_id = JobId(existing_rec["id"])
                seeded_recs = await read_conn.fetch(
                    sql.existing_seeded_steps,
                    existing_flow_id,
                    list(all_node_keys),
                )
                return _replayed_fork_result(
                    RunClaim(
                        flow_id=existing_flow_id,
                        created=False,
                        status=str(existing_rec["status"]),
                        required_worker_schema=existing_rec["required_worker_schema"],
                        dedup_reason="run_key",
                    ),
                    source_run_id,
                    plan,
                    all_node_keys=all_node_keys,
                    seeded_steps=tuple(str(rec["step_key"]) for rec in seeded_recs),
                )
        root_rec = await read_conn.fetchrow(sql.source_root, source_run_id)
        if root_rec is None:
            raise ForkSourceNotFoundError(source_run_id)
        source_root = _source_root_from_record(root_rec)
        source_workflow = source_root.metadata.get("workflow")
        if not isinstance(source_workflow, str) or source_workflow != compiled.name:
            raise ForkWorkflowMismatchError(
                source_run_id,
                expected_workflow=compiled.name,
                source_workflow=source_workflow if isinstance(source_workflow, str) else None,
            )
        if source_root.status not in _FORK_TERMINAL_STATUSES:
            raise ForkSourceNotTerminalError(source_run_id, source_root.status)
        snapshot_recs = await read_conn.fetch(
            sql.source_node_snapshot,
            source_run_id,
            list(copied_keys),
            list(all_node_keys),
        )
        rows = {str(rec["step_key"]): _source_node_from_record(rec) for rec in snapshot_recs}
    plan = _preserve_copied_exit_skips(compiled, plan, rows)
    copied_keys = plan.copied_steps
    validate_fork_source_rows(compiled, plan.cut, rows)
    enforce_fork_plan_budget(plan, rows)

    try:
        effective_cap = resolve_max_active_runs(
            compiled.max_active_runs,
            max_active_runs,
            workflow=compiled.name,
        )
    except ValueError as exc:
        raise _ForkOptionValidationError(str(exc)) from exc
    pre_root_fp = _root_fingerprint(source_root)
    pre_rows_fp = _source_rows_fingerprint(rows)
    lock_timeout_ms = max(
        1,
        int(
            DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS
            if acquire_timeout is None
            else acquire_timeout * 1000
        ),
    )

    async with (
        machinery_checkout(pool, timeout=acquire_timeout, operation="fork create") as conn,
        machinery_transaction(conn, operation="fork create"),
    ):
        await machinery_statement(
            conn.execute("SELECT set_config('lock_timeout', $1, true)", str(lock_timeout_ms)),
            operation="fork lock timeout",
        )
        locked_rec = await machinery_statement(
            conn.fetchrow(sql.source_root_lock, source_run_id),
            operation="fork source lock",
        )
        if locked_rec is None:
            raise ForkSourceNotFoundError(source_run_id)
        locked_root = _source_root_from_record(locked_rec)
        if locked_root.status not in _FORK_TERMINAL_STATUSES:
            raise ForkSourceNotTerminalError(source_run_id, locked_root.status)
        locked_workflow = locked_root.metadata.get("workflow")
        if not isinstance(locked_workflow, str) or locked_workflow != compiled.name:
            raise ForkWorkflowMismatchError(
                source_run_id,
                expected_workflow=compiled.name,
                source_workflow=locked_workflow if isinstance(locked_workflow, str) else None,
            )
        locked_snapshot = await machinery_statement(
            conn.fetch(
                sql.source_node_snapshot,
                source_run_id,
                list(copied_keys),
                list(all_node_keys),
            ),
            operation="fork source fingerprint",
        )
        locked_rows = {
            str(rec["step_key"]): _source_node_from_record(rec) for rec in locked_snapshot
        }
        if (
            _root_fingerprint(locked_root) != pre_root_fp
            or _source_rows_fingerprint(locked_rows) != pre_rows_fp
        ):
            raise ForkSourceStateError([(str(source_run_id), "changed")])
        validate_fork_source_rows(compiled, plan.cut, locked_rows)

        effective_input = (
            input if plan.input_replaced else decode_flow_input(locked_root.payload_raw)
        )

        if effective_cap is not None:
            admitted = await machinery_statement(
                admit_active_run(
                    conn,
                    effective_wsql,
                    workflow=compiled.name,
                    scope=run_scope,
                    cap=effective_cap,
                    timeout_ms=DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS,
                    run_key=provided_run_key,
                ),
                operation="fork active run admission",
            )
            if admitted is not None:
                existing_hash = await _read_existing_fork_hash(
                    conn,
                    sql,
                    by_key=False,
                    run_scope=run_scope,
                    run_key=final_run_key,
                    flow_id=admitted.flow_id,
                )
                if existing_hash != plan.request_hash:
                    raise ForkRequestConflictError(
                        provided_run_key or final_run_key,
                        existing_run_id=admitted.flow_id,
                        existing_hash=existing_hash,
                        requested_hash=plan.request_hash,
                    )
                return _fork_result(admitted, source_run_id, plan)

        required_schema = _required_schema_for(compiled, locked_root)
        root_extra = _build_root_metadata(
            compiled=compiled,
            source_root=locked_root,
            plan=plan,
            priority=priority,
            new_input=effective_input,
            principal=principal,
            reason=reason,
        )
        root_payload = {INPUT_KEY: encode_data_arg(effective_input)}
        claim = await machinery_statement(
            insert_flow_run(
                conn,
                effective_wsql,
                entry=FlowEntryShim(compiled.name, root_payload),
                run_key=final_run_key,
                extra_metadata=root_extra,
                required_worker_schema=required_schema,
            ),
            operation="fork root insert",
        )
        if not claim.created:
            existing_hash = await _read_existing_fork_hash(
                conn,
                sql,
                by_key=True,
                run_scope=run_scope,
                run_key=final_run_key,
                flow_id=None,
            )
            if existing_hash != plan.request_hash:
                raise ForkRequestConflictError(
                    provided_run_key or final_run_key,
                    existing_run_id=claim.flow_id,
                    existing_hash=existing_hash,
                    requested_hash=plan.request_hash,
                )
            return _fork_result(claim, source_run_id, plan)

        new_flow_id = claim.flow_id
        dynamic_source_keys = tuple(
            key for key in plan.overridden_steps if compiled.nodes[key].is_fan_out_source
        )
        dynamic_join_keys = {f"{key}.join" for key in dynamic_source_keys}
        materialized = set(plan.overridden_steps) | set(plan.copied_steps) | set(plan.pending_steps)
        static_materialized = materialized - dynamic_join_keys
        static_pending_keys = tuple(
            key for key in plan.pending_steps if key not in dynamic_join_keys
        )
        pending_set = set(plan.pending_steps)
        node_ids = {key: new_uuid() for key in sorted(static_materialized)}

        # Seeded rows (overridden + copied prefix).
        seeded_keys = sorted(
            (set(plan.overridden_steps) | set(plan.copied_steps)) - dynamic_join_keys
        )
        seeded_metadata: dict[str, dict[str, object]] = {}
        if seeded_keys:
            seeded_arrays, seeded_metadata = _seeded_insert_arrays(
                compiled=compiled,
                seeded_keys=seeded_keys,
                plan=plan,
                rows=rows,
                node_ids=node_ids,
                new_flow_id=new_flow_id,
                source_run_id=source_run_id,
                effective_input=effective_input,
                priority=priority,
                required_schema=required_schema,
            )
            await machinery_statement(
                conn.execute(sql.seeded_nodes_insert, *seeded_arrays),
                operation="fork seeded nodes insert",
            )

        # Fresh pending rows for the live downstream closure. A live derived
        # join's row is materialized by insert_fork below, not by this static
        # pending insert; its consumer still counts it as a pending parent.
        if static_pending_keys:
            pending_arrays = _pending_insert_arrays(
                compiled=compiled,
                pending_keys=static_pending_keys,
                pending_set=pending_set,
                node_ids=node_ids,
                materialized=materialized,
                new_flow_id=new_flow_id,
                rows=rows,
                effective_input=effective_input,
                priority=priority,
                required_schema=required_schema,
                bypass_cache=bypass_cache,
            )
            await machinery_statement(
                conn.execute(sql.pending_nodes_insert, *pending_arrays),
                operation="fork pending nodes insert",
            )

        # Edges between static materialized nodes (copied/overridden parents
        # feed pending children's argument resolution; pending parents carry
        # the dependency counter). A live derived join's edges are written by
        # insert_fork below.
        child_ids: list[Any] = []
        parent_ids: list[Any] = []
        policies: list[str] = []
        for key in sorted(static_materialized):
            node = compiled.nodes[key]
            for parent in dict.fromkeys(node.parents):
                if parent in static_materialized:
                    child_ids.append(node_ids[key])
                    parent_ids.append(node_ids[parent])
                    policies.append(node.on_failure)
        if child_ids:
            await machinery_statement(
                conn.execute(
                    sql.edges_insert,
                    child_ids,
                    parent_ids,
                    [new_flow_id] * len(child_ids),
                    policies,
                ),
                operation="fork edges insert",
            )

        # Overridden fan-out sources spawn their children and join inside this
        # same transaction. Empty lists still materialize the join row and fire
        # it born-zero; override direct joins were already seeded above.
        for key in sorted(dynamic_source_keys):
            node = compiled.nodes[key]
            override_value = plan.override_values[key]
            source_row: dict[str, Any] = {
                "id": node_ids[key],
                "step_key": key,
                "metadata": seeded_metadata[key],
            }
            if node.map_item is not None:
                dynamic_fork = build_map_fork(
                    compiled,
                    source_row,
                    node,
                    {"value": override_value},
                    run_priority=priority,
                )
            else:
                dynamic_fork = build_route_fork(
                    compiled,
                    source_row,
                    node,
                    override_value,
                    run_priority=priority,
                )
            await machinery_statement(
                insert_fork(
                    conn,
                    effective_wsql,
                    flow_id=new_flow_id,
                    parent_id=JobId(node_ids[key]),
                    parent_step_key=key,
                    fork=dynamic_fork,
                    bypass_cache=bypass_cache,
                    join_source_job_id=(
                        source_join.job_id
                        if (source_join := rows.get(f"{key}.join")) is not None
                        else None
                    ),
                ),
                operation="fork dynamic fan-out insert",
            )
        await machinery_statement(
            conn.execute(sql.root_start, new_flow_id),
            operation="fork root start",
        )
        if principal is not None:
            await record_admin_action(
                conn,
                schema=schema,
                principal=principal,
                action="workflow.fork",
                target_type="workflow_run",
                target_id=str(source_run_id),
                reason=reason,
                detail={
                    "fork_run_id": str(new_flow_id),
                    "overridden_steps": list(plan.overridden_steps),
                    "from_steps": from_steps_list,
                    "input_replaced": plan.input_replaced,
                },
            )
    # Strictly post-commit and best-effort: the fork is durable, and the
    # decision sink swallows its own persistence failures.
    await emit_run_forked(
        pool,
        effective_wsql,
        job_id=new_flow_id,
        source_run_id=source_run_id,
        overridden_steps=plan.overridden_steps,
        from_steps=tuple(from_steps_list),
        seeded_steps=tuple(sorted(set(plan.overridden_steps) | set(plan.copied_steps))),
        pending_steps=plan.pending_steps,
        input_replaced=plan.input_replaced,
        acquire_timeout=acquire_timeout,
    )
    return ForkRunResult(
        claim=RunClaim(
            flow_id=new_flow_id,
            created=True,
            status="running",
            required_worker_schema=claim.required_worker_schema,
        ),
        source_run_id=source_run_id,
        seeded_steps=tuple(sorted(set(plan.overridden_steps) | set(plan.copied_steps))),
        overridden_steps=plan.overridden_steps,
        pending_steps=plan.pending_steps,
    )


def _fork_result(
    claim: RunClaim,
    source_run_id: JobId,
    plan: ForkPlan,
) -> ForkRunResult:
    return ForkRunResult(
        claim=claim,
        source_run_id=source_run_id,
        seeded_steps=tuple(sorted(set(plan.overridden_steps) | set(plan.copied_steps))),
        overridden_steps=plan.overridden_steps,
        pending_steps=plan.pending_steps,
    )


def _replayed_fork_result(
    claim: RunClaim,
    source_run_id: JobId,
    plan: ForkPlan,
    *,
    all_node_keys: Sequence[str],
    seeded_steps: Sequence[str],
) -> ForkRunResult:
    seeded = tuple(sorted(seeded_steps))
    seeded_set = set(seeded)
    return ForkRunResult(
        claim=claim,
        source_run_id=source_run_id,
        seeded_steps=seeded,
        overridden_steps=plan.overridden_steps,
        pending_steps=tuple(key for key in all_node_keys if key not in seeded_set),
    )


def _seeded_insert_arrays(
    *,
    compiled: CompiledWorkflow,
    seeded_keys: Sequence[str],
    plan: ForkPlan,
    rows: Mapping[str, ForkSourceRow],
    node_ids: Mapping[str, Any],
    new_flow_id: JobId,
    source_run_id: JobId,
    effective_input: object,
    priority: int | None,
    required_schema: int | None,
) -> tuple[tuple[object, ...], dict[str, dict[str, object]]]:
    seeded_metadata: dict[str, dict[str, object]] = {}
    ids: list[Any] = []
    actors: list[str] = []
    queues: list[str] = []
    payloads: list[str] = []
    max_attemptses: list[int] = []
    retry_kinds: list[str] = []
    step_keys: list[str] = []
    metadatas: list[str] = []
    scopes: list[str] = []
    idem_keys: list[str] = []
    priorities: list[int] = []
    deadlines: list[object] = []
    fairness: list[str] = []
    required_schemas: list[object] = []
    base_s: list[float] = []
    cap_s: list[float] = []
    backoffs: list[str] = []
    jitters: list[float] = []
    results: list[object] = []
    result_sizes: list[object] = []
    parent_ids: list[object] = []

    for key in seeded_keys:
        node = compiled.nodes[key]
        retry_spec = node_retry_spec(node)
        curve = row_retry_curve(retry_spec.policy if retry_spec is not None else None)
        source_row = rows.get(key)
        if key in plan.override_results:
            mode = "overridden"
            result_json: str | None = plan.override_results[key]
            result_size: int | None = len(result_json.encode("utf-8"))
            payload_doc = _static_payload(node, effective_input)
            payload_json = dumps_jsonb_str(payload_doc)
        else:
            mode = "copied"
            result_json = (
                source_row.copy_result
                if source_row is not None and isinstance(source_row.copy_result, str)
                else None
            )
            if (
                source_row is not None
                and source_row.copy_result is not None
                and not isinstance(source_row.copy_result, str)
            ):
                result_json = dumps_jsonb_str(source_row.copy_result)
            result_size = (
                source_row.result_size_bytes
                if source_row is not None and source_row.result_size_bytes is not None
                else (len(result_json.encode("utf-8")) if result_json is not None else None)
            )
            if source_row is not None and source_row.copy_payload is not None:
                raw_payload = source_row.copy_payload
                payload_json = (
                    raw_payload if isinstance(raw_payload, str) else dumps_jsonb_str(raw_payload)
                )
            else:
                payload_json = dumps_jsonb_str(_static_payload(node, effective_input))
        metadata = _seeded_metadata(
            new_flow_id=new_flow_id,
            source_run_id=source_run_id,
            node=node,
            mode=mode,
            source_row=source_row,
            new_input=effective_input,
            retry_spec=retry_spec,
            result_json=result_json,
        )
        seeded_metadata[key] = metadata
        ids.append(node_ids[key])
        actors.append(node.actor)
        queues.append(node.queue)
        payloads.append(payload_json)
        max_attemptses.append(node.max_attempts)
        retry_kinds.append(retry_spec.policy.kind if retry_spec is not None else "transient")
        step_keys.append(key)
        metadatas.append(_jsonb(metadata))
        scopes.append(step_idempotency_scope(new_flow_id))
        idem_keys.append(step_idempotency_key(key))
        priorities.append(resolve_priority(priority, node.priority))
        deadlines.append(node.start_to_close)
        fairness.append(str(new_flow_id))
        required_schemas.append(required_schema)
        base_s.append(curve[0])
        cap_s.append(curve[1])
        backoffs.append(curve[2])
        jitters.append(curve[3])
        results.append(result_json)
        result_sizes.append(result_size)
        parent_ids.append(node_ids[node.parents[0]] if node.is_fork_spawned_join else None)
    arrays = (
        ids,
        actors,
        queues,
        payloads,
        max_attemptses,
        retry_kinds,
        step_keys,
        metadatas,
        scopes,
        idem_keys,
        priorities,
        deadlines,
        fairness,
        required_schemas,
        base_s,
        cap_s,
        backoffs,
        jitters,
        results,
        result_sizes,
        parent_ids,
    )
    return arrays, seeded_metadata


def _pending_insert_arrays(
    *,
    compiled: CompiledWorkflow,
    pending_keys: Sequence[str],
    pending_set: set[str],
    node_ids: Mapping[str, Any],
    materialized: set[str],
    new_flow_id: JobId,
    rows: Mapping[str, ForkSourceRow],
    effective_input: object,
    priority: int | None,
    required_schema: int | None,
    bypass_cache: bool,
) -> tuple[object, ...]:
    ids: list[Any] = []
    actors: list[str] = []
    queues: list[str] = []
    payloads: list[str] = []
    max_attemptses: list[int] = []
    retry_kinds: list[str] = []
    step_keys: list[str] = []
    deps: list[int] = []
    metadatas: list[str] = []
    scopes: list[str] = []
    idem_keys: list[str] = []
    priorities: list[int] = []
    deadlines: list[object] = []
    fairness: list[str] = []
    required_schemas: list[object] = []
    base_s: list[float] = []
    cap_s: list[float] = []
    backoffs: list[str] = []
    jitters: list[float] = []

    for key in pending_keys:
        node = compiled.nodes[key]
        retry_spec = node_retry_spec(node)
        curve = row_retry_curve(retry_spec.policy if retry_spec is not None else None)
        materialized_parents = [
            parent for parent in dict.fromkeys(node.parents) if parent in materialized
        ]
        deps_pending = sum(1 for parent in materialized_parents if parent in pending_set)
        source_row = rows.get(key)
        metadata = _pending_metadata(
            new_flow_id=new_flow_id,
            node=node,
            new_input=effective_input,
            retry_spec=retry_spec,
            bypass_cache=bypass_cache,
            has_materialized_parent=bool(materialized_parents),
            source_job_id=source_row.job_id if source_row is not None else None,
        )
        ids.append(node_ids[key])
        actors.append(node.actor)
        queues.append(node.queue)
        payloads.append(dumps_jsonb_str(_static_payload(node, effective_input)))
        max_attemptses.append(node.max_attempts)
        retry_kinds.append(retry_spec.policy.kind if retry_spec is not None else "transient")
        step_keys.append(key)
        deps.append(deps_pending)
        metadatas.append(_jsonb(metadata))
        scopes.append(step_idempotency_scope(new_flow_id))
        idem_keys.append(step_idempotency_key(key))
        priorities.append(resolve_priority(priority, node.priority))
        deadlines.append(node.start_to_close)
        fairness.append(str(new_flow_id))
        required_schemas.append(required_schema)
        base_s.append(curve[0])
        cap_s.append(curve[1])
        backoffs.append(curve[2])
        jitters.append(curve[3])
    return (
        ids,
        actors,
        queues,
        payloads,
        max_attemptses,
        retry_kinds,
        step_keys,
        deps,
        metadatas,
        scopes,
        idem_keys,
        priorities,
        deadlines,
        fairness,
        required_schemas,
        base_s,
        cap_s,
        backoffs,
        jitters,
    )
