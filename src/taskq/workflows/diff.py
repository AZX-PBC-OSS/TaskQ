"""Fork lineage and run-diff value types plus pure classification helpers.

The run-diff surface compares two workflow runs on two independent axes:
``structural_status`` describes how the step rows differ in status, error,
route, code version, structural metadata, or parent edges, while
``value_status`` describes whether their result values are known equal,
different, unavailable, or only resolvable inside PostgreSQL. Deep step diffs
compare the redacted presentation views and emit a bounded, deterministic list
of path operations.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Final, Literal, cast

from taskq._json import dumps_str
from taskq.backend._protocol import JobId, JobStatus
from taskq.workflows.targets import StepTarget, StepTargetLike

if TYPE_CHECKING:
    from taskq._io_redact import BoundedValueView
    from taskq.workflows.review import StepIOView

__all__ = [
    "ForkLink",
    "RunDiff",
    "StepDiff",
    "StepDiffOp",
    "StepDiffOpKind",
    "StepDiffView",
    "StructuralStatus",
    "ValueStatus",
]

type StructuralStatus = Literal[
    "added",
    "removed",
    "unchanged_seeded",
    "overridden",
    "status_changed",
    "error_changed",
    "route_changed",
    "code_changed",
    "metadata_changed",
    "unchanged",
]
type ValueStatus = Literal[
    "seeded_identical",
    "equal",
    "different",
    "unknown",
    "unavailable",
    "too_large",
]
type StepDiffOpKind = Literal["added", "removed", "changed"]
type ClassifiedStep = tuple[DiffRow | None, DiffRow | None, StructuralStatus, ValueStatus]
type _DiffLeaf = str | int | float | bool | None

_SIMPLE_PATH_KEY: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True, slots=True)
class ForkLink:
    """One child fork of a source run, projected without payload/result reads."""

    run_id: JobId
    forked_from_run_id: JobId
    workflow: str | None
    status: JobStatus
    created_at: datetime
    finished_at: datetime | None
    overridden_steps: tuple[str, ...] = ()
    from_steps: tuple[str, ...] = ()
    input_replaced: bool = False
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class StepDiff:
    """One ``(step_key, map_index)`` entry in a run-level two-axis diff."""

    step_key: str
    map_index: int | None
    structural_status: StructuralStatus
    value_status: ValueStatus
    a_job_id: JobId | None = None
    b_job_id: JobId | None = None
    a_status: JobStatus | None = None
    b_status: JobStatus | None = None


@dataclass(frozen=True, slots=True)
class RunDiff:
    """The two-axis step diff between two workflow runs."""

    run_a: JobId
    run_b: JobId
    steps: tuple[StepDiff, ...]


@dataclass(frozen=True, slots=True)
class StepDiffOp:
    """One structural path operation in a bounded deep step diff."""

    path: str
    kind: StepDiffOpKind
    a_value: object | None = None
    b_value: object | None = None


@dataclass(frozen=True, slots=True)
class StepDiffView:
    """Both redacted step views plus their bounded path diff."""

    run_a: JobId
    run_b: JobId
    target: StepTarget
    a: StepIOView | None
    b: StepIOView | None
    ops: tuple[StepDiffOp, ...] = ()
    truncated: bool = False


@dataclass(frozen=True, slots=True)
class DiffRow:
    """One metadata-only step row snapshot used for two-axis classification."""

    job_id: JobId
    step_key: str
    map_index: int | None
    status: JobStatus
    error_class: str | None = None
    error_message: str | None = None
    code_version: str | None = None
    result_size_bytes: int | None = None
    wf_result_hash: dict[str, object] | None = None
    wf_fork_seed: dict[str, object] | None = None
    wf_route: dict[str, object] | None = None
    wf_skip: dict[str, object] | None = None
    wf_exit: dict[str, object] | None = None
    wf_loop_outcome: dict[str, object] | None = None
    wf_collect_truncated: dict[str, object] | None = None
    blocking_reason: str | None = None
    parents: frozenset[tuple[str, int | None]] = frozenset()


def _seed_mode(row: DiffRow) -> str | None:
    seed = row.wf_fork_seed
    if not isinstance(seed, dict):
        return None
    mode = seed.get("mode")
    return mode if isinstance(mode, str) else None


def _copied_source_job_id(row: DiffRow) -> str | None:
    if _seed_mode(row) != "copied" or row.wf_fork_seed is None:
        return None
    source_job_id = row.wf_fork_seed.get("source_job_id")
    return source_job_id if isinstance(source_job_id, str) else None


def _shares_copied_value(a: DiffRow, b: DiffRow) -> bool:
    a_source = _copied_source_job_id(a)
    b_source = _copied_source_job_id(b)
    return (
        (a_source is not None and a_source == str(b.job_id))
        or (b_source is not None and b_source == str(a.job_id))
        or (a_source is not None and a_source == b_source)
    )


def _result_available(row: DiffRow) -> bool:
    return row.status == "succeeded" and row.result_size_bytes is not None


def _hash_comparison(a: DiffRow, b: DiffRow) -> bool | None:
    """Compare two result-hash receipts, only when both carry the same algorithm."""
    left = a.wf_result_hash
    right = b.wf_result_hash
    if not isinstance(left, dict) or not isinstance(right, dict):
        return None
    left_algorithm = left.get("algorithm")
    right_algorithm = right.get("algorithm")
    left_value = left.get("value")
    right_value = right.get("value")
    if (
        not isinstance(left_algorithm, str)
        or not isinstance(right_algorithm, str)
        or not isinstance(left_value, str)
        or not isinstance(right_value, str)
        or left_algorithm != right_algorithm
    ):
        return None
    return left_value == right_value


def _structural_metadata(row: DiffRow) -> tuple[object, ...]:
    return (
        row.blocking_reason,
        row.wf_skip,
        row.wf_exit,
        row.wf_loop_outcome,
        row.wf_collect_truncated,
        row.parents,
    )


def classify_step_pair(
    a: DiffRow | None,
    b: DiffRow | None,
) -> tuple[StructuralStatus, ValueStatus]:
    """Classify one step-key pair on the structural and value axes."""
    if a is None and b is None:
        raise ValueError("at least one side of a step diff pair must be present")
    if a is None:
        return "added", "unavailable"
    if b is None:
        return "removed", "unavailable"

    a_mode = _seed_mode(a)
    b_mode = _seed_mode(b)
    seed_mode = b_mode if b_mode in ("copied", "overridden") else a_mode
    copied_seed = seed_mode == "copied"
    overridden_seed = seed_mode == "overridden"

    if overridden_seed:
        structural: StructuralStatus = "overridden"
    elif copied_seed:
        structural = "unchanged_seeded"
    elif a.status != b.status:
        structural = "status_changed"
    elif (a.error_class, a.error_message) != (b.error_class, b.error_message):
        structural = "error_changed"
    elif a.wf_route != b.wf_route:
        structural = "route_changed"
    elif a.code_version != b.code_version:
        structural = "code_changed"
    elif _structural_metadata(a) != _structural_metadata(b):
        structural = "metadata_changed"
    else:
        structural = "unchanged"

    if not _result_available(a) or not _result_available(b):
        value: ValueStatus = "unavailable"
    elif copied_seed and _shares_copied_value(a, b):
        # Provenance fills the legacy no-hash case, but a current, comparable
        # source hash still wins: the source may have been replayed after the
        # fork copied its earlier value.
        comparison = _hash_comparison(a, b)
        value = "different" if comparison is False else "seeded_identical"
    else:
        comparison = _hash_comparison(a, b)
        if comparison is None:
            value = "unknown"
        elif comparison:
            value = "seeded_identical" if copied_seed else "equal"
        else:
            value = "different"

    return structural, value


def parse_value_targets(raw: object) -> tuple[StepTarget, ...]:
    """Validate and de-duplicate the bounded ``value_targets`` request."""
    if isinstance(raw, str | StepTarget):
        raise TypeError("value_targets must be a collection of step targets")
    if not isinstance(raw, Collection):
        raise TypeError("value_targets must be a collection of step targets")
    candidates = cast("Collection[object]", raw)
    if len(candidates) > 16:
        raise ValueError("value_targets accepts at most 16 targets")
    parsed: list[StepTarget] = []
    seen: set[tuple[str, int | None]] = set()
    for candidate in candidates:
        target = StepTarget.parse(cast("StepTargetLike", candidate))
        if target.iteration is not None:
            raise ValueError("value_targets cannot name a loop iteration")
        key = (target.step_key, target.map_index)
        if key in seen:
            continue
        seen.add(key)
        parsed.append(target)
    if isinstance(raw, set | frozenset):
        parsed.sort(
            key=lambda target: (
                target.step_key,
                target.map_index is not None,
                target.map_index or 0,
            )
        )
    return tuple(parsed)


def plan_value_comparisons(
    targets: Sequence[StepTarget],
    index_by_key: Mapping[tuple[str, int | None], int],
    classified: Sequence[tuple[DiffRow | None, DiffRow | None, StructuralStatus, ValueStatus]],
    *,
    max_value_bytes: int,
) -> tuple[dict[int, ValueStatus], list[tuple[int, JobId, JobId]]]:
    """Choose which ``"unknown"`` targets fit the byte budget for SQL comparison.

    Targets whose combined ``result_size_bytes`` exceed the remaining budget are
    marked ``"too_large"``; every eligible target is returned for one batched
    comparison so the aggregate compared bytes never exceed ``max_value_bytes``.
    """
    updates: dict[int, ValueStatus] = {}
    pending: list[tuple[int, JobId, JobId]] = []
    used_bytes = 0
    for target in targets:
        index = index_by_key.get((target.step_key, target.map_index))
        if index is None:
            continue
        left, right, _, value = classified[index]
        if value != "unknown" or left is None or right is None:
            continue
        cost = (left.result_size_bytes or 0) + (right.result_size_bytes or 0)
        if cost > max_value_bytes - used_bytes:
            updates[index] = "too_large"
            continue
        used_bytes += cost
        pending.append((index, left.job_id, right.job_id))
    return updates, pending


class _DiffLimitReachedError(Exception):
    """Internal control flow: the path diff reached ``max_diff_ops``."""


def _child_path(path: str, key: object) -> str:
    if isinstance(key, str) and _SIMPLE_PATH_KEY.match(key):
        return f"{path}.{key}"
    return f"{path}[{dumps_str(key if isinstance(key, str) else str(key))}]"


def _diff_node(
    path: str,
    a: object,
    b: object,
    emit: Callable[[StepDiffOpKind, str, object | None, object | None], None],
) -> None:
    if isinstance(a, dict) and isinstance(b, dict):
        left = cast("dict[object, object]", a)
        right = cast("dict[object, object]", b)
        for key in sorted(left.keys() | right.keys(), key=str):
            child = _child_path(path, key)
            if key not in left:
                emit("added", child, None, right[key])
            elif key not in right:
                emit("removed", child, left[key], None)
            else:
                _diff_node(child, left[key], right[key], emit)
        return
    if isinstance(a, list | tuple) and isinstance(b, list | tuple):
        left_seq = cast("list[object] | tuple[object, ...]", a)
        right_seq = cast("list[object] | tuple[object, ...]", b)
        shared = min(len(left_seq), len(right_seq))
        for index in range(shared):
            _diff_node(f"{path}[{index}]", left_seq[index], right_seq[index], emit)
        for index in range(shared, len(right_seq)):
            emit("added", f"{path}[{index}]", None, right_seq[index])
        for index in range(shared, len(left_seq)):
            emit("removed", f"{path}[{index}]", left_seq[index], None)
        return
    leaf_a = cast("_DiffLeaf", a)
    leaf_b = cast("_DiffLeaf", b)
    if type(leaf_a) is not type(leaf_b) or leaf_a != leaf_b:
        emit("changed", path, leaf_a, leaf_b)


def _bounded_value(view: BoundedValueView | None) -> object | None:
    return None if view is None else view.value


def _diff_document(view: StepIOView) -> dict[str, object]:
    return {
        "status": view.status,
        "error_class": view.error_class,
        "error_message": view.error_message,
        "blocking_reason": view.blocking_reason,
        "wf_route": view.wf_route,
        "wf_skip": view.wf_skip,
        "wf_exit": view.wf_exit,
        "wf_loop_outcome": view.wf_loop_outcome,
        "wf_collect_truncated": view.wf_collect_truncated,
        "input": _bounded_value(view.input),
        "result": _bounded_value(view.result),
        "capture": _bounded_value(view.capture),
        "capture_attempt": view.capture_attempt,
        "capture_status": view.capture_status,
        "capture_suppressed": view.capture_suppressed,
        "capture_pruned": view.capture_pruned,
        "upstream": [
            {
                "step_key": item.step_key,
                "map_index": item.map_index,
                "status": item.status,
                "omitted_reason": item.omitted_reason,
                "value": _bounded_value(item.value),
            }
            for item in view.upstream
        ],
    }


def build_step_diff_ops(
    a: StepIOView | None,
    b: StepIOView | None,
    *,
    max_diff_ops: int,
) -> tuple[tuple[StepDiffOp, ...], bool]:
    """Compute a deterministic path diff bounded at *max_diff_ops* operations."""
    if type(max_diff_ops) is not int:
        raise TypeError(f"max_diff_ops must be an int, got {type(max_diff_ops).__name__}")
    if max_diff_ops < 0:
        raise ValueError(f"max_diff_ops must be non-negative, got {max_diff_ops}")
    if a is None and b is None:
        return (), False

    ops: list[StepDiffOp] = []
    truncated = False

    def emit(
        kind: StepDiffOpKind,
        path: str,
        a_value: object | None,
        b_value: object | None,
    ) -> None:
        nonlocal truncated
        if len(ops) >= max_diff_ops:
            truncated = True
            raise _DiffLimitReachedError
        ops.append(StepDiffOp(path=path, kind=kind, a_value=a_value, b_value=b_value))

    try:
        if a is None:
            assert b is not None
            emit("added", "$", None, _diff_document(b))
        elif b is None:
            emit("removed", "$", _diff_document(a), None)
        else:
            _diff_node("$", _diff_document(a), _diff_document(b), emit)
    except _DiffLimitReachedError:
        pass
    return tuple(ops), truncated
