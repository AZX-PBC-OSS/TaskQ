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
from typing import TYPE_CHECKING, Final, Literal, cast, get_args

from taskq._json import dumps_str
from taskq.backend._protocol import JobId, JobStatus
from taskq.workflows.targets import StepTarget, StepTargetLike

if TYPE_CHECKING:
    from taskq._io_redact import BoundedValueView
    from taskq.workflows.review import StepIOView

__all__ = [
    "STRUCTURAL_STATUS_ORDER",
    "VALUE_STATUS_ORDER",
    "ForkLink",
    "RunDiff",
    "StepDiff",
    "StepDiffOp",
    "StepDiffOpKind",
    "StepDiffView",
    "StructuralStatus",
    "ValueStatus",
    "has_truncated_value",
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
"""Structural comparison axis for one compared step in a run diff."""
type ValueStatus = Literal[
    "seeded_identical",
    "equal",
    "different",
    "unknown",
    "unavailable",
    "too_large",
]
"""Result-value comparison axis for one compared step in a run diff."""
STRUCTURAL_STATUS_ORDER: Final[tuple[StructuralStatus, ...]] = cast(
    "tuple[StructuralStatus, ...]",
    get_args(StructuralStatus.__value__),
)
VALUE_STATUS_ORDER: Final[tuple[ValueStatus, ...]] = cast(
    "tuple[ValueStatus, ...]",
    get_args(ValueStatus.__value__),
)
type StepDiffOpKind = Literal["added", "removed", "changed"]
"""The kind of one structural path operation in a bounded deep step diff."""
type ClassifiedStep = tuple[DiffRow | None, DiffRow | None, StructuralStatus, ValueStatus]
type _DiffLeaf = str | int | float | bool | None

_SIMPLE_PATH_KEY: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

#: Upstream omission reasons that leave an uninspected value behind: the
#: parent exists and succeeded, but the walk budget or parent-count limit
#: cut it before its value was hydrated. Distinct from ``not_succeeded`` /
#: ``result_expired``, where no comparable value exists on either side.
_TRUNCATING_OMISSIONS: Final[frozenset[str]] = frozenset({"budget_exceeded", "parent_limit"})


@dataclass(frozen=True, slots=True)
class ForkLink:
    """One child fork of a source run, projected without payload/result reads.

    Carries ``run_id``, ``forked_from_run_id``, ``workflow``, ``status``,
    ``created_at``, ``finished_at``, ``overridden_steps``, ``from_steps``,
    ``input_replaced``, and ``reason`` (redacted at the library boundary like
    every sibling presentation DTO), with no payload or result reads.
    """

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
    """One ``(step_key, map_index)`` entry in a run-level two-axis diff.

    Carries the step identity, optional ``a_job_id``/``b_job_id`` and
    ``a_status``/``b_status``, a ``structural_status`` on the structural axis,
    and a ``value_status`` on the value axis. Classification is symmetric
    across ``(a, b)`` and ``(b, a)``; paired status, error, route, code, and
    structural-metadata differences are never masked by fork provenance.
    """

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
    """The two-axis step diff between two workflow runs.

    ``total_steps`` is the exact number of compared steps across both runs;
    ``truncated`` is true when ``steps`` holds only the first ``max_steps``
    of them. Both default to an untruncated full-page reading so legacy
    three-argument constructions keep their meaning.
    """

    run_a: JobId
    run_b: JobId
    steps: tuple[StepDiff, ...]
    total_steps: int | None = None
    truncated: bool = False

    def __post_init__(self) -> None:
        # Derived, never stored independently: an omitted total means the
        # page is the whole diff, and truncation follows from the counts.
        total = len(self.steps) if self.total_steps is None else self.total_steps
        object.__setattr__(self, "total_steps", total)
        object.__setattr__(self, "truncated", total > len(self.steps))


@dataclass(frozen=True, slots=True)
class StepDiffOp:
    """One structural path operation in a bounded deep step diff."""

    path: str
    kind: StepDiffOpKind
    a_value: object | None = None
    b_value: object | None = None


@dataclass(frozen=True, slots=True)
class StepDiffView:
    """Both redacted step views plus their bounded path diff.

    Carries ``run_a``, ``run_b``, ``target``, both redacted views ``a`` and
    ``b``, the deterministic ``StepDiffOp`` list ``ops``, and truncation
    flags. ``truncated`` is true when the operation limit stopped the
    structural diff, the value walk budget cut one or more inspected values,
    or an upstream parent was omitted by the byte budget or parent-count limit.
    A persisted JSON ``null`` result and an absent result compare as different
    because ``has_result`` participates in the path diff.
    """

    run_a: JobId
    run_b: JobId
    target: StepTarget
    a: StepIOView | None
    b: StepIOView | None
    ops: tuple[StepDiffOp, ...] = ()
    truncated: bool = False
    ops_truncated: bool = False


@dataclass(frozen=True, slots=True)
class DiffRow:
    """One metadata-only step row snapshot used for two-axis classification.

    ``error_class``/``error_message`` carry the raw values in hand-built
    rows and md5 receipts in SQL-loaded rows (raw error text never crosses
    the wire); classification compares them for equality only.
    ``parents_hash`` is the SQL-side aggregate receipt of the parent set,
    compared alongside ``parents`` so both construction styles detect a
    parent-set change.
    """

    job_id: JobId
    step_key: str
    map_index: int | None
    status: JobStatus
    error_class: str | None = None
    error_message: str | None = None
    code_version: str | None = None
    result_size_bytes: int | None = None
    #: Whether the row's result value exists. Legacy rows can hold a real
    #: result while ``result_size_bytes`` is NULL, so presence (not the
    #: size column) decides the value is comparable.
    result_present: bool = True
    wf_result_hash: dict[str, object] | None = None
    wf_fork_seed: dict[str, object] | None = None
    wf_route: dict[str, object] | None = None
    wf_skip: dict[str, object] | None = None
    wf_exit: dict[str, object] | None = None
    wf_loop_outcome: dict[str, object] | None = None
    wf_collect_truncated: dict[str, object] | None = None
    blocking_reason: str | None = None
    parents: frozenset[tuple[str, int | None]] = frozenset()
    parents_hash: str | None = None


def _seed_mode(row: DiffRow) -> str | None:
    seed = row.wf_fork_seed
    if not isinstance(seed, dict):
        return None
    mode = seed.get("mode")
    return mode if isinstance(mode, str) else None


def _seed_source_job_id(row: DiffRow) -> str | None:
    seed = row.wf_fork_seed
    if not isinstance(seed, dict):
        return None
    source_job_id = seed.get("source_job_id")
    return source_job_id if isinstance(source_job_id, str) else None


def _copied_source_job_id(row: DiffRow) -> str | None:
    if _seed_mode(row) != "copied":
        return None
    return _seed_source_job_id(row)


def _shares_copied_value(a: DiffRow, b: DiffRow) -> bool:
    a_source = _copied_source_job_id(a)
    b_source = _copied_source_job_id(b)
    return (
        (a_source is not None and a_source == str(b.job_id))
        or (b_source is not None and b_source == str(a.job_id))
        or (a_source is not None and a_source == b_source)
    )


def _overrides_other(a: DiffRow, b: DiffRow) -> bool:
    """Whether one row is a direct override of the other's source row.

    Symmetric by construction: true from either side when the overridden
    row's ``source_job_id`` names the other row.
    """
    if _seed_mode(a) == "overridden" and _seed_source_job_id(a) == str(b.job_id):
        return True
    return _seed_mode(b) == "overridden" and _seed_source_job_id(b) == str(a.job_id)


def _result_available(row: DiffRow) -> bool:
    return row.status == "succeeded" and row.result_present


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
        row.parents_hash,
    )


def classify_step_pair(
    a: DiffRow | None,
    b: DiffRow | None,
) -> tuple[StructuralStatus, ValueStatus]:
    """Classify one step-key pair on the structural and value axes.

    Every predicate is symmetric across ``(a, b)`` and ``(b, a)`` and paired
    differences are never masked by seed provenance: a real status, error,
    route, code, or structural-metadata difference outranks any
    ``unchanged_seeded`` reading, and ``unchanged_seeded`` itself requires
    linked copy provenance. ``"overridden"`` preserves two distinct links:
    a direct override of the other side's source row (including recovering
    a failed source step), and a sibling-fork override where one side
    overrode a step the other copied, with no structural difference.
    """
    if a is None and b is None:
        raise ValueError("at least one side of a step diff pair must be present")
    if a is None:
        return "added", "unavailable"
    if b is None:
        return "removed", "unavailable"

    shared_copy = _shares_copied_value(a, b)

    if _overrides_other(a, b):
        structural: StructuralStatus = "overridden"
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
    elif shared_copy:
        structural = "unchanged_seeded"
    elif _seed_mode(a) == "overridden" or _seed_mode(b) == "overridden":
        structural = "overridden"
    else:
        structural = "unchanged"

    if not _result_available(a) or not _result_available(b):
        value: ValueStatus = "unavailable"
    elif shared_copy:
        # Linked provenance resolves the legacy no-hash case, but a current,
        # comparable source hash still wins: the source may have been
        # replayed after the fork copied its earlier value.
        comparison = _hash_comparison(a, b)
        value = "different" if comparison is False else "seeded_identical"
    else:
        comparison = _hash_comparison(a, b)
        if comparison is None:
            value = "unknown"
        elif comparison:
            value = "equal"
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


def unknown_comparison_pair(
    target: StepTarget,
    index_by_key: Mapping[tuple[str, int | None], int],
    classified: Sequence[tuple[DiffRow | None, DiffRow | None, StructuralStatus, ValueStatus]],
) -> tuple[int, DiffRow, DiffRow] | None:
    """The classified pair behind one value target a comparison could resolve.

    Shared by the caller (which resolves exact sizes for the pair's legacy
    rows before the budget is charged) and by
    :func:`plan_value_comparisons` (which charges the budget), so the two
    never disagree about eligibility.
    """
    index = index_by_key.get((target.step_key, target.map_index))
    if index is None:
        return None
    left, right, _, value = classified[index]
    if value != "unknown" or left is None or right is None:
        return None
    return index, left, right


def plan_value_comparisons(
    targets: Sequence[StepTarget],
    index_by_key: Mapping[tuple[str, int | None], int],
    classified: Sequence[tuple[DiffRow | None, DiffRow | None, StructuralStatus, ValueStatus]],
    *,
    max_value_bytes: int,
    resolved_sizes: Mapping[JobId, int] | None = None,
) -> tuple[dict[int, ValueStatus], list[tuple[int, JobId, JobId]]]:
    """Choose which ``"unknown"`` targets fit the byte budget for SQL comparison.

    ``resolved_sizes`` carries the exact sizes the caller resolved for
    legacy rows (a real result whose ``result_size_bytes`` is NULL). A side
    whose exact size cannot be established is never compared; an unknown
    size is not a free size, so the target stays ``"unknown"`` rather than
    riding the budget at zero cost. Targets whose combined bytes exceed the
    remaining budget are marked ``"too_large"``; every eligible target is
    returned for one batched comparison so the aggregate compared bytes
    never exceed ``max_value_bytes``.
    """
    sizes: Mapping[JobId, int] = {} if resolved_sizes is None else resolved_sizes
    updates: dict[int, ValueStatus] = {}
    pending: list[tuple[int, JobId, JobId]] = []
    used_bytes = 0
    for target in targets:
        pair = unknown_comparison_pair(target, index_by_key, classified)
        if pair is None:
            continue
        index, left, right = pair
        left_size = sizes.get(left.job_id, left.result_size_bytes)
        right_size = sizes.get(right.job_id, right.result_size_bytes)
        if left_size is None or right_size is None:
            continue
        cost = left_size + right_size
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


def has_truncated_value(view: StepIOView | None) -> bool:
    """Whether any inspected value on one step view was cut or left uninspected.

    Covers the step's own input, result, and capture (including persistence
    truncation on bounded collects) plus every hydrated upstream value, so a
    deep step diff can report that differences beyond the inspected prefix may
    exist. An upstream parent omitted for ``budget_exceeded`` or
    ``parent_limit`` counts as cut: its uninspected value may differ even when
    both sides omit it identically. A parent omitted for ``not_succeeded`` or
    ``result_expired`` has no value to inspect on either side, so it is not
    truncation.
    """
    if view is None:
        return False
    if view.wf_collect_truncated is not None:
        return True
    if view.input is not None and view.input.truncated:
        return True
    if view.result is not None and view.result.truncated:
        return True
    if view.capture is not None and view.capture.truncated:
        return True
    return any(
        (item.value is not None and item.value.truncated)
        or item.omitted_reason in _TRUNCATING_OMISSIONS
        for item in view.upstream
    )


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
        # Presence is part of the value contract: a persisted JSON ``null``
        # (has_result=True, result=None) and an absent result
        # (has_result=False, result=None) both project ``result: None`` but
        # are materially different rows. ``result_size_bytes`` is
        # deliberately omitted so identical JSON values on legacy (NULL
        # size) and modern rows do not emit spurious diffs.
        "has_result": view.has_result,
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


def build_step_diff_ops_detailed(
    a: StepIOView | None,
    b: StepIOView | None,
    *,
    max_diff_ops: int,
) -> tuple[tuple[StepDiffOp, ...], bool, bool]:
    """Compute a bounded path diff, returning ``(ops, ops_truncated, truncated)``."""
    if type(max_diff_ops) is not int:
        raise TypeError(f"max_diff_ops must be an int, got {type(max_diff_ops).__name__}")
    if max_diff_ops < 0:
        raise ValueError(f"max_diff_ops must be non-negative, got {max_diff_ops}")
    if a is None and b is None:
        return (), False, False

    ops: list[StepDiffOp] = []
    ops_truncated = False

    def emit(
        kind: StepDiffOpKind,
        path: str,
        a_value: object | None,
        b_value: object | None,
    ) -> None:
        nonlocal ops_truncated
        if len(ops) >= max_diff_ops:
            ops_truncated = True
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
    # Value-walk and persistence truncation are part of the same honesty
    # contract as the operation limit: identical bounded prefixes do not mean
    # the full values are equal.
    truncated = ops_truncated or has_truncated_value(a) or has_truncated_value(b)
    return tuple(ops), ops_truncated, truncated


def build_step_diff_ops(
    a: StepIOView | None,
    b: StepIOView | None,
    *,
    max_diff_ops: int,
) -> tuple[tuple[StepDiffOp, ...], bool]:
    """Compute a deterministic path diff bounded at *max_diff_ops* operations."""
    ops, _, truncated = build_step_diff_ops_detailed(a, b, max_diff_ops=max_diff_ops)
    return ops, truncated
