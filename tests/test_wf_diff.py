# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier; every value is $-bound.
"""Behavioural contract for workflow fork lineage, run diff, and step diff.

Unit cases cover every two-axis classification branch, value-target validation
and byte budgeting, fork-cursor validation, and bounded path-diff generation.
Real-PostgreSQL cases cover indexed fork lineage pages, fork-filtered run
pages, the metadata GIN plan, zero-detoast run diffs, batched in-database
legacy value resolution, and redacted bounded step diffs.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterator
from datetime import UTC, datetime
from typing import Any, cast

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import BoundedValueView, Page, WalkBudget
from taskq._ids import new_job_id
from taskq._io_redact import bounded_value_view
from taskq._json import dumps_jsonb_str
from taskq._query import InvalidQueryError
from taskq.backend._protocol import JobId
from taskq.connections import CheckoutPool
from taskq.workflows import (
    FlowRunner,
    ForkLink,
    Promise,
    RunDiff,
    RunReviewer,
    StepContext,
    StepDiff,
    StepDiffOp,
    StepDiffView,
    StepIOView,
    StepTarget,
    UpstreamInput,
    WorkflowApp,
    build,
    map_source,
    step,
)
from taskq.workflows._sql_diff import diff_sql
from taskq.workflows.diff import (
    DiffRow,
    build_step_diff_ops,
    classify_step_pair,
    parse_value_targets,
    plan_value_comparisons,
)
from tests._dispatch_explain import plan_tree
from tests._wf_fixtures import StatementRecordingPool, unique_wf_suffix

_HASH_ALGORITHM = "tors-content-hash-v1"
_CANARY_SECRET = "sk-diffcanary12345"
_CUSTOM_TOKEN = "DIFF_CUSTOM_TOKEN"

_suffix = unique_wf_suffix


def _row(
    *,
    job_id: JobId | None = None,
    step_key: str = "step",
    map_index: int | None = None,
    status: str = "succeeded",
    error_class: str | None = None,
    error_message: str | None = None,
    code_version: str | None = "code-v1",
    result_size_bytes: int | None = 10,
    result_present: bool = True,
    hash_algorithm: str = _HASH_ALGORITHM,
    hash_value: str | None = "hash-a",
    wf_fork_seed: dict[str, object] | None = None,
    wf_route: dict[str, object] | None = None,
    wf_skip: dict[str, object] | None = None,
    wf_exit: dict[str, object] | None = None,
    wf_loop_outcome: dict[str, object] | None = None,
    wf_collect_truncated: dict[str, object] | None = None,
    blocking_reason: str | None = None,
    parents: frozenset[tuple[str, int | None]] = frozenset(),
) -> DiffRow:
    return DiffRow(
        job_id=new_job_id() if job_id is None else job_id,
        step_key=step_key,
        map_index=map_index,
        status=cast("Any", status),
        error_class=error_class,
        error_message=error_message,
        code_version=code_version,
        result_size_bytes=result_size_bytes,
        result_present=result_present,
        wf_result_hash=(
            None if hash_value is None else {"algorithm": hash_algorithm, "value": hash_value}
        ),
        wf_fork_seed=wf_fork_seed,
        wf_route=wf_route,
        wf_skip=wf_skip,
        wf_exit=wf_exit,
        wf_loop_outcome=wf_loop_outcome,
        wf_collect_truncated=wf_collect_truncated,
        blocking_reason=blocking_reason,
        parents=parents,
    )


def _linked_copied_row(source: DiffRow, **overrides: object) -> DiffRow:
    """A copied seed row whose ``source_job_id`` provenance links it to *source*."""
    return _row(
        wf_fork_seed={
            "mode": "copied",
            "source_step_key": "step",
            "source_job_id": str(source.job_id),
        },
        **overrides,
    )


def _view(
    *,
    step_key: str = "step",
    status: str = "succeeded",
    input: object | None = None,
    result: object | None = None,
    capture: object | None = None,
) -> StepIOView:
    return StepIOView(
        job_id=new_job_id(),
        step_key=step_key,
        status=cast("Any", status),
        input=None if input is None else BoundedValueView(value=input, truncated=False),
        result=None if result is None else BoundedValueView(value=result, truncated=False),
        capture=None if capture is None else BoundedValueView(value=capture, truncated=False),
    )


def _reviewer_without_database() -> RunReviewer:
    return RunReviewer(cast("CheckoutPool", object()), "diff_unit")


# ── Unit: two-axis run-diff classification ──────────────────────────────


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        pytest.param(None, _row(), ("added", "unavailable"), id="added"),
        pytest.param(_row(), None, ("removed", "unavailable"), id="removed"),
        pytest.param(
            (seed_source := _row()),
            _linked_copied_row(seed_source),
            ("unchanged_seeded", "seeded_identical"),
            id="copied-seed",
        ),
        pytest.param(
            _row(),
            _row(hash_value="hash-b", wf_fork_seed={"mode": "overridden"}),
            ("overridden", "different"),
            id="overridden",
        ),
        pytest.param(
            (
                overridden_seed_source := _row(
                    wf_fork_seed={"mode": "overridden"}, hash_value="hash-b"
                )
            ),
            _linked_copied_row(overridden_seed_source, hash_value="hash-b"),
            ("unchanged_seeded", "seeded_identical"),
            id="copied-from-overridden-source",
        ),
        pytest.param(
            _row(),
            _row(status="failed"),
            ("status_changed", "unavailable"),
            id="status-changed",
        ),
        pytest.param(
            _row(),
            _row(error_class="Boom", error_message="boom"),
            ("error_changed", "equal"),
            id="error-changed",
        ),
        pytest.param(
            _row(),
            _row(wf_route={"chosen": [{"arm": "x", "target": "x.item"}]}),
            ("route_changed", "equal"),
            id="route-changed",
        ),
        pytest.param(
            _row(),
            _row(code_version="code-v2"),
            ("code_changed", "equal"),
            id="code-changed",
        ),
        pytest.param(
            _row(),
            _row(wf_skip={"cause": "predicate", "source": "step"}),
            ("metadata_changed", "equal"),
            id="metadata-changed-skip",
        ),
        pytest.param(
            _row(),
            _row(parents=frozenset({("parent", None)})),
            ("metadata_changed", "equal"),
            id="metadata-changed-parent",
        ),
        pytest.param(_row(), _row(), ("unchanged", "equal"), id="unchanged"),
    ],
)
def test_classify_step_pair_covers_every_structural_status(
    left: DiffRow | None,
    right: DiffRow | None,
    expected: tuple[str, str],
) -> None:
    assert classify_step_pair(left, right) == expected


def test_classify_step_pair_is_symmetric_and_never_masks_paired_differences() -> None:
    # 1. Swapping an overridden row and a copied row from another source must
    # produce the same structural classification and never claim unchanged_seeded.
    unrelated_source_id = str(new_job_id())
    overridden = _row(
        hash_value="hash-override",
        wf_fork_seed={"mode": "overridden", "source_job_id": unrelated_source_id},
    )
    copied_sibling = _row(
        hash_value="hash-source",
        wf_fork_seed={"mode": "copied", "source_job_id": unrelated_source_id},
    )
    forward = classify_step_pair(overridden, copied_sibling)
    swapped = classify_step_pair(copied_sibling, overridden)
    assert forward == swapped
    assert forward[0] != "unchanged_seeded"

    # 2. A copied row linked directly to its overridden source must report
    # unchanged_seeded symmetrically in both directions when nothing differs.
    copied_from_overridden = _row(
        hash_value="hash-override",
        wf_fork_seed={"mode": "copied", "source_job_id": str(overridden.job_id)},
    )
    assert classify_step_pair(overridden, copied_from_overridden) == (
        "unchanged_seeded",
        "seeded_identical",
    )
    assert classify_step_pair(copied_from_overridden, overridden) == (
        "unchanged_seeded",
        "seeded_identical",
    )

    # 3. Copied seed provenance must never mask status, error, route, code, or
    # structural metadata differences in either direction.
    base_source = _row(hash_value="hash-a")
    copied_of_base = _row(
        hash_value="hash-a",
        wf_fork_seed={"mode": "copied", "source_job_id": str(base_source.job_id)},
    )
    differing_cases = [
        (
            _row(
                job_id=base_source.job_id,
                status="failed",
                error_class="Boom",
                error_message="boom",
                result_size_bytes=None,
                hash_value=None,
            ),
            "status_changed",
        ),
        (
            _row(
                job_id=base_source.job_id,
                error_class="Boom",
                error_message="boom",
                hash_value="hash-a",
            ),
            "error_changed",
        ),
        (
            _row(
                job_id=base_source.job_id,
                wf_route={"chosen": [{"arm": "a", "target": "a.item"}]},
                hash_value="hash-a",
            ),
            "route_changed",
        ),
        (
            _row(job_id=base_source.job_id, code_version="v2", hash_value="hash-a"),
            "code_changed",
        ),
        (
            _row(
                job_id=base_source.job_id,
                wf_skip={"cause": "predicate", "source": "gate"},
                hash_value="hash-a",
            ),
            "metadata_changed",
        ),
    ]
    for mutated_source, expected_structural in differing_cases:
        assert classify_step_pair(mutated_source, copied_of_base)[0] == expected_structural
        assert classify_step_pair(copied_of_base, mutated_source)[0] == expected_structural

    # 4. Unlinked copied seeds from unrelated sources must not claim unchanged_seeded.
    unrelated_a = _row(
        hash_value="hash-a",
        wf_fork_seed={"mode": "copied", "source_job_id": str(new_job_id())},
    )
    unrelated_b = _row(
        hash_value="hash-b",
        wf_fork_seed={"mode": "copied", "source_job_id": str(new_job_id())},
    )
    assert classify_step_pair(unrelated_a, unrelated_b)[0] != "unchanged_seeded"


def test_classify_step_pair_covers_every_value_status() -> None:
    base = _row()
    assert classify_step_pair(base, _row(hash_value="hash-a")) == ("unchanged", "equal")
    assert classify_step_pair(base, _row(hash_value="hash-b")) == ("unchanged", "different")
    assert classify_step_pair(base, _row(hash_algorithm="future-algorithm")) == (
        "unchanged",
        "unknown",
    )
    legacy_left = _row(result_size_bytes=64, hash_value=None)
    legacy_right = _row(result_size_bytes=64, hash_value=None)
    assert classify_step_pair(legacy_left, legacy_right) == ("unchanged", "unknown")
    # A legacy row's real result with a NULL size column is comparable
    # (present, not sized); a succeeded row with no persisted result is not.
    null_size_left = _row(result_size_bytes=None, hash_value=None)
    null_size_right = _row(result_size_bytes=None, hash_value=None)
    assert classify_step_pair(null_size_left, null_size_right) == ("unchanged", "unknown")
    assert classify_step_pair(
        base, _row(result_size_bytes=None, hash_value=None, result_present=False)
    ) == ("unchanged", "unavailable")
    copied_left = _row(result_size_bytes=None, hash_value=None)
    copied_right = _linked_copied_row(copied_left, result_size_bytes=None, hash_value=None)
    assert classify_step_pair(copied_left, copied_right) == ("unchanged_seeded", "seeded_identical")


def test_copied_seeds_from_unrelated_sources_do_not_claim_identical_values() -> None:
    left = _row(
        hash_value="hash-a",
        wf_fork_seed={"mode": "copied", "source_job_id": str(new_job_id())},
    )
    right = _row(
        hash_value="hash-b",
        wf_fork_seed={"mode": "copied", "source_job_id": str(new_job_id())},
    )

    assert classify_step_pair(left, right) == ("unchanged", "different")


def test_direct_copied_seed_proves_identity_for_a_legacy_source() -> None:
    source = _row(hash_value=None)
    copied = _row(
        wf_fork_seed={"mode": "copied", "source_job_id": str(source.job_id)},
    )

    assert classify_step_pair(source, copied) == ("unchanged_seeded", "seeded_identical")


def test_copied_seed_does_not_hide_a_changed_current_source_hash() -> None:
    source = _row(hash_value="hash-after-source-replay")
    copied = _row(
        hash_value="hash-at-fork-time",
        wf_fork_seed={"mode": "copied", "source_job_id": str(source.job_id)},
    )

    assert classify_step_pair(source, copied) == ("unchanged_seeded", "different")


def test_plan_value_comparisons_marks_too_large_and_batches_eligible_targets() -> None:
    left_a = _row(step_key="a", result_size_bytes=6, hash_value=None)
    right_a = _row(step_key="a", result_size_bytes=6, hash_value=None)
    left_b = _row(step_key="b", result_size_bytes=4, hash_value=None)
    right_b = _row(step_key="b", result_size_bytes=4, hash_value=None)
    classified: list[tuple[DiffRow | None, DiffRow | None, Any, Any]] = [
        (left_a, right_a, "unchanged", "unknown"),
        (left_b, right_b, "unchanged", "unknown"),
    ]
    targets = (StepTarget("a"), StepTarget("b"))
    index_by_key = {("a", None): 0, ("b", None): 1}

    updates, pending = plan_value_comparisons(
        targets,
        index_by_key,
        classified,
        max_value_bytes=10,
    )
    assert updates == {0: "too_large"}
    assert pending == [(1, left_b.job_id, right_b.job_id)]

    left_small = _row(step_key="a", result_size_bytes=2, hash_value=None)
    right_small = _row(step_key="a", result_size_bytes=2, hash_value=None)
    updates_aggregate, pending_aggregate = plan_value_comparisons(
        targets,
        index_by_key,
        [
            (left_small, right_small, "unchanged", "unknown"),
            (left_a, right_a, "unchanged", "unknown"),
        ],
        max_value_bytes=5,
    )
    assert updates_aggregate == {1: "too_large"}
    assert pending_aggregate == [(0, left_small.job_id, right_small.job_id)]

    updates_known, pending_known = plan_value_comparisons(
        (StepTarget("a"),),
        {("a", None): 0},
        [(left_a, right_a, "unchanged", "equal")],
        max_value_bytes=0,
    )
    assert updates_known == {}
    assert pending_known == []

    # Legacy rows (a real result, a NULL size column) never ride the budget
    # at zero cost: unresolved sizes leave the target "unknown", and
    # resolved sizes are charged exactly.
    legacy_left = _row(step_key="c", result_size_bytes=None, hash_value=None)
    legacy_right = _row(step_key="c", result_size_bytes=None, hash_value=None)
    legacy_classified: list[tuple[DiffRow | None, DiffRow | None, Any, Any]] = [
        (legacy_left, legacy_right, "unchanged", "unknown")
    ]
    updates_unresolved, pending_unresolved = plan_value_comparisons(
        (StepTarget("c"),),
        {("c", None): 0},
        legacy_classified,
        max_value_bytes=1_000_000,
    )
    assert updates_unresolved == {}
    assert pending_unresolved == []
    resolved = {legacy_left.job_id: 4, legacy_right.job_id: 4}
    updates_charged, pending_charged = plan_value_comparisons(
        (StepTarget("c"),),
        {("c", None): 0},
        legacy_classified,
        max_value_bytes=8,
        resolved_sizes=resolved,
    )
    assert updates_charged == {}
    assert pending_charged == [(0, legacy_left.job_id, legacy_right.job_id)]
    updates_over_cap, pending_over_cap = plan_value_comparisons(
        (StepTarget("c"),),
        {("c", None): 0},
        legacy_classified,
        max_value_bytes=7,
        resolved_sizes=resolved,
    )
    assert updates_over_cap == {0: "too_large"}
    assert pending_over_cap == []


# ── Unit: value_targets and cursor validation ───────────────────────────


def test_value_target_limit_rejects_before_iterating_collection() -> None:
    class OversizedTargets(Collection[StepTarget]):
        def __len__(self) -> int:
            return 17

        def __iter__(self) -> Iterator[StepTarget]:
            raise AssertionError("an oversized collection must not be iterated")

        def __contains__(self, value: object) -> bool:
            return False

    with pytest.raises(ValueError, match="at most 16 targets"):
        parse_value_targets(OversizedTargets())


@pytest.mark.parametrize(
    ("value_targets", "max_value_bytes", "expected_exc", "match"),
    [
        pytest.param(
            [f"step-{index}" for index in range(17)],
            1024,
            ValueError,
            "at most 16 targets",
            id="too-many-targets",
        ),
        pytest.param(["step"] * 17, 1024, ValueError, "at most 16 targets", id="dedupe-not-17"),
        pytest.param([""], 1024, ValueError, "non-empty", id="empty-target"),
        pytest.param(["__flow__"], 1024, ValueError, "__flow__", id="root-target"),
        pytest.param(["bad/key"], 1024, ValueError, "forbidden", id="forbidden-char"),
        pytest.param([("step", -1)], 1024, ValueError, "non-negative", id="negative-index"),
        pytest.param(
            [StepTarget("loop", iteration=1)],
            1024,
            ValueError,
            "loop iteration",
            id="iteration-target",
        ),
        pytest.param(["step"], -1, ValueError, "non-negative", id="negative-bytes"),
        pytest.param(["step"], True, TypeError, "max_value_bytes", id="bool-bytes"),
    ],
)
async def test_diff_runs_validates_value_targets_before_reading(
    value_targets: object,
    max_value_bytes: int,
    expected_exc: type[Exception],
    match: str,
) -> None:
    reviewer = _reviewer_without_database()
    run_id = new_job_id()
    with pytest.raises(expected_exc, match=match):
        await reviewer.diff_runs(
            run_id,
            run_id,
            value_targets=cast("Any", value_targets),
            max_value_bytes=max_value_bytes,
        )


async def test_list_forks_validates_cursor_before_reading() -> None:
    reviewer = _reviewer_without_database()
    run_id = new_job_id()
    with pytest.raises(InvalidQueryError, match="fork cursor"):
        await reviewer.list_forks(run_id, cursor="not-a-cursor")
    with pytest.raises(InvalidQueryError, match="fork cursor"):
        await reviewer.list_forks(run_id, cursor="2026-01-01T00:00:00+00:00|not-a-uuid")
    with pytest.raises(InvalidQueryError, match="fork cursor"):
        await reviewer.list_forks(run_id, cursor=f"2026-01-01T00:00:00|{run_id}")
    with pytest.raises(TypeError, match="cursor"):
        await reviewer.list_forks(run_id, cursor=cast("Any", 123))


@pytest.mark.parametrize(
    "overflow_timestamp",
    ["0001-01-01T00:00:00+05:30", "9999-12-31T23:59:59-05:00"],
    ids=["utc-underflow", "utc-overflow"],
)
async def test_list_forks_rejects_cursor_offset_overflowing_utc(
    overflow_timestamp: str,
) -> None:
    """A fork cursor whose UTC normalization overflows is refused before any
    database read instead of failing in asyncpg's timestamptz encoder."""
    reviewer = _reviewer_without_database()
    run_id = new_job_id()
    with pytest.raises(InvalidQueryError, match="fork cursor"):
        await reviewer.list_forks(run_id, cursor=f"{overflow_timestamp}|{run_id}")


# ── Unit: bounded structural path diff ──────────────────────────────────


def test_build_step_diff_ops_is_deterministic_and_bounded() -> None:
    left = _view(
        input={"a": 1, "b": {"x": [1, 2]}, "gone": "removed"},
        result={"ok": True, "note": "same"},
    )
    right = _view(
        input={"a": 2, "b": {"x": [1, 3], "y": "new"}},
        result={"ok": True, "note": "same"},
    )
    ops, truncated = build_step_diff_ops(left, right, max_diff_ops=256)
    assert truncated is False
    by_path = {(op.path, op.kind): (op.a_value, op.b_value) for op in ops}
    assert by_path == {
        ("$.input.a", "changed"): (1, 2),
        ("$.input.gone", "removed"): ("removed", None),
        ("$.input.b.x[1]", "changed"): (2, 3),
        ("$.input.b.y", "added"): (None, "new"),
    }
    assert not any("result" in op.path for op in ops)
    repeated, repeated_truncated = build_step_diff_ops(left, right, max_diff_ops=256)
    assert repeated == ops
    assert repeated_truncated is False

    exact, exact_truncated = build_step_diff_ops(left, right, max_diff_ops=len(ops))
    assert len(exact) == len(ops)
    assert exact_truncated is False
    capped, capped_truncated = build_step_diff_ops(left, right, max_diff_ops=2)
    assert len(capped) == 2
    assert capped_truncated is True
    zero, zero_truncated = build_step_diff_ops(left, right, max_diff_ops=0)
    assert zero == ()
    assert zero_truncated is True
    equal_ops, equal_truncated = build_step_diff_ops(left, left, max_diff_ops=0)
    assert equal_ops == ()
    assert equal_truncated is False

    added, added_truncated = build_step_diff_ops(None, right, max_diff_ops=1)
    assert [(op.path, op.kind) for op in added] == [("$", "added")]
    assert added_truncated is False
    removed, removed_truncated = build_step_diff_ops(left, None, max_diff_ops=1)
    assert [(op.path, op.kind) for op in removed] == [("$", "removed")]
    assert removed_truncated is False


def test_build_step_diff_ops_propagates_value_walk_truncation() -> None:
    prefix = "a" * 9_000
    left_result = bounded_value_view(prefix + "X", budget=WalkBudget())
    right_result = bounded_value_view(prefix + "Y", budget=WalkBudget())
    assert left_result.truncated is True
    assert right_result.truncated is True
    assert left_result.value == right_result.value

    left = StepIOView(
        job_id=new_job_id(),
        step_key="step",
        status="succeeded",
        result=left_result,
    )
    right = StepIOView(
        job_id=new_job_id(),
        step_key="step",
        status="succeeded",
        result=right_result,
    )
    ops, truncated = build_step_diff_ops(left, right, max_diff_ops=256)
    assert ops == ()
    assert truncated is True


def test_has_truncated_value_and_detailed_diff_cover_collect_truncation_and_op_limit() -> None:
    from typing import get_args

    from taskq.workflows.diff import (
        STRUCTURAL_STATUS_ORDER,
        VALUE_STATUS_ORDER,
        StructuralStatus,
        ValueStatus,
        build_step_diff_ops_detailed,
        has_truncated_value,
    )

    assert set(STRUCTURAL_STATUS_ORDER) == set(get_args(StructuralStatus.__value__))
    assert set(VALUE_STATUS_ORDER) == set(get_args(ValueStatus.__value__))

    collect_cut = StepIOView(
        job_id=new_job_id(),
        step_key="fan.join",
        status="succeeded",
        wf_collect_truncated={"count": 3},
        result=BoundedValueView(value=["a", "b"], truncated=False),
    )
    assert has_truncated_value(collect_cut) is True

    # Value truncation with zero differing ops sets truncated=True while
    # keeping ops_truncated=False so callers can distinguish the two caps.
    ops, ops_truncated, truncated = build_step_diff_ops_detailed(
        collect_cut, collect_cut, max_diff_ops=256
    )
    assert ops == ()
    assert ops_truncated is False
    assert truncated is True

    # When both value truncation and max_diff_ops fire, both flags are true.
    other_cut = StepIOView(
        job_id=new_job_id(),
        step_key="fan.join",
        status="succeeded",
        wf_collect_truncated={"count": 3},
        result=BoundedValueView(value=["x", "y", "z"], truncated=False),
    )
    limited_ops, limited_ops_truncated, limited_truncated = build_step_diff_ops_detailed(
        collect_cut, other_cut, max_diff_ops=1
    )
    assert len(limited_ops) == 1
    assert limited_ops_truncated is True
    assert limited_truncated is True


def test_build_step_diff_ops_treats_upstream_budget_and_limit_omissions_as_truncated() -> None:
    for omitted_reason in ("budget_exceeded", "parent_limit"):
        parent_a = UpstreamInput(
            parent_id=new_job_id(),
            step_key="upstream",
            status="succeeded",
            result_size_bytes=600_000,
            value=None,
            omitted_reason=omitted_reason,
        )
        parent_b = UpstreamInput(
            parent_id=new_job_id(),
            step_key="upstream",
            status="succeeded",
            result_size_bytes=600_000,
            value=None,
            omitted_reason=omitted_reason,
        )
        left = StepIOView(
            job_id=new_job_id(),
            step_key="tail",
            status="succeeded",
            upstream=(parent_a,),
        )
        right = StepIOView(
            job_id=new_job_id(),
            step_key="tail",
            status="succeeded",
            upstream=(parent_b,),
        )
        ops, truncated = build_step_diff_ops(left, right, max_diff_ops=256)
        assert ops == ()
        assert truncated is True, f"omitted_reason={omitted_reason!r} must mark diff truncated"

    non_truncated_left = StepIOView(
        job_id=new_job_id(),
        step_key="tail",
        status="succeeded",
        upstream=(
            UpstreamInput(
                parent_id=new_job_id(),
                step_key="upstream",
                status="failed",
                value=None,
                omitted_reason="not_succeeded",
            ),
        ),
    )
    non_truncated_right = StepIOView(
        job_id=new_job_id(),
        step_key="tail",
        status="succeeded",
        upstream=(
            UpstreamInput(
                parent_id=new_job_id(),
                step_key="upstream",
                status="failed",
                value=None,
                omitted_reason="not_succeeded",
            ),
        ),
    )
    ops, truncated = build_step_diff_ops(non_truncated_left, non_truncated_right, max_diff_ops=256)
    assert ops == ()
    assert truncated is False


def test_build_step_diff_ops_distinguishes_json_null_result_from_absent_result() -> None:
    persisted_null = StepIOView(
        job_id=new_job_id(),
        step_key="step",
        status="succeeded",
        has_result=True,
        result=BoundedValueView(value=None, truncated=False, redacted=False),
    )
    absent_result = StepIOView(
        job_id=new_job_id(),
        step_key="step",
        status="succeeded",
        has_result=False,
        result=None,
    )
    ops, truncated = build_step_diff_ops(persisted_null, absent_result, max_diff_ops=256)
    assert truncated is False
    assert ops, "persisted JSON null must differ from an absent result in deep step diff"


# ── Integration workflow bodies and helpers ─────────────────────────────


class DiffEntry(BaseModel):
    doc_id: str = "doc-1"
    factor: int = 2


class DiffReport(BaseModel):
    n: int
    note: str


class RedactReport(BaseModel):
    doc_id: str
    note: str


async def _diff_base(ctx: StepContext, entry: DiffEntry) -> DiffReport:
    return DiffReport(n=entry.factor, note=f"{entry.doc_id}:base")


async def _diff_branch(ctx: StepContext, report: DiffReport) -> DiffReport:
    return DiffReport(n=report.n + 1, note=f"branch:{report.note}")


async def _diff_tail(ctx: StepContext, report: DiffReport) -> DiffReport:
    return DiffReport(n=report.n * 2, note=f"tail:{report.note}")


async def _diff_fail(ctx: StepContext, report: DiffReport) -> DiffReport:
    raise RuntimeError("diff source step failed")


async def _diff_map_source(ctx: StepContext, entry: DiffEntry) -> list[DiffEntry]:
    return [DiffEntry(doc_id="shared", factor=entry.factor)]


async def _diff_map_item(ctx: StepContext, entry: DiffEntry) -> DiffReport:
    return DiffReport(n=entry.factor, note=entry.doc_id)


async def _diff_map_total(ctx: StepContext, reports: list[DiffReport]) -> DiffReport:
    return DiffReport(
        n=sum(report.n for report in reports),
        note="+".join(report.note for report in reports),
    )


async def _redact_body(ctx: StepContext) -> RedactReport:
    raw = ctx.input
    payload = cast("dict[str, object]", raw) if isinstance(raw, dict) else {}
    doc_id = str(payload.get("doc_id", ""))
    secret = str(payload.get("secret", ""))
    return RedactReport(doc_id=doc_id, note=f"{_CUSTOM_TOKEN}:{doc_id}:{secret}")


def _mask_custom(text: str) -> str:
    return text.replace(_CUSTOM_TOKEN, "[custom]")


def _pipeline_workflow(
    name: str | None = None,
    *,
    entry: DiffEntry | None = None,
) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_diff_pipeline_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[DiffReport]:
        base = step(_diff_base, entry or DiffEntry(), key="base")
        branch = step(_diff_branch, base, key="branch")
        return build(step(_diff_tail, branch, key="tail"))

    app.get(workflow_name)
    return app, workflow_name


def _map_workflow() -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = f"wf_diff_map_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[DiffReport]:
        source = step(_diff_map_source, DiffEntry(factor=2), key="media")
        mapped = map_source(source, _diff_map_item)
        return build(step(_diff_map_total, mapped, key="done"))

    app.get(workflow_name)
    return app, workflow_name


def _failing_workflow() -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = f"wf_diff_failing_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[DiffReport]:
        base = step(_diff_base, DiffEntry(), key="base")
        return build(step(_diff_fail, base, key="fail", max_attempts=1))

    app.get(workflow_name)
    return app, workflow_name


def _redact_workflow() -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = f"wf_diff_redact_{_suffix()}"

    @app.workflow(workflow_name, redact=_mask_custom)
    def _flow() -> Promise[RedactReport]:
        return build(step(_redact_body, key="report"))

    app.get(workflow_name)
    return app, workflow_name


async def _run_terminal(
    app: WorkflowApp,
    name: str,
    pool: asyncpg.Pool,
    schema: str,
    *,
    flow_input: object = None,
) -> JobId:
    runner = FlowRunner(app.get(name), pool, schema)
    claim = await runner.create_flow(input=flow_input)
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    return claim.flow_id


def _steps_by_key(diff: RunDiff) -> dict[str, StepDiff]:
    return {item.step_key: item for item in diff.steps}


# ── Integration: fork lineage listing ───────────────────────────────────


@pytest.mark.integration
async def test_list_forks_and_fork_filtered_runs_paginate_real_forks(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _pipeline_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_terminal(app, name, wf_pool, wf_schema)

    first = await runner.fork_run(
        source_id,
        overrides={"branch": DiffReport(n=3, note="branch:doc-1:base")},
        reason="operator retry",
    )
    second = await runner.fork_run(source_id, from_steps={"branch"})
    third = await runner.fork_run(
        source_id,
        input=DiffEntry(doc_id="doc-2", factor=4),
    )
    assert first.claim.created and second.claim.created and third.claim.created
    assert await runner.drive(first.claim.flow_id) == "terminal"

    early = datetime(2026, 1, 1, 0, 0, 1, tzinfo=UTC)
    tied = datetime(2026, 1, 1, 0, 0, 2, tzinfo=UTC)
    for fork_id, created_at in (
        (first.claim.flow_id, early),
        (second.claim.flow_id, tied),
        (third.claim.flow_id, tied),
    ):
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET created_at = $2 WHERE id = $1',
            fork_id,
            created_at,
        )
    ordered = sorted(
        (
            (first.claim.flow_id, early),
            (second.claim.flow_id, tied),
            (third.claim.flow_id, tied),
        ),
        key=lambda item: (item[1], item[0].int),
        reverse=True,
    )
    expected_order = [item[0] for item in ordered]

    reviewer = RunReviewer(wf_pool, wf_schema)
    page_one = await reviewer.list_forks(source_id, limit=2)
    assert isinstance(page_one, Page)
    assert [item.run_id for item in page_one.items] == expected_order[:2]
    assert page_one.next_cursor is not None
    page_two = await reviewer.list_forks(source_id, cursor=page_one.next_cursor, limit=2)
    assert [item.run_id for item in page_two.items] == expected_order[2:]
    assert page_two.next_cursor is None

    all_forks = {
        **{item.run_id: item for item in page_one.items},
        **{item.run_id: item for item in page_two.items},
    }
    first_link = all_forks[first.claim.flow_id]
    assert isinstance(first_link, ForkLink)
    assert first_link.forked_from_run_id == source_id
    assert first_link.workflow == name
    assert first_link.status == "succeeded"
    assert first_link.finished_at is not None
    assert first_link.overridden_steps == ("branch",)
    assert first_link.from_steps == ()
    assert first_link.input_replaced is False
    assert first_link.reason == "operator retry"
    second_link = all_forks[second.claim.flow_id]
    assert second_link.overridden_steps == ()
    assert second_link.from_steps == ("branch",)
    assert second_link.input_replaced is False
    assert second_link.reason is None
    third_link = all_forks[third.claim.flow_id]
    assert third_link.input_replaced is True

    expected_summary_order = sorted(
        [first.claim.flow_id, second.claim.flow_id, third.claim.flow_id],
        key=lambda run_id: run_id.int,
        reverse=True,
    )
    runs_one = await reviewer.list_runs(forked_from_run_id=source_id, limit=2)
    assert [item.run_id for item in runs_one.items] == expected_summary_order[:2]
    assert all(item.forked_from_run_id == source_id for item in runs_one.items)
    assert runs_one.next_cursor is not None
    runs_two = await reviewer.list_runs(
        forked_from_run_id=source_id,
        cursor=runs_one.next_cursor,
        limit=2,
    )
    assert [item.run_id for item in runs_two.items] == expected_summary_order[2:]
    assert all(item.forked_from_run_id == source_id for item in runs_two.items)
    assert runs_two.next_cursor is None

    combined = await reviewer.list_runs(
        workflow=name,
        forked_from_run_id=source_id,
        limit=10,
    )
    assert [item.run_id for item in combined.items] == expected_summary_order
    succeeded = await reviewer.list_runs(
        forked_from_run_id=source_id,
        status="succeeded",
        limit=10,
    )
    assert [item.run_id for item in succeeded.items] == [first.claim.flow_id]
    fork_review = await reviewer.get_run(first.claim.flow_id)
    assert fork_review is not None
    assert fork_review.forked_from_run_id == source_id
    source_review = await reviewer.get_run(source_id)
    assert source_review is not None
    assert source_review.forked_from_run_id is None


@pytest.mark.integration
async def test_list_forks_redacts_the_operator_reason_at_the_library_boundary(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _pipeline_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_terminal(app, name, wf_pool, wf_schema)

    forked = await runner.fork_run(
        source_id,
        overrides={"branch": DiffReport(n=3, note="branch:doc-1:base")},
        reason=f"retry after rotating {_CANARY_SECRET}",
    )
    assert forked.claim.created

    # Direct RunReviewer callers see the same redaction the HTTP surface
    # serves: an operator reason can carry credential-shaped text, and the
    # library boundary never hands it back verbatim.
    reviewer = RunReviewer(wf_pool, wf_schema)
    page = await reviewer.list_forks(source_id, limit=10)
    link = next(item for item in page.items if item.run_id == forked.claim.flow_id)
    assert isinstance(link, ForkLink)
    assert link.reason is not None
    assert _CANARY_SECRET not in link.reason


@pytest.mark.integration
async def test_list_forks_uses_metadata_gin_index_without_jobs_scan(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    source_id = new_job_id()
    other_source_id = new_job_id()
    await wf_conn.execute(
        f"""\
WITH seq AS (
    SELECT gs, uuidv7() AS id FROM generate_series(1, 5000) AS gs
)
INSERT INTO "{wf_schema}".jobs (
    id, actor, queue, payload, max_attempts, retry_kind, status, priority,
    created_at, scheduled_at, schedule_to_close, step_key, metadata,
    idempotency_scope, idempotency_key
)
SELECT id,
       'flow', 'default', '{{}}'::jsonb, 3, 'transient',
       'pending'::"{wf_schema}".job_status, 0,
       now() - (gs || ' seconds')::interval, now(), now() + interval '1 hour',
       '__flow__',
       jsonb_build_object(
           'flow_id', id::text,
           'workflow', 'wf_many_forks',
           'wf_fork', jsonb_build_object(
               'forked_from_run_id',
               CASE WHEN gs <= 30 THEN $1::text ELSE $2::text END
           )
       ),
       'workflow-run', 'flow:' || id::text
FROM seq""",
        str(source_id),
        str(other_source_id),
    )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')

    reviewer = RunReviewer(wf_pool, wf_schema)
    page = await reviewer.list_forks(source_id, limit=10)
    assert len(page.items) == 10
    assert page.next_cursor is not None
    next_page = await reviewer.list_forks(source_id, cursor=page.next_cursor, limit=10)
    assert len(next_page.items) == 10

    sql = diff_sql(wf_schema)
    containment = dumps_jsonb_str({"wf_fork": {"forked_from_run_id": str(source_id)}})
    checks = (
        ("forks_page", sql.forks_page, (containment, 11)),
        (
            "forks_page_after",
            sql.forks_page_after,
            (containment, page.items[-1].created_at, page.items[-1].run_id, 11),
        ),
    )
    for name, statement, args in checks:
        async with wf_conn.transaction():
            await wf_conn.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
            record = await wf_conn.fetchrow(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statement}", *args
            )
        assert record is not None, f"{name}: EXPLAIN returned no row"
        raw = record[0]
        entry = raw[0] if isinstance(raw, list) else json.loads(raw)[0]
        nodes = list(plan_tree(entry["Plan"]))
        assert any(
            node.get("Node Type") == "Bitmap Index Scan"
            and node.get("Index Name") == "jobs_metadata_gin_idx"
            for node in nodes
        ), (
            f"{name} did not use jobs_metadata_gin_idx: "
            f"{[(node.get('Node Type'), node.get('Index Name'), node.get('Relation Name'), node.get('Filter')) for node in nodes]}"
        )
        sequential_scans = [
            node
            for node in nodes
            if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs"
        ]
        assert not sequential_scans, (
            f"{name} performed a sequential scan on jobs: {json.dumps(nodes, default=str)[:1200]}"
        )


# ── Integration: zero-detoast run diff and legacy value resolution ──────


@pytest.mark.integration
async def test_diff_runs_classifies_real_fork_without_reading_results(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _pipeline_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_terminal(app, name, wf_pool, wf_schema)
    fork_same = await runner.fork_run(
        source_id,
        overrides={"branch": DiffReport(n=3, note="branch:doc-1:base")},
    )
    fork_different = await runner.fork_run(
        source_id,
        overrides={"branch": DiffReport(n=13, note="branch:doc-1:base")},
    )
    assert await runner.drive(fork_same.claim.flow_id) == "terminal"
    assert await runner.drive(fork_different.claim.flow_id) == "terminal"

    recording_pool = StatementRecordingPool(wf_pool)
    reviewer = RunReviewer(recording_pool, wf_schema)
    same_diff = await reviewer.diff_runs(source_id, fork_same.claim.flow_id, value_targets=())
    assert isinstance(same_diff, RunDiff)
    assert same_diff.run_a == source_id
    assert same_diff.run_b == fork_same.claim.flow_id
    same_steps = _steps_by_key(same_diff)
    assert same_steps["base"].structural_status == "unchanged_seeded"
    assert same_steps["base"].value_status == "seeded_identical"
    assert same_steps["branch"].structural_status == "overridden"
    assert same_steps["branch"].value_status == "equal"
    assert same_steps["tail"].structural_status == "unchanged"
    assert same_steps["tail"].value_status == "equal"

    different_diff = await reviewer.diff_runs(source_id, fork_different.claim.flow_id)
    different_steps = _steps_by_key(different_diff)
    assert different_steps["base"].structural_status == "unchanged_seeded"
    assert different_steps["branch"].structural_status == "overridden"
    assert different_steps["branch"].value_status == "different"
    assert different_steps["tail"].value_status == "different"

    query_statements = [
        sql
        for sql, _args in recording_pool.statements
        if "from " in sql.lower() and "set_config" not in sql.lower()
    ]
    assert query_statements
    for statement in query_statements:
        prepared = await wf_conn.prepare(statement)
        projected = {attribute.name for attribute in prepared.get_attributes()}
        assert {"payload", "result"}.isdisjoint(projected), (
            f"default diff_runs projected payload/result columns: {projected}"
        )
    assert not any("a.result = b.result" in statement for statement in query_statements), (
        "default diff_runs must not detoast results through the optional comparison"
    )


@pytest.mark.integration
async def test_diff_runs_distinguishes_copied_values_from_unrelated_forks(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app_a, name = _pipeline_workflow(entry=DiffEntry(doc_id="doc-a", factor=2))
    app_b, _ = _pipeline_workflow(name, entry=DiffEntry(doc_id="doc-b", factor=3))
    source_a = await _run_terminal(app_a, name, wf_pool, wf_schema)
    source_b = await _run_terminal(app_b, name, wf_pool, wf_schema)
    runner_a = FlowRunner(app_a.get(name), wf_pool, wf_schema)
    runner_b = FlowRunner(app_b.get(name), wf_pool, wf_schema)
    fork_a = await runner_a.fork_run(source_a, from_steps={"branch"})
    fork_b = await runner_b.fork_run(source_b, from_steps={"branch"})

    diff = await RunReviewer(wf_pool, wf_schema).diff_runs(
        fork_a.claim.flow_id,
        fork_b.claim.flow_id,
    )

    base = _steps_by_key(diff)["base"]
    # The two copied seeds come from unrelated source runs: no linked
    # provenance, so the pair is plain "unchanged" (never "unchanged_seeded").
    assert base.structural_status == "unchanged"
    assert base.value_status == "different"


@pytest.mark.integration
async def test_diff_runs_resolves_legacy_values_in_one_batched_query(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _pipeline_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_terminal(app, name, wf_pool, wf_schema)
    fork_same = await runner.fork_run(
        source_id,
        overrides={"branch": DiffReport(n=3, note="branch:doc-1:base")},
    )
    fork_different = await runner.fork_run(
        source_id,
        overrides={"branch": DiffReport(n=13, note="branch:doc-1:base")},
    )
    assert await runner.drive(fork_same.claim.flow_id) == "terminal"
    assert await runner.drive(fork_different.claim.flow_id) == "terminal"

    for run_id in (source_id, fork_same.claim.flow_id, fork_different.claim.flow_id):
        await wf_conn.execute(
            f"UPDATE \"{wf_schema}\".jobs SET metadata = metadata - 'wf_result_hash' "
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key IN ('branch', 'tail')",
            run_id,
        )

    recording_pool = StatementRecordingPool(wf_pool)
    reviewer = RunReviewer(recording_pool, wf_schema)
    unresolved = await reviewer.diff_runs(source_id, fork_same.claim.flow_id)
    unresolved_steps = _steps_by_key(unresolved)
    assert unresolved_steps["branch"].value_status == "unknown"
    assert unresolved_steps["tail"].value_status == "unknown"

    resolved_equal = await reviewer.diff_runs(
        source_id,
        fork_same.claim.flow_id,
        value_targets=["branch", "tail"],
    )
    equal_steps = _steps_by_key(resolved_equal)
    assert equal_steps["branch"].value_status == "equal"
    assert equal_steps["tail"].value_status == "equal"
    compare_queries = [
        sql
        for sql, _args in recording_pool.statements
        if "unnest(" in sql and "a.result = b.result" in sql
    ]
    assert len(compare_queries) == 1, "value resolution must run one batched comparison"
    prepared_comparison = await wf_conn.prepare(compare_queries[0])
    assert {attribute.name for attribute in prepared_comparison.get_attributes()} == {
        "ord",
        "available",
        "equal",
    }

    resolved_different = await reviewer.diff_runs(
        source_id,
        fork_different.claim.flow_id,
        value_targets=["tail"],
    )
    assert _steps_by_key(resolved_different)["tail"].value_status == "different"

    too_large = await reviewer.diff_runs(
        source_id,
        fork_same.claim.flow_id,
        value_targets=["tail"],
        max_value_bytes=1,
    )
    assert _steps_by_key(too_large)["tail"].value_status == "too_large"


@pytest.mark.integration
async def test_diff_runs_resolves_null_size_legacy_results_within_the_value_budget(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _pipeline_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_terminal(app, name, wf_pool, wf_schema)
    fork_same = await runner.fork_run(
        source_id,
        overrides={"branch": DiffReport(n=3, note="branch:doc-1:base")},
    )
    assert await runner.drive(fork_same.claim.flow_id) == "terminal"

    # A pre-size-column legacy row: a real result with no wf_result_hash and
    # no result_size_bytes. The result's presence, not the size column,
    # decides the value is comparable.
    for run_id in (source_id, fork_same.claim.flow_id):
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs '
            "SET metadata = metadata - 'wf_result_hash', result_size_bytes = NULL "
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'branch'",
            run_id,
        )

    reviewer = RunReviewer(wf_pool, wf_schema)
    unresolved = await reviewer.diff_runs(source_id, fork_same.claim.flow_id)
    assert _steps_by_key(unresolved)["branch"].value_status == "unknown"

    resolved = await reviewer.diff_runs(
        source_id,
        fork_same.claim.flow_id,
        value_targets=["branch"],
    )
    assert _steps_by_key(resolved)["branch"].value_status == "equal"

    # The legacy pair's exact sizes are resolved before charging the budget,
    # so a small cap refuses the comparison instead of letting a NULL size
    # ride at zero cost.
    too_large = await reviewer.diff_runs(
        source_id,
        fork_same.claim.flow_id,
        value_targets=["branch"],
        max_value_bytes=1,
    )
    assert _steps_by_key(too_large)["branch"].value_status == "too_large"


@pytest.mark.integration
async def test_diff_runs_addresses_map_children_and_their_legacy_values(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _map_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_terminal(app, name, wf_pool, wf_schema)
    fork = await runner.fork_run(
        source_id,
        overrides={
            "media": [
                DiffEntry(doc_id="shared", factor=2),
                DiffEntry(doc_id="added", factor=3),
            ]
        },
    )
    assert await runner.drive(fork.claim.flow_id) == "terminal"
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET metadata = metadata - 'wf_result_hash' "
        "WHERE (metadata->>'flow_id')::uuid = ANY($1::uuid[]) AND step_key = 'media.item'",
        [source_id, fork.claim.flow_id],
    )
    reviewer = RunReviewer(wf_pool, wf_schema)

    unresolved = await reviewer.diff_runs(source_id, fork.claim.flow_id)

    children = {
        (item.step_key, item.map_index): item
        for item in unresolved.steps
        if item.step_key == "media.item"
    }
    assert children[("media.item", 0)].structural_status == "unchanged"
    assert children[("media.item", 0)].value_status == "unknown"
    assert children[("media.item", 1)].structural_status == "added"
    assert children[("media.item", 1)].value_status == "unavailable"

    resolved = await reviewer.diff_runs(
        source_id,
        fork.claim.flow_id,
        value_targets=[("media.item", 0)],
    )
    resolved_children = {
        (item.step_key, item.map_index): item
        for item in resolved.steps
        if item.step_key == "media.item"
    }
    assert resolved_children[("media.item", 0)].value_status == "equal"
    assert resolved_children[("media.item", 1)].value_status == "unavailable"


@pytest.mark.integration
async def test_diff_runs_keeps_unavailable_when_source_step_has_no_result(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _failing_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    fork = await runner.fork_run(
        claim.flow_id,
        overrides={"fail": DiffReport(n=1, note="recovered")},
    )
    assert await runner.drive(fork.claim.flow_id) == "terminal"

    reviewer = RunReviewer(wf_pool, wf_schema)
    diff = await reviewer.diff_runs(
        claim.flow_id,
        fork.claim.flow_id,
        value_targets=["fail"],
    )
    fail_step = _steps_by_key(diff)["fail"]
    assert fail_step.structural_status == "overridden"
    assert fail_step.value_status == "unavailable"


# ── Integration: redacted bounded step diff ─────────────────────────────


@pytest.mark.integration
async def test_diff_step_redacts_builtin_and_workflow_hook_and_bounds_ops(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _redact_workflow()
    run_a = await _run_terminal(
        app,
        name,
        wf_pool,
        wf_schema,
        flow_input={"doc_id": f"doc-a-{'a' * 1000}", "secret": _CANARY_SECRET},
    )
    run_b = await _run_terminal(
        app,
        name,
        wf_pool,
        wf_schema,
        flow_input={"doc_id": f"doc-b-{'b' * 1000}", "secret": _CANARY_SECRET},
    )
    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)
    view = await reviewer.diff_step(run_a, run_b, "report")
    assert isinstance(view, StepDiffView)
    assert isinstance(view.a, StepIOView)
    assert isinstance(view.b, StepIOView)
    assert view.target == StepTarget("report")
    assert view.ops
    assert all(isinstance(op, StepDiffOp) for op in view.ops)
    assert any(op.path.startswith("$.input") for op in view.ops)
    assert any(op.path.startswith("$.result") for op in view.ops)
    assert view.truncated is False
    serialized = json.dumps(
        {
            "a": view.a.result.value if view.a.result is not None else None,
            "b": view.b.result.value if view.b.result is not None else None,
            "ops": [{"path": op.path, "a": op.a_value, "b": op.b_value} for op in view.ops],
        },
        default=str,
    )
    assert _CANARY_SECRET not in serialized
    assert _CUSTOM_TOKEN not in serialized
    assert "[custom]" in serialized

    bounded = await reviewer.diff_step(
        run_a,
        run_b,
        "report",
        budget=WalkBudget(max_chars=200),
        max_diff_ops=1,
    )
    assert len(bounded.ops) == 1
    assert bounded.truncated is True
    assert bounded.a is not None and bounded.a.input is not None
    assert bounded.a.input.truncated is True
    assert bounded.b is not None and bounded.b.result is not None
    assert bounded.b.result.truncated is True
    bounded_serialized = json.dumps(
        [{"a": op.a_value, "b": op.b_value} for op in bounded.ops],
        default=str,
    )
    assert _CANARY_SECRET not in bounded_serialized
    assert _CUSTOM_TOKEN not in bounded_serialized
