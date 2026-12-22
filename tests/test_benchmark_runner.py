"""Behavioural tests for the benchmark runner's baseline save gate.

``benchmarks/run_bench.py --save-baseline`` is the only writer of the
canonical regression-gate reference, so its validation gate is real
behaviour, not plumbing: a missing commit identity, a dirty tree, a partial
``--only`` run, a bench whose variant stopped being output-identical, or an
A-side sample spread too wide to compare medians against must each refuse
the save with a named reason, writing no baseline file, while a clean full run writes
both the canonical baseline and its versioned copy.

Baseline validation and write cases drive the runner's decision seams on
synthetic result documents; the Git metadata case uses real temporary
repositories. No benchmark executes, so nothing here asserts on wall-clock
timings.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import benchmarks.run_bench as run_bench
import pytest
from benchmarks.run_bench import (
    BENCH_GROUP_NAMES,
    baseline_rejection_reasons,
    compare,
    git_metadata,
    save_baseline,
    validate_baseline_doc,
)


def _doc(**overrides: Any) -> dict[str, Any]:
    """A clean, full, low-spread synthetic result document."""
    doc: dict[str, Any] = {
        "schema": 1,
        "timestamp": "2026-12-22T00:00:00+00:00",
        "git_sha": "0123456789abcdef0123456789abcdef01234567",
        "git_dirty": False,
        "python_version": "3.14.0",
        "platform": "test-platform",
        "cpu_brand": "test-cpu",
        "results": [
            {
                "name": "bench_a",
                "a_ns": 1000.0,
                "b_ns": 900.0,
                "speedup": 1.11,
                "correct": True,
                "a_spread": 0.05,
                "note": "",
            },
            {
                "name": "bench_b",
                "a_ns": 2000.0,
                "b_ns": 1800.0,
                "speedup": 1.11,
                "correct": True,
                "a_spread": 0.10,
                "note": "",
            },
        ],
        "stall_probes": [],
    }
    doc.update(overrides)
    return doc


def _row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "name": "bench_extra",
        "a_ns": 1500.0,
        "b_ns": 1400.0,
        "speedup": 1.07,
        "correct": True,
        "a_spread": 0.04,
        "note": "",
    }
    row.update(overrides)
    return row


def test_a_clean_full_run_is_baseline_material() -> None:
    """A clean, correct, low-spread document raises no refusal reasons."""
    assert validate_baseline_doc(_doc()) == []
    assert baseline_rejection_reasons(_doc(), "") == []
    assert baseline_rejection_reasons(_doc(), ",".join(BENCH_GROUP_NAMES)) == []


def test_a_dirty_tree_is_refused() -> None:
    """The baseline records the sha it measures, so a dirty tree cannot save."""
    reasons = validate_baseline_doc(_doc(git_dirty=True))
    assert len(reasons) == 1
    assert "dirty" in reasons[0]


def test_a_missing_cleanliness_marker_is_refused() -> None:
    """A document that never recorded tree cleanliness cannot certify the baseline."""
    doc = _doc()
    del doc["git_dirty"]
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "dirty" in reasons[0]
    assert "cleanliness" in reasons[0]


def test_a_run_without_a_commit_sha_is_refused() -> None:
    """A source archive has no commit identity to attribute the baseline to."""
    reasons = validate_baseline_doc(_doc(git_sha=""))
    assert len(reasons) == 1
    assert "sha" in reasons[0]
    assert "git" in reasons[0].lower()


def _git(repo: Path, *args: str) -> str:
    env = os.environ.copy()
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS"):
        env.pop(name, None)
    completed = subprocess.run(  # noqa: S603  # Why: fixed Git argv against a test-owned temporary repository.
        ["git", "-C", str(repo), *args],  # noqa: S607  # Why: the benchmark's own Git executable is the tool under test.
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
        env=env,
    )
    return completed.stdout.strip()


def _init_git_repo(repo: Path) -> str:
    """Create one committed temporary repository and return its HEAD sha."""
    repo.mkdir()
    _git(repo, "init", "--quiet")
    _git(repo, "config", "user.email", "benchmarks@example.invalid")
    _git(repo, "config", "user.name", "Benchmark Fixture")
    (repo / "tracked.txt").write_text(repo.name, encoding="utf-8")
    _git(repo, "add", "tracked.txt")
    _git(repo, "commit", "--quiet", "-m", "fixture")
    return _git(repo, "rev-parse", "HEAD")


def test_git_metadata_describes_the_benchmark_checkout_not_the_callers_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invoking the script from another repo must not borrow that repo's sha."""
    benchmark_repo = tmp_path / "benchmark-checkout"
    caller_repo = tmp_path / "caller-checkout"
    for repo in (benchmark_repo, caller_repo):
        _init_git_repo(repo)
    expected_sha = _git(benchmark_repo, "rev-parse", "HEAD")
    monkeypatch.setattr("benchmarks.run_bench._BENCH_DIR", benchmark_repo)
    monkeypatch.chdir(caller_repo)

    sha, dirty = git_metadata()

    assert sha == expected_sha
    assert dirty is False


def test_git_metadata_detects_uncommitted_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Uncommitted content makes the measured checkout dirty."""
    repo = tmp_path / "dirty-checkout"
    expected_sha = _init_git_repo(repo)
    (repo / "tracked.txt").write_text("changed after commit", encoding="utf-8")
    monkeypatch.setattr("benchmarks.run_bench._BENCH_DIR", repo)

    sha, dirty = git_metadata()

    assert sha == expected_sha
    assert dirty is True


def test_git_metadata_treats_a_failed_status_check_as_dirty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A readable HEAD cannot prove cleanliness when Git status fails."""
    repo = tmp_path / "unreadable-index-checkout"
    expected_sha = _init_git_repo(repo)
    (repo / ".git" / "index").write_bytes(b"bad-index")
    monkeypatch.setattr("benchmarks.run_bench._BENCH_DIR", repo)

    sha, dirty = git_metadata()

    assert sha == expected_sha
    assert dirty is True


def test_a_run_with_no_results_is_refused() -> None:
    """An empty result list is not a baseline: the gate would compare nothing."""
    reasons = validate_baseline_doc(_doc(results=[]))
    assert len(reasons) == 1
    assert "no results" in reasons[0]


def test_an_incorrect_bench_is_refused_and_named() -> None:
    """A variant that stopped being output-identical never becomes the reference."""
    doc = _doc(results=[_row(name="bench_a", correct=False), _row(name="bench_b")])
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "bench_a" in reasons[0]
    assert "correct" in reasons[0]


@pytest.mark.parametrize(
    "spread",
    [None, "12%", {"ratio": 12}, True],
    ids=["missing", "string", "object", "bool"],
)
def test_a_row_without_a_numeric_spread_is_refused_and_named(spread: Any) -> None:
    """The spread bound only works when every row carries the number."""
    doc = _doc(results=[_row(name="bench_a", a_spread=spread), _row(name="bench_b")])
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "bench_a" in reasons[0]
    assert "a_spread" in reasons[0]


def test_a_wide_a_side_spread_is_refused_with_the_bound_named() -> None:
    """Medians this unstable cannot serve as the gate's comparison reference."""
    doc = _doc(results=[_row(name="bench_a", a_spread=2.35), _row(name="bench_b")])
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "bench_a" in reasons[0]
    assert "235%" in reasons[0]
    assert "50%" in reasons[0]


@pytest.mark.parametrize(
    "spread",
    [float("nan"), float("inf"), float("-inf")],
    ids=["nan", "positive-infinity", "negative-infinity"],
)
def test_a_non_finite_a_side_spread_is_refused_and_named(spread: float) -> None:
    """A non-finite spread must not slip past the numeric bound."""
    doc = _doc(results=[_row(name="bench_a", a_spread=spread), _row(name="bench_b")])
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 1
    assert "bench_a" in reasons[0]
    assert "a_spread" in reasons[0]
    assert "finite" in reasons[0]


def test_every_offending_row_is_reported_not_just_the_first() -> None:
    """One refusal reason per defect: the operator sees the whole repair list."""
    doc = _doc(
        git_dirty=True,
        results=[
            _row(name="bench_a", correct=False),
            _row(name="bench_b", a_spread=None),
            _row(name="bench_c", a_spread=0.9),
        ],
    )
    reasons = validate_baseline_doc(doc)
    assert len(reasons) == 4
    assert any("dirty" in reason for reason in reasons)
    assert any("bench_a" in reason for reason in reasons)
    assert any("bench_b" in reason for reason in reasons)
    assert any("bench_c" in reason for reason in reasons)


def test_a_partial_only_run_is_refused_even_when_the_doc_is_clean() -> None:
    """A subset run would silently drop benches out of the gate's coverage."""
    reasons = baseline_rejection_reasons(_doc(), "di,jsonb")
    assert len(reasons) == 1
    assert "--only di,jsonb" in reasons[0]
    assert "subset" in reasons[0]


def test_save_refusal_writes_no_baseline_and_names_the_reasons(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refused save exits 2, writes neither baseline file, and says why."""
    doc = _doc(git_dirty=True)

    exit_code = save_baseline(doc, "", results_dir=tmp_path, announce=True)

    assert exit_code == 2
    stderr = capsys.readouterr().err
    assert "refusing to save the canonical baseline" in stderr
    assert "dirty" in stderr
    assert not (tmp_path / "baseline.json").exists()
    assert not list(tmp_path.glob("baseline-*.json"))


def test_save_acceptance_writes_the_canonical_and_versioned_copies(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A clean full run saves both baseline files with the run's content."""
    doc = _doc()

    exit_code = save_baseline(doc, "", results_dir=tmp_path, announce=True)

    assert exit_code == 0
    canonical = tmp_path / "baseline.json"
    assert canonical.is_file()
    versioned = list(tmp_path.glob("baseline-py*-0123456.json"))
    assert len(versioned) == 1, "the versioned copy is named after the run's sha"
    for path in [canonical, *versioned]:
        assert json.loads(path.read_text(encoding="utf-8")) == doc
    assert "baseline.json" in capsys.readouterr().out


@pytest.mark.parametrize(
    (
        "current_rows",
        "baseline_rows",
        "expected_verdict",
        "expected_failed",
        "expected_baseline_ns",
        "expected_current_ns",
    ),
    [
        pytest.param(
            [_row(name="bench_a", a_ns=1000.0, correct=False)],
            [],
            "MISMATCH",
            True,
            None,
            1000.0,
            id="incorrect-new",
        ),
        pytest.param(
            [_row(name="bench_a", a_ns=1000.0, correct=True)],
            [],
            "NEW",
            False,
            None,
            1000.0,
            id="correct-new",
        ),
        pytest.param(
            [_row(name="bench_a", a_ns=1000.0, correct=False)],
            [_row(name="bench_a", a_ns=900.0, correct=True)],
            "MISMATCH",
            True,
            900.0,
            1000.0,
            id="incorrect-current-match",
        ),
        pytest.param(
            [_row(name="bench_a", a_ns=1000.0, correct=True)],
            [_row(name="bench_a", a_ns=900.0, correct=False)],
            "MISMATCH",
            True,
            900.0,
            1000.0,
            id="incorrect-baseline-match",
        ),
        pytest.param(
            [_row(name="bench_a", a_ns=1500.0, correct=True)],
            [_row(name="bench_a", a_ns=1000.0, correct=True)],
            "REGRESSION",
            True,
            1000.0,
            1500.0,
            id="regression",
        ),
        pytest.param(
            [_row(name="bench_a", a_ns=500.0, correct=True)],
            [_row(name="bench_a", a_ns=1000.0, correct=True)],
            "IMPROVED",
            False,
            1000.0,
            500.0,
            id="improved",
        ),
        pytest.param(
            [_row(name="bench_a", a_ns=1050.0, correct=True)],
            [_row(name="bench_a", a_ns=1000.0, correct=True)],
            "OK",
            False,
            1000.0,
            1050.0,
            id="steady",
        ),
        pytest.param(
            [_row(name="bench_a", a_ns=150.0, correct=True)],
            [_row(name="bench_a", a_ns=100.0, correct=True)],
            "OK",
            False,
            100.0,
            150.0,
            id="ratio-over-threshold-but-small-absolute-delta",
        ),
        pytest.param(
            [],
            [_row(name="bench_a", a_ns=1000.0, correct=True)],
            "MISSING",
            False,
            1000.0,
            None,
            id="missing",
        ),
    ],
)
def test_compare_verdict_table(
    current_rows: list[dict[str, Any]],
    baseline_rows: list[dict[str, Any]],
    expected_verdict: str,
    expected_failed: bool,
    expected_baseline_ns: float | None,
    expected_current_ns: float | None,
) -> None:
    """Compare verdicts fail closed on correctness mismatches and keep the ratio paths."""
    rows, failed = compare(
        _doc(results=current_rows),
        _doc(results=baseline_rows),
        threshold=1.2,
        min_abs_delta_ns=100.0,
    )

    assert failed is expected_failed
    assert len(rows) == 1
    row = rows[0]
    assert row["verdict"] == expected_verdict
    assert row["baseline_ns"] == expected_baseline_ns
    assert row["current_ns"] == expected_current_ns
    if expected_verdict in {"REGRESSION", "IMPROVED", "OK"}:
        assert row["delta_pct"] is not None
    else:
        assert row["delta_pct"] is None


def _stub_bench_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    results: list[dict[str, Any]],
) -> None:
    """Stub bench collection and history writing for one main() call."""
    doc = _doc(results=results)
    history_path = tmp_path / "run-history.json"

    def _fake_collect(_only: str, _stall: bool) -> dict[str, Any]:
        return doc

    def _fake_write_history(_doc: dict[str, Any]) -> Path:
        return history_path

    monkeypatch.setattr(run_bench, "collect", _fake_collect)
    monkeypatch.setattr(run_bench, "write_history", _fake_write_history)


@pytest.mark.parametrize(
    ("current_row", "expected_exit", "expected_verdict"),
    [
        pytest.param(_row(name="new_bench", correct=False), 1, "MISMATCH", id="incorrect-new"),
        pytest.param(_row(name="new_bench", correct=True), 0, "NEW", id="correct-new"),
    ],
)
def test_check_exit_code_for_new_row_correctness(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    current_row: dict[str, Any],
    expected_exit: int,
    expected_verdict: str,
) -> None:
    """A NEW row passes --check only when its current correctness result is true."""
    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(json.dumps(_doc(results=[])), encoding="utf-8")
    _stub_bench_run(tmp_path, monkeypatch, [current_row])
    monkeypatch.setattr(sys, "argv", ["run_bench.py", "--check", str(baseline_path)])

    exit_code = run_bench.main()

    assert exit_code == expected_exit
    assert expected_verdict in capsys.readouterr().out


def test_check_missing_baseline_returns_two(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A missing baseline file still exits 2 with a named error."""
    _stub_bench_run(tmp_path, monkeypatch, [_row(name="bench_a")])
    missing_path = tmp_path / "missing-baseline.json"
    monkeypatch.setattr(sys, "argv", ["run_bench.py", "--check", str(missing_path), "--json"])

    exit_code = run_bench.main()

    assert exit_code == 2
    assert "baseline not found" in capsys.readouterr().err


@pytest.mark.parametrize(
    "contents",
    ["{not-json", json.dumps({"results": "not-a-list"})],
    ids=["invalid-json", "wrong-shape"],
)
def test_check_unusable_baseline_returns_two(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    contents: str,
) -> None:
    """A corrupt or wrong-shaped baseline exits 2 rather than masquerading as a verdict."""
    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(contents, encoding="utf-8")
    _stub_bench_run(tmp_path, monkeypatch, [_row(name="bench_a")])
    monkeypatch.setattr(sys, "argv", ["run_bench.py", "--check", str(baseline_path), "--json"])

    exit_code = run_bench.main()

    assert exit_code == 2
    assert "baseline unusable" in capsys.readouterr().err


def test_check_unreadable_baseline_returns_two(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An unreadable baseline exits 2 with the unusable-baseline context."""
    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(json.dumps(_doc(results=[])), encoding="utf-8")
    _stub_bench_run(tmp_path, monkeypatch, [_row(name="bench_a")])
    original_read_text = Path.read_text

    def _deny_baseline_read(
        self: Path, encoding: str | None = None, errors: str | None = None
    ) -> str:
        if self == baseline_path:
            raise PermissionError("denied")
        return original_read_text(self, encoding=encoding, errors=errors)

    monkeypatch.setattr(Path, "read_text", _deny_baseline_read)
    monkeypatch.setattr(sys, "argv", ["run_bench.py", "--check", str(baseline_path), "--json"])

    exit_code = run_bench.main()

    assert exit_code == 2
    stderr = capsys.readouterr().err
    assert "baseline unusable" in stderr
    assert "denied" in stderr
