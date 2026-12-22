"""Contract tests for the type-probe gate's manifest pins, version checks, and checker parsing.

The gate reads its checker pins from ``[dependency-groups].typeprobe``,
verifies both pinned checkers once at startup with a bounded timeout, and
parses ``pyright --outputjson`` and ``ty check --output-format sarif``. These
tests drive those parsing seams against fixtures and double the subprocess
boundary to prove abnormal exits, timeouts, and malformed output fail closed
with stderr attached.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest


def test_manifest_pin_parsing_reads_exact_checker_versions() -> None:
    from tests.typeprobe import _gate

    manifest = '[dependency-groups]\ntypeprobe = ["pyright==9.9.9", "ty==8.8.8"]\n'

    assert _gate._parse_typeprobe_pins(manifest) == (  # pyright: ignore[reportPrivateUsage]  # Why: the gate's parser is the contract under test.
        "9.9.9",
        "8.8.8",
    )


@pytest.mark.parametrize(
    ("manifest", "message"),
    [
        ('[project]\nname = "fixture"\n', r"no \[dependency-groups\] table"),
        ('[dependency-groups]\nother = ["pytest==9.0"]\n', r"no \[dependency-groups\]\.typeprobe"),
        ('[dependency-groups]\ntypeprobe = ["pyright==9.9.9"]\n', "missing exact pins for: ty"),
        ('[dependency-groups]\ntypeprobe = ["ty==8.8.8"]\n', "missing exact pins for: pyright"),
        (
            '[dependency-groups]\ntypeprobe = ["pyright>=9.9.9", "ty==8.8.8"]\n',
            "not an exact == pin",
        ),
        (
            '[dependency-groups]\ntypeprobe = ["pyright==9.9.9", "ty==8.8.8", "ty==8.8.9"]\n',
            "pins ty more than once",
        ),
        ('[dependency-groups\ntypeprobe = ["pyright==9.9.9"]\n', "not valid TOML"),
        (
            '[dependency-groups]\ntypeprobe = [{include-group = "dev"}, "pyright==9.9.9", "ty==8.8.8"]\n',
            "typeprobe entry must be a string",
        ),
    ],
    ids=[
        "missing-table",
        "missing-group",
        "missing-ty",
        "missing-pyright",
        "ranged-pin",
        "duplicate-pin",
        "invalid-toml",
        "include-group-entry",
    ],
)
def test_manifest_pin_parsing_fails_closed(manifest: str, message: str) -> None:
    from tests.typeprobe import _gate

    with pytest.raises(ValueError, match=message):
        _gate._parse_typeprobe_pins(manifest)  # pyright: ignore[reportPrivateUsage]  # Why: the gate's parser is the contract under test.


def test_sarif_parsing_keeps_only_error_results_at_their_one_based_start_line() -> None:
    from tests.typeprobe import _gate

    document = {
        "version": "2.1.0",
        "runs": [
            {
                "results": [
                    {
                        "level": "error",
                        "ruleId": "invalid-return-type",
                        "locations": [
                            {"physicalLocation": {"region": {"startLine": 12, "endLine": 12}}}
                        ],
                    },
                    {
                        "level": "warning",
                        "ruleId": "unused-ignore",
                        "locations": [{"physicalLocation": {"region": {"startLine": 7}}}],
                    },
                    {
                        "level": "error",
                        "ruleId": "second-rule",
                        "locations": [{"physicalLocation": {"region": {"startLine": 12}}}],
                    },
                    {
                        "level": "note",
                        "ruleId": "note-rule",
                        "locations": [{"physicalLocation": {"region": {"startLine": 3}}}],
                    },
                ]
            }
        ],
    }

    errors = _gate._parse_ty_sarif(  # pyright: ignore[reportPrivateUsage]  # Why: the gate's SARIF parser is the contract under test.
        json.dumps(document), ""
    )

    assert errors == {12: {"invalid-return-type", "second-rule"}}


@pytest.mark.parametrize(
    ("stdout", "stderr", "message"),
    [
        ("{not json", "ty boom", r"invalid SARIF JSON.*ty boom"),
        (json.dumps({"runs": []}), "empty runs", r"missing runs.*empty runs"),
        (
            json.dumps({"runs": [{"results": [{"level": "error", "locations": []}]}]}),
            "no location",
            r"no startLine.*no location",
        ),
    ],
    ids=["invalid-json", "empty-runs", "missing-start-line"],
)
def test_sarif_parsing_fails_closed_with_stderr_attached(
    stdout: str, stderr: str, message: str
) -> None:
    from tests.typeprobe import _gate

    with pytest.raises(RuntimeError, match=message):
        _gate._parse_ty_sarif(stdout, stderr)  # pyright: ignore[reportPrivateUsage]  # Why: the gate's SARIF parser is the contract under test.


@pytest.mark.parametrize("returncode", [0, 1], ids=["exit-0", "exit-1"])
def test_pyright_errors_parses_error_diagnostics_at_one_based_lines(
    monkeypatch: pytest.MonkeyPatch, returncode: int
) -> None:
    from tests.typeprobe import _gate

    payload = {
        "generalDiagnostics": [
            {
                "severity": "error",
                "rule": "reportArgumentType",
                "range": {"start": {"line": 11, "character": 4}},
            },
            {
                "severity": "warning",
                "rule": "reportUnusedVariable",
                "range": {"start": {"line": 6, "character": 0}},
            },
            {
                "severity": "error",
                "range": {"start": {"line": 11, "character": 0}},
            },
            {
                "severity": "information",
                "rule": "reportUnnecessaryComparison",
                "range": {"start": {"line": 2, "character": 0}},
            },
        ]
    }

    def fake_run(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(argv, returncode, json.dumps(payload), "")

    monkeypatch.setattr(_gate.subprocess, "run", fake_run)

    errors = _gate._pyright_errors(Path("probe_types.py"))  # pyright: ignore[reportPrivateUsage]  # Why: pyright subprocess parsing is the contract under test.

    assert errors == {12: {"reportArgumentType", "?"}}


@pytest.mark.parametrize(
    ("returncode", "stdout", "stderr", "message"),
    [
        (
            3,
            json.dumps({"generalDiagnostics": []}),
            "invalid pyrightconfig.json",
            r"exited abnormally with code 3.*invalid pyrightconfig\.json",
        ),
        (
            2,
            "",
            "fatal pyright crash",
            r"exited abnormally with code 2.*fatal pyright crash",
        ),
        (
            0,
            "{not json",
            "truncated json stream",
            r"invalid JSON.*truncated json stream",
        ),
        (
            0,
            "[]",
            "unexpected json array",
            r"not an object.*unexpected json array",
        ),
        (
            0,
            json.dumps({}),
            "missing diagnostics key",
            r"missing generalDiagnostics.*missing diagnostics key",
        ),
        (
            1,
            json.dumps({"generalDiagnostics": {}}),
            "non-list diagnostics",
            r"generalDiagnostics is not a list.*non-list diagnostics",
        ),
        (
            1,
            json.dumps({"generalDiagnostics": [{"severity": "error", "range": {}}]}),
            "missing line number",
            r"no start line.*missing line number",
        ),
    ],
    ids=[
        "abnormal-exit-with-empty-diagnostics",
        "abnormal-exit-crash",
        "malformed-json",
        "non-object-json",
        "missing-general-diagnostics",
        "non-list-general-diagnostics",
        "missing-start-line",
    ],
)
def test_pyright_errors_fails_closed_with_stderr_attached(
    monkeypatch: pytest.MonkeyPatch,
    returncode: int,
    stdout: str,
    stderr: str,
    message: str,
) -> None:
    from tests.typeprobe import _gate

    def fake_run(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(argv, returncode, stdout, stderr)

    monkeypatch.setattr(_gate.subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match=message):
        _gate._pyright_errors(Path("probe_types.py"))  # pyright: ignore[reportPrivateUsage]  # Why: fail-closed pyright boundary is the contract under test.


def test_ty_errors_fails_closed_when_ty_exits_abnormally(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.typeprobe import _gate

    def fake_run(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(argv, 2, "", "fatal ty failure")

    monkeypatch.setattr(_gate.subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match=r"exited abnormally.*fatal ty failure"):
        _gate._ty_errors("probe_types.py")  # pyright: ignore[reportPrivateUsage]  # Why: the gate's checker invocation is the contract under test.


def test_version_checks_reject_a_version_that_only_contains_the_pin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.typeprobe import _gate

    def fake_run(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        assert kwargs.get("timeout") is not None
        if argv == ["ty", "--version"]:
            return subprocess.CompletedProcess(argv, 0, f"ty 1{_gate.TY_VERSION}\n", "")
        return subprocess.CompletedProcess(argv, 0, f"pyright 1{_gate.PYRIGHT_VERSION}\n", "")

    monkeypatch.setattr(_gate.subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match="must be pinned"):
        _gate._verify_ty_version()  # pyright: ignore[reportPrivateUsage]  # Why: exact checker identity is part of the gate's contract.

    with pytest.raises(RuntimeError, match="must be pinned"):
        _gate._verify_pyright_version()  # pyright: ignore[reportPrivateUsage]  # Why: exact checker identity is part of the gate's contract.


@pytest.mark.parametrize("checker", ["pyright", "ty"])
def test_version_check_fails_closed_on_abnormal_exit_and_timeout(
    monkeypatch: pytest.MonkeyPatch, checker: str
) -> None:
    from tests.typeprobe import _gate

    verify = (
        _gate._verify_pyright_version  # pyright: ignore[reportPrivateUsage]  # Why: version check boundary is the contract under test.
        if checker == "pyright"
        else _gate._verify_ty_version  # pyright: ignore[reportPrivateUsage]  # Why: version check boundary is the contract under test.
    )

    def fail_exit(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        assert kwargs.get("timeout") is not None
        return subprocess.CompletedProcess(argv, 2, "", f"{checker} broken install")

    monkeypatch.setattr(_gate.subprocess, "run", fail_exit)
    with pytest.raises(
        RuntimeError, match=rf"{checker} --version exited abnormally.*broken install"
    ):
        verify()

    def fail_timeout(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        timeout = kwargs.get("timeout")
        assert isinstance(timeout, (int, float))
        raise subprocess.TimeoutExpired(argv, timeout, stderr=f"{checker} hung on startup")

    monkeypatch.setattr(_gate.subprocess, "run", fail_timeout)
    with pytest.raises(RuntimeError, match=rf"{checker} --version timed out.*hung on startup"):
        verify()


def test_main_verifies_each_checker_version_once_across_all_probes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.typeprobe import _gate

    corpus = _gate._CORPUS[:2]  # pyright: ignore[reportPrivateUsage]  # Why: exercise multiple real corpus files through main().
    assert len(corpus) == 2
    monkeypatch.setattr(_gate, "_CORPUS", corpus)

    markers_by_name = {
        name: _gate._must_error_lines((Path(_gate.__file__).parent / name).read_text())  # pyright: ignore[reportPrivateUsage]  # Why: derive valid checker responses for real probe files.
        for name in corpus
    }
    version_calls: list[list[str]] = []
    positive_checkers: list[str] = []

    def fake_run(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        if argv == ["pyright", "--version"]:
            assert isinstance(kwargs.get("timeout"), (int, float))
            version_calls.append(argv)
            return subprocess.CompletedProcess(argv, 0, f"pyright {_gate.PYRIGHT_VERSION}\n", "")
        if argv == ["ty", "--version"]:
            assert isinstance(kwargs.get("timeout"), (int, float))
            version_calls.append(argv)
            return subprocess.CompletedProcess(
                argv, 0, f"ty {_gate.TY_VERSION} (0942e1bcb 2026-12-17)\n", ""
            )
        if argv[:2] == ["pyright", "--outputjson"]:
            probe_name = Path(argv[-1]).name
            if probe_name == "_positive_ctx_probe.py":
                positive_checkers.append("pyright")
                return subprocess.CompletedProcess(
                    argv, 0, json.dumps({"generalDiagnostics": []}), ""
                )
            diagnostics = [
                {
                    "severity": "error",
                    "rule": sorted(rules)[0],
                    "range": {"start": {"line": min(span) - 1, "character": 0}},
                }
                for rules, span in markers_by_name[probe_name]
            ]
            return subprocess.CompletedProcess(
                argv, 1, json.dumps({"generalDiagnostics": diagnostics}), ""
            )
        if argv[:2] == ["ty", "check"]:
            probe_name = Path(argv[-1]).name
            if probe_name == "_positive_ctx_probe.py":
                positive_checkers.append("ty")
                return subprocess.CompletedProcess(
                    argv, 0, json.dumps({"runs": [{"results": []}]}), ""
                )
            results = [
                {
                    "level": "error",
                    "ruleId": sorted(rules)[0],
                    "locations": [{"physicalLocation": {"region": {"startLine": min(span)}}}],
                }
                for rules, span in markers_by_name[probe_name]
            ]
            return subprocess.CompletedProcess(
                argv, 1, json.dumps({"runs": [{"results": results}]}), ""
            )
        raise AssertionError(f"unexpected subprocess command: {argv!r}")

    monkeypatch.setattr(_gate.subprocess, "run", fake_run)

    assert _gate.main() == 0
    assert version_calls == [["pyright", "--version"], ["ty", "--version"]]
    assert positive_checkers == ["pyright", "ty"]


@pytest.mark.parametrize("failing_checker", ["pyright", "ty"])
def test_main_fails_when_either_checker_flags_the_positive_probe(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failing_checker: str,
) -> None:
    from tests.typeprobe import _gate

    corpus = _gate._CORPUS[:1]  # pyright: ignore[reportPrivateUsage]  # Why: exercise main() against a real corpus probe.
    monkeypatch.setattr(_gate, "_CORPUS", corpus)
    markers_by_name = {
        name: _gate._must_error_lines((Path(_gate.__file__).parent / name).read_text())  # pyright: ignore[reportPrivateUsage]  # Why: derive valid checker responses for real probe files.
        for name in corpus
    }

    def fake_run(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        if argv == ["pyright", "--version"]:
            return subprocess.CompletedProcess(argv, 0, f"pyright {_gate.PYRIGHT_VERSION}\n", "")
        if argv == ["ty", "--version"]:
            return subprocess.CompletedProcess(
                argv, 0, f"ty {_gate.TY_VERSION} (0942e1bcb 2026-12-17)\n", ""
            )
        if argv[:2] == ["pyright", "--outputjson"]:
            probe_name = Path(argv[-1]).name
            if probe_name == "_positive_ctx_probe.py":
                if failing_checker == "pyright":
                    diagnostics = [
                        {
                            "severity": "error",
                            "rule": "reportArgumentType",
                            "range": {"start": {"line": 9, "character": 0}},
                        }
                    ]
                    return subprocess.CompletedProcess(
                        argv, 1, json.dumps({"generalDiagnostics": diagnostics}), ""
                    )
                return subprocess.CompletedProcess(
                    argv, 0, json.dumps({"generalDiagnostics": []}), ""
                )
            diagnostics = [
                {
                    "severity": "error",
                    "rule": sorted(rules)[0],
                    "range": {"start": {"line": min(span) - 1, "character": 0}},
                }
                for rules, span in markers_by_name[probe_name]
            ]
            return subprocess.CompletedProcess(
                argv, 1, json.dumps({"generalDiagnostics": diagnostics}), ""
            )
        if argv[:2] == ["ty", "check"]:
            probe_name = Path(argv[-1]).name
            if probe_name == "_positive_ctx_probe.py":
                results = (
                    [
                        {
                            "level": "error",
                            "ruleId": "invalid-argument-type",
                            "locations": [{"physicalLocation": {"region": {"startLine": 10}}}],
                        }
                    ]
                    if failing_checker == "ty"
                    else []
                )
                return subprocess.CompletedProcess(
                    argv,
                    1 if failing_checker == "ty" else 0,
                    json.dumps({"runs": [{"results": results}]}),
                    "",
                )
            results = [
                {
                    "level": "error",
                    "ruleId": sorted(rules)[0],
                    "locations": [{"physicalLocation": {"region": {"startLine": min(span)}}}],
                }
                for rules, span in markers_by_name[probe_name]
            ]
            return subprocess.CompletedProcess(
                argv, 1, json.dumps({"runs": [{"results": results}]}), ""
            )
        raise AssertionError(f"unexpected subprocess command: {argv!r}")

    monkeypatch.setattr(_gate.subprocess, "run", fake_run)

    assert _gate.main() == 1
    output = capsys.readouterr().out
    expected_version = _gate.PYRIGHT_VERSION if failing_checker == "pyright" else _gate.TY_VERSION
    assert (
        f"_positive_ctx_probe.py: the documented StepContext calls must pass "
        f"{failing_checker} {expected_version} clean; got errors on lines [10]"
    ) in output
