"""Behavioral tests for scripts/ci_marked_modules.py."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from scripts.ci_marked_modules import main, select_modules

_REPO_ROOT = Path(__file__).resolve().parent.parent
_SCRIPT = _REPO_ROOT / "scripts" / "ci_marked_modules.py"


def _write_test_file(root: Path, rel: str, body: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


def _build_fixture_tree(tmp_path: Path) -> Path:
    tests_dir = tmp_path / "tests"
    tests_dir.mkdir()

    _write_test_file(
        tests_dir,
        "test_module_marks.py",
        """
import pytest

pytestmark = [pytest.mark.otel]

def test_one():
    pass

def test_two():
    pass
""",
    )
    _write_test_file(
        tests_dir,
        "test_module_both.py",
        """
import pytest

pytestmark = [pytest.mark.otel, pytest.mark.prometheus]

def test_prom_only():
    pass
""",
    )
    _write_test_file(
        tests_dir,
        "test_class_marks.py",
        """
import pytest

@pytest.mark.fastapi
class TestGrouped:
    def test_plain(self):
        pass

    @pytest.mark.saml
    def test_saml_method(self):
        pass

@pytest.mark.vault
class TestInheritedOnly:
    pass
""",
    )
    _write_test_file(
        tests_dir,
        "test_func_and_param_marks.py",
        """
import pytest

@pytest.mark.fastapi
@pytest.mark.parametrize(
    "backend",
    [
        "memory",
        pytest.param("redis", marks=[pytest.mark.redis]),
        pytest.param("oidc", marks=pytest.mark.oidc),
    ],
)
async def test_param_variants(backend):
    pass

@pytest.mark.aws
def test_aws_only():
    pass
""",
    )
    _write_test_file(
        tests_dir,
        "test_load_sensitive_excluded.py",
        """
import pytest

pytestmark = [pytest.mark.otel, pytest.mark.load_sensitive]

def test_slow_timing():
    pass
""",
    )
    _write_test_file(
        tests_dir,
        "e2e/test_ignored_opt_in.py",
        """
import pytest

pytestmark = [pytest.mark.otel]

def test_in_e2e_dir():
    pass
""",
    )
    return tests_dir


def test_selects_module_class_function_and_param_marks_with_boolean_expressions(
    tmp_path: Path,
) -> None:
    tests_dir = _build_fixture_tree(tmp_path)

    otel_only = [
        p.as_posix()
        for p in select_modules(
            "(otel and not prometheus) and not load_sensitive",
            tests_root=tests_dir,
        )
    ]
    assert otel_only == ["tests/test_module_marks.py"]

    prom = [p.as_posix() for p in select_modules("prometheus", tests_root=tests_dir)]
    assert prom == ["tests/test_module_both.py"]

    fastapi_only = [
        p.as_posix()
        for p in select_modules(
            "fastapi and not redis and not saml and not oidc",
            tests_root=tests_dir,
        )
    ]
    assert fastapi_only == [
        "tests/test_class_marks.py",
        "tests/test_func_and_param_marks.py",
    ]

    redis_or_oidc = [p.as_posix() for p in select_modules("redis or oidc", tests_root=tests_dir)]
    assert redis_or_oidc == ["tests/test_func_and_param_marks.py"]

    saml_or_vault = [p.as_posix() for p in select_modules("saml or vault", tests_root=tests_dir)]
    assert saml_or_vault == ["tests/test_class_marks.py"]


def test_emits_unique_sorted_module_paths_when_multiple_items_match(tmp_path: Path) -> None:
    tests_dir = tmp_path / "tests"
    _write_test_file(
        tests_dir,
        "sub/test_b.py",
        """
import pytest

@pytest.mark.aad
def test_first():
    pass

@pytest.mark.aad
def test_second():
    pass
""",
    )
    _write_test_file(
        tests_dir,
        "test_a.py",
        """
import pytest

pytestmark = [pytest.mark.aad]

def test_x():
    pass

def test_y():
    pass
""",
    )

    result = [p.as_posix() for p in select_modules("aad", tests_root=tests_dir)]
    assert result == ["tests/sub/test_b.py", "tests/test_a.py"]


def test_last_pytestmark_assignment_wins(tmp_path: Path) -> None:
    tests_dir = tmp_path / "tests"
    _write_test_file(
        tests_dir,
        "test_reassigned.py",
        """
import pytest

pytestmark = [pytest.mark.otel]
pytestmark = [pytest.mark.prometheus]

def test_case():
    pass
""",
    )

    assert select_modules("otel", tests_root=tests_dir) == []
    assert [p.as_posix() for p in select_modules("prometheus", tests_root=tests_dir)] == [
        "tests/test_reassigned.py"
    ]


@pytest.mark.parametrize(
    "bad_expr",
    [
        "",
        "otel == prometheus",
        "otel + prometheus",
        "call(otel)",
        "otel and",
    ],
    ids=["empty", "comparison", "binop", "call", "syntax-error"],
)
def test_rejects_unsupported_or_invalid_marker_expressions(
    tmp_path: Path,
    bad_expr: str,
) -> None:
    tests_dir = _build_fixture_tree(tmp_path)

    with pytest.raises(ValueError, match=r"(?i)marker expression"):
        select_modules(bad_expr, tests_root=tests_dir)


def test_cli_prints_one_path_per_line_and_fails_on_zero_or_invalid_expr(
    tmp_path: Path,
) -> None:
    tests_dir = _build_fixture_tree(tmp_path)

    ok = subprocess.run(  # noqa: S603  # Why: fixed interpreter and checked-in script path against temp fixture dir; no shell.
        [
            sys.executable,
            str(_SCRIPT),
            "-m",
            "aws or vault",
            "--tests-root",
            str(tests_dir),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert ok.returncode == 0, ok.stderr
    assert ok.stdout.splitlines() == [
        "tests/test_class_marks.py",
        "tests/test_func_and_param_marks.py",
    ]

    empty_rc = main(["-m", "nonexistent_extra", "--tests-root", str(tests_dir)])
    assert empty_rc != 0

    bad_rc = main(["-m", "otel == prometheus", "--tests-root", str(tests_dir)])
    assert bad_rc != 0
