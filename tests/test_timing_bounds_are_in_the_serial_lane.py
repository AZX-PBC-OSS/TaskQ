"""Every wall-clock bound assertion in the timed shutdown/cancel suites carries
``@pytest.mark.load_sensitive``.

The project states this contract in ``[tool.pytest.ini_options]`` (the marker
is declared for *"wall-clock/timing guards whose assertions are load-fragile;
CI runs them in one serial lane"*) and in ``.github/workflows/ci.yaml``'s
test matrix, which excludes it with ``-m "not slow and not load_sensitive"``.
This scan is the contract's single owner and derives the suite list from the
filesystem, so the assertion lands the moment a timed suite does.
"""

from __future__ import annotations

import ast
from pathlib import Path

_REPO = Path(__file__).resolve().parent.parent

#: Assertion shapes that measure the machine's timing, not only the code's.
_BOUND_ASSERTION_SHAPES = (
    "elapsed <",
    "elapsed <=",
    "_assert_within_bound(",
    "latency <=",
)

#: The timed suites: derived by glob so a new one is scanned on arrival.
_TIMED_SUITE_GLOBS = (
    "tests/test_shutdown_*.py",
    "tests/test_wf_cancel*.py",
    "tests/test_rt_*cancel*.py",
)

#: The scan below found 13 bound assertions when this pin was written; a number
#: that small means the globs or the shapes stopped matching, not that the
#: suite stopped asserting bounds.
_MINIMUM_SCANNED = 10


def _bound_tests() -> tuple[list[str], list[str]]:
    """Every test asserting a timing bound, split into (marked, unmarked)."""
    marked: list[str] = []
    unmarked: list[str] = []
    for pattern in _TIMED_SUITE_GLOBS:
        for path in sorted(_REPO.glob(pattern)):
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source)
            for node in ast.walk(tree):
                if not isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef):
                    continue
                if not node.name.startswith("test_"):
                    continue
                segment = ast.get_source_segment(source, node) or ""
                if not any(shape in segment for shape in _BOUND_ASSERTION_SHAPES):
                    continue
                decorators = ast.unparse(node.decorator_list) if node.decorator_list else ""
                target = f"{path.relative_to(_REPO)}::{node.name}"
                (marked if "load_sensitive" in decorators else unmarked).append(target)
    return marked, unmarked


def test_every_wall_clock_bound_assertion_runs_in_the_serial_lane() -> None:
    """A test asserting a measured duration must be selected by the serial
    ``load_sensitive`` lane, never by the parallel ``test`` matrix shard: the
    bound is calibrated against an idle event loop, so co-tenancy can push the
    observation past it and turn a correct change red."""
    marked, unmarked = _bound_tests()

    assert len(marked) + len(unmarked) >= _MINIMUM_SCANNED, (
        f"the scan found {len(marked) + len(unmarked)} bound assertions across "
        f"{list(_TIMED_SUITE_GLOBS)}; the suites or the assertion shapes moved and "
        "this guard is now vacuous"
    )
    assert not unmarked, (
        "wall-clock bound assertions that CI will run in the parallel shard instead of "
        f"the serial load_sensitive lane: {unmarked}"
    )
