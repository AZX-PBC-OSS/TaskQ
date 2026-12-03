"""Check branch coverage for ``src/taskq/workflows`` against a floor.

Usage (after running workflow tests with ``--cov=src/taskq/workflows --cov-branch``):

    python scripts/check_wf_coverage.py [--data .coverage] [--floor 90]

Exits 1 when the scoped branch coverage is under the floor.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import sys
from pathlib import Path

from coverage import Coverage

DEFAULT_FLOOR = 90.0
_SCOPE = "src/taskq/workflows"
REPO = Path(__file__).resolve().parent.parent


def scoped_branch_percent(data_file: Path) -> tuple[float, str]:
    """Compute branch coverage percentage and report table for workflows."""
    cov = Coverage(
        data_file=str(data_file),
        branch=True,
        include=[f"{_SCOPE}/*"],
    )
    cov.load()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        pct = cov.report(file=buf)
    if pct is None:  # pyright: ignore[reportUnnecessaryComparison]  # Why: coverage's report() is typed non-None but returns None on empty data at runtime.
        raise SystemExit(f"no coverage data in {data_file} — run the wf suite under --cov first")
    return pct, buf.getvalue()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=REPO / ".coverage")
    parser.add_argument("--floor", type=float, default=DEFAULT_FLOOR)
    args = parser.parse_args()

    pct, table = scoped_branch_percent(args.data)
    verdict = "green" if pct >= args.floor else "RED"
    print(table)
    print(f"[gate] wf-scoped branch coverage {pct:.2f}% vs floor {args.floor}% — {verdict}")
    return 0 if pct >= args.floor else 1


if __name__ == "__main__":
    sys.exit(main())
