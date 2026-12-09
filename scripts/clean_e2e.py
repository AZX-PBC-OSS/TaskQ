#!/usr/bin/env python3
"""Remove e2e Docker strays and legacy repo-root ``dist-e2e-*`` wheel dirs.

Usage (from the repo root, via the Makefile):

    make clean-e2e

The command exits non-zero when the manual cleanup pass records a failure.

What it removes:

* stale test containers and pid-suffixed e2e networks (the standard sweep
  from ``taskq.testing._shared_containers`` — the same one every e2e run
  starts with, covering crashed runs' leftovers)
* images the e2e tier built: pid-owned ``taskq-e2e-worker-r<pid>`` and
  ``taskq-example-e2e-r<pid>`` repositories whose owner pid is dead (crashed
  runs' leftovers), plus legacy ``taskq-e2e-worker:sha-*`` images from before
  pid ownership (no owner is recorded in those names, so the automatic session
  sweep leaves them; removal here is non-force — any image a container still
  references is refused and reported, never ripped out)
* legacy pre-upgrade repo-root ``dist-e2e-*`` wheel directories: the wholesale
  ``dist-e2e-wheels/`` cache (nothing writes it any more) and dead-owner
  ``dist-e2e-<pid>/`` scratch dirs

Current wheel builds use short-lived OS tempdirs that are cleaned up as soon as
the build returns and left to the OS temp reaper if a process is hard-killed
(``SIGKILL``); this command does not sweep OS temp directories.

Resources whose owner pid is alive — a concurrently running e2e session —
are skipped and reported, never removed; an artifact is removed only when its
owner pid is dead or it is older than the shared 24 h age backstop (no e2e
session outlives it).

The keep/remove rules live in ``tests/e2e/_image_hygiene.py`` (pyright- and
ruff-checked there with unit tests in ``tests/e2e/test_image_hygiene.py``);
``scripts/`` is outside pyright's program, so this stays a thin wrapper.
"""

from __future__ import annotations

import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
# The hygiene module lives in the e2e test tier; bootstrap the repo root so
# ``tests.e2e._image_hygiene`` imports as a package path. This must run
# before the import below, which is why that import is not at the top.
sys.path.insert(0, str(_REPO_ROOT))

from tests.e2e._image_hygiene import clean_e2e_strays  # noqa: E402


def main() -> int:
    return 0 if clean_e2e_strays() else 1


if __name__ == "__main__":
    raise SystemExit(main())
