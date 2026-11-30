"""The documented gate for the workflow sweep arms vs the gate the code runs.

Several guides describe ``wf_cancelled_claims`` as gated on the **worker being
workflow-capable** (``docs/guides/workflows.md``, ``docs/architecture.md``,
``docs/guides/cancellation.md``), and one spells the claim out: "a worker that
compiled no workflow app does not run it" (``docs/guides/maintenance-sweeps.md``).

The gate ``_sweep_loop`` actually runs is a bare ``hasattr`` probe of the
BACKEND — ``if any(not hasattr(ctx.backend, attr) for attr in spec.gated_on)``
— and ``workflow_sweeps_capable`` is a class-level constant
(``PostgresBackend.workflow_sweeps_capable: ClassVar[bool] = True``). So the
arms are gated on "this backend implements the maintenance sweep surface", not
on the process having compiled any workflow app: the process-level predicate
the guides named (``deps.workflow_execution_capable`` /
``workflow_execution_capable()``) is never read by the sweep module at all.

The ``hasattr`` gate is deliberate and pinned by
``tests/test_leader_sweep_capability_gates.py``; this module keeps the prose
honest about it.
"""

from __future__ import annotations

import inspect
import re
from pathlib import Path

from taskq.backend.postgres import PostgresBackend
from taskq.worker import _leader_sweeps as leader_sweeps

_DOCS = Path(__file__).resolve().parents[1] / "docs"


def _flat(relpath: str) -> str:
    """The page's text with runs of whitespace collapsed.

    The prose is hard-wrapped at ~88 columns, so a phrase the docs state plainly
    straddles newlines; matching on the collapsed text keeps the assertion about
    the claim rather than about the wrapping.
    """
    return re.sub(r"\s+", " ", (_DOCS / relpath).read_text(encoding="utf-8"))


def test_the_guides_do_not_attribute_the_sweep_gate_to_the_workers_capability() -> None:
    """The documented predicate is not an input to the gate.

    "The worker compiled a workflow app" is a process fact resolved at boot into
    ``deps.workflow_execution_capable``; the sweep gate is a ``hasattr`` probe of
    a class-level marker on the backend, which is ``True`` on every
    ``PostgresBackend`` whatever the process compiled. An operator diagnosing a
    cancelled workflow node the arm has not settled is sent by these sentences
    to a boot condition the arm never checks.
    """
    offenders = {
        "guides/maintenance-sweeps.md": "a worker that compiled no workflow app does not run it",
        "guides/workflows.md": "gated on the worker being workflow-capable",
        "architecture.md": "gated on the worker being workflow-capable",
        "guides/cancellation.md": "only runs on a workflow-capable worker",
    }
    misstated = [page for page, phrase in offenders.items() if phrase in _flat(page)]
    assert misstated == [], (
        f"{misstated} describe wf_cancelled_claims as gated on the WORKER's "
        "workflow capability. The gate is `any(not hasattr(ctx.backend, attr) "
        "for attr in spec.gated_on)` over PostgresBackend's class-level "
        "`workflow_sweeps_capable = True`: a backend-capability probe, not a "
        "process one. Narrow the prose to what the gate checks."
    )

    # The correction must not delete the fact: each page still has to name the
    # marker an operator would search for.
    for page in offenders:
        assert "workflow_sweeps_capable" in _flat(page), page


def test_the_marker_is_a_class_level_backend_constant_not_a_process_fact() -> None:
    """Why the prose above cannot be true.

    ``workflow_sweeps_capable`` is a ``ClassVar[bool] = True`` on the backend
    class, and nothing in ``src/`` ever assigns it per instance — every
    Postgres-backed deployment admits the arms, workflow app or not.
    """
    assert "workflow_sweeps_capable: ClassVar[bool] = True" in inspect.getsource(PostgresBackend)
    assert "workflow_execution_capable" not in inspect.getsource(leader_sweeps), (
        "the sweep module now reads the process capability — if the gate was "
        "deliberately changed to match the docs, update this probe and the "
        "capability-gate pins together"
    )
