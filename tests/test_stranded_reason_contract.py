"""One closed stranded-reason vocabulary across the shipped surfaces.

Four places name why a pending/scheduled row cannot progress: the gauge's
label type (:mod:`taskq.obs._otel`), the shared row both consumers read
(:class:`taskq.insights.StrandedActorJobs`), the leader sweep that
publishes the gauge, and doctor's report. A reason added, renamed, or
dropped on one surface without the others fails here.
"""

from typing import Final, get_args, get_type_hints

from opentelemetry.metrics import CallbackOptions

import taskq.obs._otel as otel_mod
from taskq.doctor.engine import doctor_report
from taskq.insights import StrandedActorJobs
from taskq.obs._otel import StrandedReason, update_stranded_jobs_cache
from tests.test_doctor_pg_engine import _context, _reads, _stranded
from tests.test_leader_sweeps_coverage import (
    _run_stranded_loop_collecting,
    _stranded_row,
)

#: Typed, so a reason dropped from ``StrandedReason`` also fails pyright here.
CANONICAL_STRANDED_REASONS: Final[tuple[StrandedReason, ...]] = (
    "no_actor_config",
    "unserved_queue",
    "workflow_root_missing",
    "stamp_unresolved",
)


def test_the_gauge_label_type_is_the_canonical_set() -> None:
    assert set(get_args(StrandedReason.__value__)) == set(CANONICAL_STRANDED_REASONS)


def test_the_gauge_reports_each_canonical_reason_verbatim() -> None:
    try:
        update_stranded_jobs_cache({("a", reason): 1 for reason in CANONICAL_STRANDED_REASONS})
        observations = list(
            otel_mod._observe_stranded_jobs(CallbackOptions())  # pyright: ignore[reportPrivateUsage]  # Why: the gauge's own callback is what the SDK invokes; driving it directly is the only way to observe the emitted labels.
        )
        labels = {str(dict(o.attributes or {})["reason"]) for o in observations}
    finally:
        update_stranded_jobs_cache({})  # process-global cache, shared by every test
    assert len(observations) == len(CANONICAL_STRANDED_REASONS)
    assert labels == set(CANONICAL_STRANDED_REASONS)


def test_the_insights_row_carries_exactly_the_canonical_reason_counts() -> None:
    assert get_type_hints(StrandedActorJobs) == {
        "actor": str,
        "total": int,
        **dict.fromkeys(CANONICAL_STRANDED_REASONS, int),
        "unserved_queues": tuple[str, ...],
        "root_missing_flow_ids": tuple[str, ...],
        "stamp_unresolved_flow_ids": tuple[str, ...],
    }


async def test_the_leader_sweep_publishes_every_canonical_reason() -> None:
    row = _stranded_row("a", 10, no_config=1, unserved=2, root_missing=3, stamp_unresolved=4)

    _, gauges = await _run_stranded_loop_collecting([[row]], ticks=1)

    assert gauges[0] == {
        ("a", reason): count
        for reason, count in zip(CANONICAL_STRANDED_REASONS, range(1, 5), strict=True)
    }


def test_doctor_reports_every_canonical_reason() -> None:
    row = _stranded(
        actor="a",
        total=10,
        no_actor_config=1,
        unserved_queue=2,
        workflow_root_missing=3,
        stamp_unresolved=4,
    )

    report = doctor_report(_context(reads=_reads(stranded=(row,))))
    findings = [line for line in report.findings if line.startswith("a: ")]

    assert len(findings) == len(CANONICAL_STRANDED_REASONS)
    assert {finding.partition(" pending/scheduled")[0] for finding in findings} == {
        f"a: {count}" for count in range(1, 5)
    }
