"""Doctor report fixtures shared by the doctor and stranded-contract suites.

Not a test module: these are the healthy-snapshot builders behind
``doctor_report`` that ``test_doctor_pg_engine.py`` and
``test_stranded_reason_contract.py`` both drive. They live here so the
contract suite imports the builders instead of another test module.
"""

from typing import Any

from taskq.doctor.engine import DoctorContext, DoctorReads
from taskq.doctor.pg_engine import PgEngineSnapshot, RelationHealth
from taskq.insights import StrandedActorJobs
from taskq.timescale import StorageMode

__all__ = [
    "_FREEZE_MAX_AGE",
    "_context",
    "_reads",
    "_snapshot",
    "_stranded",
    "_table",
]

#: The engine's installed freeze ceiling; the snapshot's healthy distance from
#: it is what the horizon/Age() findings are measured against.
_FREEZE_MAX_AGE = 200_000_000


def _table(**over: Any) -> RelationHealth:
    """A healthy ``jobs``' statistics row (ratios well inside both thresholds)."""
    base: dict[str, Any] = {
        "relname": "jobs",
        "live_tuples": 10_000,
        "dead_tuples": 100,
        "updates": 5_000,
        "newpage_updates": 500,
        "autovacuum_ms": 12_000.0,
        "hypertable": False,
    }
    base.update(over)
    return RelationHealth(**base)


def _snapshot(**over: Any) -> PgEngineSnapshot:
    """A healthy server's snapshot: every threshold on its healthy side."""
    base: dict[str, Any] = {
        "role": "taskq",
        "schema": "taskq",
        "server_version_num": 180006,
        "version_text": "18.6",
        "on_conflict_do_select": False,
        "tables": (
            _table(),
            _table(relname="job_events", updates=0, newpage_updates=0, dead_tuples=10),
        ),
        "chunk_stats_error": None,
        "autovacuum_freeze_max_age": _FREEZE_MAX_AGE,
        "other_sessions": 3,
        "oldest_xmin_age": 1_000,
        "datfrozenxid_age": 2_000_000,
        "stats_visible": True,
        "transaction_timeout_ms": 0,
        "jit_enabled": False,
        "io_method": "worker",
    }
    base.update(over)
    return PgEngineSnapshot(**base)


def _reads(**over: Any) -> DoctorReads:
    base: dict[str, Any] = {
        "actor_rows": (),
        "queues": (),
        "retirement_statuses": (),
        "stranded": (),
        "worker_stalls": (),
        "imbalance_rows": (),
        "wait_rows": (),
        "overprovisioning_rows": (),
        "drain_rows": (),
        "cron_rows": (),
        "storage_mode": StorageMode.VANILLA,
        "downgraded_policies": (),
        "downgraded_policies_error": None,
        "engine": _snapshot(),
    }
    base.update(over)
    return DoctorReads(**base)


def _context(**over: Any) -> DoctorContext:
    base: dict[str, Any] = {
        "registry": {},
        "reads": _reads(),
        # The worker's modelled worst-case shutdown; the platform-grace checks
        # override it (and the grace) explicitly.
        "worst_case_shutdown_seconds": 90.0,
        # A fleet that boots with the hypertable flag off and no stray TASKQ_
        # variables: the two condition families are clean, not unasked.
        "unknown_env_vars": (),
        "timescaledb_flag": False,
    }
    base.update(over)
    return DoctorContext(**base)


def _stranded(**over: Any) -> StrandedActorJobs:
    base: dict[str, Any] = {
        "actor": "flow_actor",
        "total": 1,
        "no_actor_config": 0,
        "unserved_queue": 0,
        "unserved_queues": (),
        "workflow_root_missing": 0,
        "root_missing_flow_ids": (),
        "stamp_unresolved": 0,
        "stamp_unresolved_flow_ids": (),
    }
    base.update(over)
    return StrandedActorJobs(**base)
