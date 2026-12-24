"""Changing a @cron decorator in code must not deploy silently.

Startup cron registration is create-only (`except UniqueViolationError`), which
is deliberate: an operator's runtime change -- disabling a schedule, retiming
it -- must not be reverted by the next redeploy. The consequence is that
changing a `@cron`'s `cron_expr`, `timezone`, `dst_strategy`, or `overlap`
in code deploys "successfully" while the stored row keeps the OLD definition.

Correcting the original report: it claimed this logged NOTHING. It logged
`cron-schedule-already-registered` at DEBUG. The real defect is narrower and
worse -- that line reported the CODE's values and never compared them to the
stored row, so the mismatch itself was undetectable at any log level. Meanwhile
`actor_config` metadata drift (the remaining structural field) raises
`ActorConfigDriftList` and refuses to start. Same class of mistake, opposite
loudness.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

import structlog.testing

from taskq.backend._protocol import Backend
from taskq.cron import CronScheduleSpec
from taskq.worker._bootstrap import _warn_on_cron_drift


def _spec(**overrides: Any) -> CronScheduleSpec:
    base: dict[str, Any] = {
        "actor": "nightly_report",
        "name": "",
        "cron_expr": "0 3 * * *",
        "timezone": "UTC",
        "dst_strategy": "skip",
        "payload_factory": None,
        "static_payload": None,
        "identity_key": None,
        "enabled": True,
    }
    base.update(overrides)
    return CronScheduleSpec(**base)


class _Row:
    def __init__(self, **overrides: Any) -> None:
        self.id = "00000000-0000-0000-0000-000000000001"
        self.actor = "nightly_report"
        self.name = ""
        self.cron_expr = "0 3 * * *"
        self.timezone = "UTC"
        self.dst_strategy = "skip"
        self.overlap = "allow"
        self.enabled = True
        for key, value in overrides.items():
            setattr(self, key, value)


class _ByKeyScheduleStore:
    """The stored schedules, keyed the way the drift check reads them.

    Deliberately exposes only ``get_schedule_by_name``: a regression back to
    listing an actor's schedules and filtering them in Python raises
    AttributeError here, ``_warn_on_cron_drift`` reports that as a failed check,
    and every drift-expecting test below goes red.
    """

    def __init__(self, rows: Mapping[tuple[str, str], _Row]) -> None:
        self._rows = dict(rows)

    async def get_schedule_by_name(self, actor: str, name: str = "") -> _Row | None:
        return self._rows.get((actor, name))


class _FailingScheduleStore:
    """A store whose by-key read fails, standing in for an unreachable database."""

    async def get_schedule_by_name(self, actor: str, name: str = "") -> _Row | None:
        raise RuntimeError("pg down")


def _backend(rows: Mapping[tuple[str, str], _Row] | None = None) -> Backend:
    return cast("Backend", _ByKeyScheduleStore(rows or {}))


def _failing_backend() -> Backend:
    return cast("Backend", _FailingScheduleStore())


async def test_matching_schedule_does_not_warn() -> None:
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(_backend({("nightly_report", ""): _Row()}), _spec())
    assert not [e for e in logs if e["event"] == "cron-schedule-drift"]


async def test_changed_cron_expr_warns_with_both_values() -> None:
    """The operator needs to see what will actually run, not just that
    something differs."""
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(
            _backend({("nightly_report", ""): _Row(cron_expr="0 3 * * *")}),
            _spec(cron_expr="*/15 * * * *"),
        )
    entry = next(e for e in logs if e["event"] == "cron-schedule-drift")
    assert entry["log_level"] == "warning"
    assert entry["drift"]["cron_expr"] == {"stored": "0 3 * * *", "code": "*/15 * * * *"}
    assert "create-only" in entry["remedy"]
    assert "definition_owner='code'" in entry["remedy"]


async def test_changed_timezone_and_dst_strategy_warn() -> None:
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(
            _backend({("nightly_report", ""): _Row(timezone="UTC", dst_strategy="skip")}),
            _spec(timezone="Europe/London", dst_strategy="fire_once"),
        )
    drift = next(e for e in logs if e["event"] == "cron-schedule-drift")["drift"]
    assert set(drift) == {"timezone", "dst_strategy"}


async def test_changed_overlap_warns_with_both_values() -> None:
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(
            _backend({("nightly_report", ""): _Row(overlap="allow")}),
            _spec(overlap="skip"),
        )
    entry = next(e for e in logs if e["event"] == "cron-schedule-drift")
    assert entry["drift"] == {"overlap": {"stored": "allow", "code": "skip"}}


async def test_enabled_is_not_treated_as_drift() -> None:
    """`enabled` is operator-controlled at runtime -- the admin UI and CLI
    toggle it. Warning about a deliberately disabled schedule on every startup
    would train operators to ignore this event."""
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(
            _backend({("nightly_report", ""): _Row(enabled=False)}), _spec(enabled=True)
        )
    assert not [e for e in logs if e["event"] == "cron-schedule-drift"]


async def test_drift_check_failure_never_breaks_startup() -> None:
    """Unlike actor_config drift, a cron mismatch means the wrong stored
    definition, not a broken worker; detection must not stop a worker booting."""
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(_failing_backend(), _spec())  # must not raise
    assert [e for e in logs if e["event"] == "cron-schedule-drift-check-failed"]


async def test_missing_row_is_not_reported_as_drift() -> None:
    """Raced with a delete, or the conflict came from another constraint."""
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(_backend(), _spec())
    assert not [e for e in logs if e["event"] == "cron-schedule-drift"]


async def test_named_schedules_are_matched_by_name() -> None:
    """An actor can own several schedules; drift must compare like with like."""
    rows = {
        ("nightly_report", "hourly"): _Row(name="hourly", cron_expr="0 * * * *"),
        ("nightly_report", "nightly"): _Row(name="nightly", cron_expr="0 3 * * *"),
    }
    with structlog.testing.capture_logs() as logs:
        await _warn_on_cron_drift(_backend(rows), _spec(name="nightly", cron_expr="0 4 * * *"))
    entry = next(e for e in logs if e["event"] == "cron-schedule-drift")
    assert entry["name"] == "nightly"
    assert entry["drift"]["cron_expr"]["stored"] == "0 3 * * *"
