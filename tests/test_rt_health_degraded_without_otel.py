"""Adversarial pin: the reduced-batch degraded signal must not depend on
OTel export being enabled.

``maintenance_health`` reports "sweep batch size degraded" so orchestrators
surfacing the health body see a latched reduced-tier worker without a
Prometheus/OTel pipeline - that independence is the whole point of the
health view. The emitters the production sweep paths drive are
``record_sweep_batch_size`` (the effective tier) and
``record_sweep_batch_size_configured`` (each sweep's own configured full
tier, the per-sweep threshold the health view compares against). If
either emitter no-ops under ``TASKQ_OTEL_ENABLED=False``, the caches are
never populated and ``maintenance_health`` can report "stalled" but never
"batch size degraded" - or reports it against the wrong tier - half the
degraded signal silently dying exactly when the operator opted out of
OTel.
"""

from __future__ import annotations

import pytest

import taskq.obs._otel as otel_mod
from taskq.settings import WorkerSettings
from taskq.worker.health import maintenance_health

_PG_DSN = "postgresql://taskq:taskq@127.0.0.1:1/taskq"


def _settings() -> WorkerSettings:
    return WorkerSettings.load_from_dict({"TASKQ_PG_DSN": _PG_DSN})


def _fresh_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Swap the sweep-health caches for empty dicts, restored on teardown.

    A rebinding writer replaces the module global mid-test; monkeypatch
    restores the original object regardless, so no stamp leaks into
    other tests.
    """
    monkeypatch.setattr(otel_mod, "_sweep_success_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_success_monotonic_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_batch_size_cache", {})
    monkeypatch.setattr(otel_mod, "_sweep_batch_size_configured_cache", {})


def test_batch_size_degraded_is_reported_when_otel_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The production emitter path, with OTel off: a sweep reporting the
    latched reduced tier must still make ``maintenance_health`` degraded.

    Mirrors the production call order - ``record_sweep_success`` is what
    the leader loops call on a completed sweep, ``record_sweep_batch_size``
    is what ``_run_bounded_sweep`` calls with the effective tier. Success
    is fresh (the "stalled" branch stays quiet), so the degraded reason
    must come from the batch-size branch.
    """
    _fresh_caches(monkeypatch)
    monkeypatch.setattr(otel_mod, "_otel_enabled", False)
    settings = _settings()

    otel_mod.record_sweep_success("expired_locks")
    # 25 = the latched reduced tier (event_writer_batch_size // divisor).
    otel_mod.record_sweep_batch_size("expired_locks", settings.event_writer_batch_size // 4)

    view = maintenance_health(settings)

    assert view["degraded"] is True, (
        "a sweep latched to the reduced batch tier must report degraded in "
        "the health body even with OTel export disabled - the health view "
        "is the orchestrator's Prometheus-free signal"
    )
    assert (
        f"sweep=expired_locks batch size degraded to {settings.event_writer_batch_size // 4}"
        in view["reasons"]
    ), f"expected the batch-size reason, got {view['reasons']!r}"


def test_full_batch_size_not_degraded_when_otel_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same production emitter path at the FULL tier stays clean with
    OTel off - the degradation signal is the reduced tier alone, not the
    mere presence of a batch-size sample."""
    _fresh_caches(monkeypatch)
    monkeypatch.setattr(otel_mod, "_otel_enabled", False)
    settings = _settings()

    otel_mod.record_sweep_success("expired_locks")
    otel_mod.record_sweep_batch_size("expired_locks", settings.event_writer_batch_size)

    view = maintenance_health(settings)

    assert view["degraded"] is False
    assert view["reasons"] == []


def test_reduced_tier_before_first_sweep_success_is_degraded_when_otel_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A breaker can latch after aborted batches before any sweep succeeds.

    The batch-size samples prove this is not a fresh worker with no sweep
    activity, so the reduced tier must still reach the health body.
    """
    _fresh_caches(monkeypatch)
    monkeypatch.setattr(otel_mod, "_otel_enabled", False)

    otel_mod.record_sweep_batch_size_configured("prune", 5000)
    otel_mod.record_sweep_batch_size("prune", 2500)

    view = maintenance_health(_settings())

    assert view["degraded"] is True
    assert view["reasons"] == [
        "no sweep has completed yet",
        "sweep=prune batch size degraded to 2500",
    ]


# ── Each sweep's own configured full tier is the threshold, OTel off ────


@pytest.mark.parametrize("sweep_name", ["prune", "job_events_retention"])
def test_own_configured_tier_below_event_writer_batch_size_degrades_when_otel_disabled(
    monkeypatch: pytest.MonkeyPatch, sweep_name: str
) -> None:
    """An arm whose own configured full tier (5000) sits above
    ``event_writer_batch_size`` (the 100 default) still reports the
    reduced tier in the health body with OTel off: its configured stamp
    must be recorded (the recorder is not gated on OTel) and must be the
    threshold ``maintenance_health`` reads. A fallback to
    ``event_writer_batch_size`` would compare 2500 < 100 and call this
    sweep healthy."""
    _fresh_caches(monkeypatch)
    monkeypatch.setattr(otel_mod, "_otel_enabled", False)
    settings = _settings()

    otel_mod.record_sweep_success(sweep_name)
    otel_mod.record_sweep_batch_size_configured(sweep_name, 5000)
    otel_mod.record_sweep_batch_size(sweep_name, 5000 // 2)

    view = maintenance_health(settings)

    assert view["degraded"] is True, (
        f"{sweep_name} latched to 2500 against its own configured 5000 - "
        "the reduced tier must surface in the health body even with OTel "
        "export disabled"
    )
    assert f"sweep={sweep_name} batch size degraded to 2500" in view["reasons"], (
        f"expected the batch-size reason, got {view['reasons']!r}"
    )


@pytest.mark.parametrize("sweep_name", ["prune", "job_events_retention"])
def test_full_own_configured_tier_not_degraded_when_otel_disabled(
    monkeypatch: pytest.MonkeyPatch, sweep_name: str
) -> None:
    """The same arms at their own full configured tier stay clean with
    OTel off - recording the configured stamp must not by itself turn
    into a degradation reason."""
    _fresh_caches(monkeypatch)
    monkeypatch.setattr(otel_mod, "_otel_enabled", False)
    settings = _settings()

    otel_mod.record_sweep_success(sweep_name)
    otel_mod.record_sweep_batch_size_configured(sweep_name, 5000)
    otel_mod.record_sweep_batch_size(sweep_name, 5000)

    view = maintenance_health(settings)

    assert view["degraded"] is False
    assert view["reasons"] == []
