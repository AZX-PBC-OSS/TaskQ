"""Cross-test isolation pins for the ``obs/_otel.py`` process-global caches.

The flake this file pins
------------------------
``tests/test_rt_worker_metric_cardinality.py`` failed once in a full xdist
suite (green isolated, green on the re-run) - the order-dependent signature
of process-global residue.  The mechanism, source-verified:

* The production prune family stamps the batch-size gauges on every batch,
  including an empty one (``worker/_leader_shared.py``:
  ``_record_prune_batch_size("prune"|"archive_expiry", ...)`` runs before
  the fetch), so any test that drives the real ``prune_terminal_jobs`` /
  ``archive_expiry_sweep`` path - or a leader whose ``_prune_loop`` /
  ``_archive_expiry_loop`` fired - writes ``"prune"`` / ``"archive_expiry"``
  into the process-global ``_sweep_batch_size_cache`` and leaves it there
  forever: nothing reset that cache between tests.
* The victim's batch-size cardinality test MERGES its eight production
  sweep names into that cache (``update_sweep_batch_size_cache`` merges,
  never replaces) and asserts strict key-set equality - a ninth residue
  key fails it.  Its ``sweep_success`` sibling pins its own cache per test;
  the batch-size test relied on nothing, and under xdist only the workers
  whose schedule put a prune-writing module first ever saw the failure.

The fix is the suite's established isolation doctrine (the autouse
``_reset_web_admin_caches`` family): every process-global in
``obs/_otel.py`` that a gauge observer reads is reset to construction
state before and after each test.  The polluter test below performs the
exact production writes; the entry-state test is the "next reader sees
clean state" pin; the reset-coverage test holds the reset function to
construction state for every gauge-read global.
"""

from __future__ import annotations

from uuid import UUID

import pytest

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq.queue_capacity import QueueCapacityPolicy
from taskq.testing.otel import (
    attribute_str,
    counter_data_points,
    reset_otel_gauge_caches,
    setup_meter,
)


async def test_prune_family_batch_size_stamps_are_process_global() -> None:
    """The polluter half: one real prune-family write lands in the
    process-global batch-size cache.

    These are the exact emitter calls ``prune_terminal_jobs`` /
    ``archive_expiry_sweep`` make via ``_record_prune_batch_size`` - a
    stamp is recorded before every batch, empty or not, so a single
    prune-driving test leaves both names in the cache for the rest of the
    process.  Asserting the write landed keeps this half honest about
    being the real write path, not a lookalike.
    """
    obs_mod.record_sweep_batch_size("prune", 250)
    obs_mod.record_sweep_batch_size("archive_expiry", 125)

    assert otel_mod._sweep_batch_size_cache["prune"] == 250  # pyright: ignore[reportPrivateUsage]  # Why: the cache is the state under test - same seam the cardinality tests read.
    assert otel_mod._sweep_batch_size_cache["archive_expiry"] == 125  # pyright: ignore[reportPrivateUsage]


def test_gauge_caches_are_at_construction_state_for_each_reader() -> None:
    """The victim half: whatever ran before this test, every process-global
    a gauge observer reads must be back at construction state when the
    next test starts.

    This is the flaky cardinality test's precondition made explicit and
    total - the batch-size cache specifically (the one the flake hit, via
    a merge-then-assert-equality read) and every sibling cache the same
    writer population can dirty.  It passes only if the between-tests
    reset exists.
    """
    assert otel_mod._queue_depth_cache == {}  # pyright: ignore[reportPrivateUsage]  # Why: the isolation invariant is the point of the test.
    assert otel_mod._stranded_jobs_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._reservation_slots_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_partition_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._keyed_reclaim_pending == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_success_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_success_monotonic_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_cadence_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_batch_size_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_batch_size_configured_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._leader_lease_expires_in_seconds_cache is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._jobs_by_status_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._actor_backlog_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._actor_oldest_pending_age_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._oldest_due_age_seconds == 0.0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._scheduled_count == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._running_lease_expired_count == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._heartbeat_consecutive_failures_count == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._disabled_schedules_count is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._failure_disabled_schedules_count is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_depth_by_status_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_utilization_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_paused_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_paused_age_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._cancel_pending_count is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._dead_letter_depth is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._dead_letter_oldest_age_seconds is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._dead_letter_prune_backlog_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._dead_letter_oldest_prune_eligible_age_seconds is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._wf_progress_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._slot_pool_occupancy_source is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._worker_queue_capacity_source is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_label_values == set()  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._cron_actor_label_values == set()  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._bucket_label_values == set()  # pyright: ignore[reportPrivateUsage]
    assert len(otel_mod._cron_failure_levels) == 0  # pyright: ignore[reportPrivateUsage]
    assert len(otel_mod._interrupted_releases) == 0  # pyright: ignore[reportPrivateUsage]


def test_reset_otel_gauge_caches_restores_construction_state() -> None:
    """The reset covers every process-global a gauge observer reads.

    Dirties each one through its public writer (the same call shape the
    loops use), resets, and asserts construction state - so a gauge cache
    added to ``obs/_otel.py`` without a reset entry fails here instead of
    resurfacing as the next order-dependent flake.
    """
    obs_mod.update_queue_depth_cache({"default": 5})
    obs_mod.record_sse_connection_opened("admin", "jobs")
    obs_mod.record_sse_listen_opened("jobs")
    obs_mod.update_stranded_jobs_cache({("orphan_actor", "no_actor_config"): 3})
    obs_mod.update_reservation_slots_cache({"bucket_a": 2})
    obs_mod.update_queue_partition_cache(
        {
            "default": obs_mod.QueuePartitionSample(
                active_partitions=1, saturated_partitions=0, held_slots=2
            )
        }
    )
    obs_mod.update_keyed_reclaim_pending(7)
    obs_mod.update_ratelimit_bucket_tokens_cache({("bucket_a", "token_bucket"): 1.5})
    obs_mod.record_sweep_success("wf_step_cache_retention", cadence_s=3600.0)
    obs_mod.record_sweep_batch_size("prune", 250)
    obs_mod.record_sweep_batch_size_configured("prune", 1000)
    obs_mod.record_leader_lease_expires_in_seconds("w1", 30.0)
    obs_mod.update_jobs_by_status_cache({"pending": 4})
    obs_mod.update_actor_backlog_cache({("actor_a", "default"): 9})
    obs_mod.update_actor_oldest_pending_age_cache({("actor_a", "default"): 12.0})
    obs_mod.update_oldest_due_age_cache(11.0)
    obs_mod.update_scheduled_count_cache(6)
    obs_mod.update_scheduled_horizon_cache(3600.0)
    obs_mod.update_chain_barriers_armed_cache(2, 30.0)
    obs_mod.update_terminal_hooks_backlog_cache({"failed": 1}, 60.0)
    obs_mod.update_jobs_retrying_cache({"actor_a": 2})
    obs_mod.update_jobs_retry_headroom_cache({"actor_a": 1})
    obs_mod.set_isolate_pool_source(_NeverIsolatePool())
    obs_mod.update_running_lease_expired_cache(2)
    obs_mod.update_heartbeat_consecutive_failures("w1", 3)
    obs_mod.update_disabled_schedules_count(1)
    obs_mod.update_failure_disabled_schedules_count(1)
    obs_mod.update_queue_depth_by_status_cache({("default", "pending"): 5})
    obs_mod.update_queue_utilization_cache({"default": 0.5})
    obs_mod.update_queue_paused_cache({"default": 1})
    obs_mod.update_queue_paused_age_cache({"default": 60.0})
    obs_mod.update_cancel_pending_cache(3)
    obs_mod.update_dead_letter_cache(4, 90.0)
    obs_mod.update_dead_letter_prune_backlog_cache({"ready": 2, "unverified": 1}, 3600.0)
    obs_mod.update_wf_progress_cache({("wf_probe", "blocked"): 2})
    otel_mod.set_slot_pool_occupancy_source(
        _NeverPool()  # pyright: ignore[reportArgumentType]  # Why: the gauge reads the source structurally; any object with the two read methods satisfies it.
    )
    capacity_policy = QueueCapacityPolicy.from_values(
        queues=["critical", "default"],
        max_concurrency=4,
        reserved={"critical": 1},
        weights={"critical": 1, "default": 1},
    )
    assert capacity_policy is not None
    obs_mod.set_worker_queue_capacity_source(_NeverOccupancySource(), capacity_policy)
    # The emitter-side process globals the cardinality tests pin per test
    # today - the same order-dependent class (a prior test's admissions
    # widen a later test's boundary), so they reset too.
    obs_mod.record_published_message("actor_a", "queue_a")
    obs_mod.record_cron_failure("actor_a", 1)
    obs_mod.record_ratelimit_refund_failure("sixtyfour:tenant-1", "redis", "TimeoutError")
    obs_mod.record_job_interrupted(
        "actor_a",
        held=False,
        job_id=UUID("00000000-0000-0000-0000-000000000001"),
        attempt=1,
        claim_epoch=1,
    )

    reset_otel_gauge_caches()

    assert otel_mod._ratelimit_bucket_tokens_cache == {}
    assert otel_mod._scheduled_horizon_seconds == 0.0
    assert otel_mod._chain_barriers_armed is None
    assert otel_mod._oldest_armed_barrier_age_s is None
    assert otel_mod._terminal_hooks_pending == {}
    assert otel_mod._oldest_unsettled_hook_age_s is None
    assert otel_mod._jobs_retrying_cache == {}
    assert otel_mod._jobs_retry_headroom_cache == {}
    assert otel_mod._isolate_pool_source is None
    assert otel_mod._queue_depth_cache == {}  # pyright: ignore[reportPrivateUsage]  # Why: the reset's completeness is the point of the test.
    assert otel_mod._sse_connections_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sse_listen_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_paused_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_paused_age_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._stranded_jobs_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._reservation_slots_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_partition_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._keyed_reclaim_pending == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_success_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_success_monotonic_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_cadence_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_batch_size_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._sweep_batch_size_configured_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._leader_lease_expires_in_seconds_cache is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._jobs_by_status_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._actor_backlog_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._actor_oldest_pending_age_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._oldest_due_age_seconds == 0.0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._scheduled_count == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._running_lease_expired_count == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._heartbeat_consecutive_failures_count == 0  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._disabled_schedules_count is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._failure_disabled_schedules_count is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_depth_by_status_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_utilization_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._cancel_pending_count is None  # pyright: ignore[reportPrivateUsage]  # Why: the reset's completeness is the point of the test.
    assert otel_mod._dead_letter_depth is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._dead_letter_oldest_age_seconds is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._dead_letter_prune_backlog_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._dead_letter_oldest_prune_eligible_age_seconds is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._wf_progress_cache == {}  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._slot_pool_occupancy_source is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._worker_queue_capacity_source is None  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._queue_label_values == set()  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._cron_actor_label_values == set()  # pyright: ignore[reportPrivateUsage]
    assert otel_mod._bucket_label_values == set()  # pyright: ignore[reportPrivateUsage]
    assert len(otel_mod._cron_failure_levels) == 0  # pyright: ignore[reportPrivateUsage]
    assert len(otel_mod._interrupted_releases) == 0  # pyright: ignore[reportPrivateUsage]


def test_reset_otel_gauge_caches_clears_bucket_label_admissions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Saturating the keyed-bucket label cap in one test must not collapse a
    later test's bucket label to ``_other_`` after ``reset_otel_gauge_caches``."""
    for i in range(otel_mod._MAX_BUCKET_LABEL_VALUES):  # pyright: ignore[reportPrivateUsage]
        obs_mod.record_ratelimit_refund_failure(f"sixtyfour:i-{i}", "redis", "TimeoutError")

    reset_otel_gauge_caches()

    reader = setup_meter(monkeypatch)
    obs_mod.record_ratelimit_refund_failure("sixtyfour:tenant-7", "redis", "TimeoutError")

    labels = [
        attribute_str((point.attributes or {})["bucket"])
        for point in counter_data_points(reader, "taskq.ratelimit.refund_failures")
    ]
    assert labels == ["sixtyfour:tenant-7"]


def test_reset_otel_gauge_caches_clears_interrupted_release_dedup_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deterministic claim identity recorded before reset must not be suppressed after reset."""
    claim_id = UUID("00000000-0000-0000-0000-000000000042")
    obs_mod.record_job_interrupted("alpha", held=True, job_id=claim_id, attempt=1, claim_epoch=1)

    reset_otel_gauge_caches()

    reader = setup_meter(monkeypatch)
    obs_mod.record_job_interrupted("alpha", held=True, job_id=claim_id, attempt=1, claim_epoch=1)

    points = counter_data_points(reader, "taskq.jobs.interrupted")
    assert len(points) == 1
    assert points[0].attributes == {"actor": "alpha", "hold": ">0"}
    assert points[0].value == 1


class _NeverPool:
    """Structural stand-in for the occupancy gauge's pool source."""

    def get_size(self) -> int:
        return 1

    def get_idle_size(self) -> int:
        return 0


class _NeverOccupancySource:
    """Structural stand-in for the queue-capacity gauge's registry source."""

    def occupancy_by_queue(self) -> dict[str, int]:
        return {"critical": 1}


class _NeverIsolatePool:
    """Structural stand-in for the isolated-process pool gauge's source."""

    def slot_state_counts(self) -> dict[str, int]:
        return {"busy": 1}
