"""The claim-query health gauges: the MVCC-horizon degradation PREDICTOR.

The death spiral (brandur.org/postgres-queues; PlanetScale's 2026
re-run): a long or overlapping transaction pins the MVCC horizon, VACUUM
cannot reclaim, and the claim query's B-tree scans degenerate through
dead tuples - 15x lock-time degradation measured, identical under SKIP
LOCKED. The literature's first remedy is the PREDICTOR: the degradation
shows in the claim-latency distribution before the backlog explodes.

What this module computes, per queue, from THIS worker's own claim
latencies (each worker is the sole authority over its own series - the
same demotion-independence the backlog detectors claim for themselves,
and unlike the leader's SQL samplers there is no query here to fail, so
no sampler-timeout surface either):

- the recent window's p50/p95/p99 (``taskq.claim.latency_p{50,95,99}_seconds``);
- the window's claim rate (``taskq.claim.claims_per_second``);
- the gauge: ``taskq.claim.degradation_ratio`` - the live p99 against a
  rolling 24h baseline of minute-bucketed p99s. Crossing ~10x is the
  pinned-horizon signature; the ``TaskQClaimLatencyDegraded`` alert and
  its runbook key on it.

Architecture: the claim path calls :func:`record_claim_latency` (one
append per claim round, bounded on both axes); the Prometheus/OTel
observable-gauge callbacks scrape at SCRAPE time (a pull, not a sampler
loop - nothing to gate on leadership). The five gauge callbacks share
one snapshot per scrape cycle through a short-TTL cache; direct callers
of :func:`claim_health_snapshot` always compute freshly. The
cardinality doctrine holds: the queue label is the only label, bounded
at record time; nothing job-shaped reaches a label.

All windows are bounded and the empty-not-zero discipline holds: a
worker that has claimed nothing yields no observations, and a
cold-start worker yields no RATIO (never a fabricated 1.0).
"""

from __future__ import annotations

import math
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Final

from opentelemetry.metrics import Observation

from taskq.obs._otel import bounded_queue_label, get_meter, otel_enabled

__all__ = [
    "CLAIM_BASELINE_FLOOR_SECONDS",
    "CLAIM_BASELINE_MINUTES",
    "CLAIM_BASELINE_WARMUP_MINUTES",
    "CLAIM_WINDOW_CAP_ENTRIES",
    "CLAIM_WINDOW_SECONDS",
    "ClaimQueueHealth",
    "claim_health_snapshot",
    "record_claim_latency",
    "reset_claim_health_state",
]

CLAIM_WINDOW_SECONDS: Final[float] = 600.0
"""The recent window: ten minutes of this worker's claim latencies.

The percentiles and the rate describe the RECENT claim path only; a
window that kept everything forever would dilute today's degradation
into last week's healthy latencies exactly when the signal matters."""

CLAIM_WINDOW_CAP_ENTRIES: Final[int] = 20_000
"""Absolute entry cap on the recent window (memory, not statistics).

At the notify-wake ceiling (~20 claim rounds/s) this is ~16 minutes of
hot traffic, comfortably above the 10-minute time bound; a faster loop
trades window coverage for bounded memory."""

CLAIM_BASELINE_MINUTES: Final[int] = 1440
"""The degradation baseline: 24h of minute-bucketed p99s (rolling)."""

CLAIM_BASELINE_WARMUP_MINUTES: Final[int] = 5
"""Baseline buckets required before the ratio reports at all.

A cold-start worker has no "before" to degrade from; a ratio computed
against one thin bucket is noise. Below the floor the ratio reports NO
data point - never a fabricated 1.0 readers learn to ignore."""

CLAIM_BASELINE_FLOOR_SECONDS: Final[float] = 1e-4
"""Divide-by-zero guard: the baseline median never divides below this.

0.1ms keeps healthy sub-millisecond claims' ratios finite without
flattering real degradation (a 50ms p99 over a floored baseline still
reads >= 50x)."""


@dataclass(frozen=True, slots=True)
class ClaimQueueHealth:
    """One queue's claim-health view - exactly the runbook's operands."""

    p50_seconds: float
    p95_seconds: float
    p99_seconds: float
    claims_per_second: float
    #: Live p99 / rolling 24h baseline p99; ``None`` before the baseline
    #: has warmed (never a fabricated 1.0).
    degradation_ratio: float | None


# ── the bounded stores ─────────────────────────────────────────────────

# the record path runs on the event-loop thread; the observable-gauge callbacks
# run on the OTel SDK's collection thread. Both walk ``_window`` (a deque —
# cross-thread mutation during iteration raises ``RuntimeError: deque mutated
# during iteration``) and both roll/read ``_baseline`` (the same race, deque
# and dict). The measured shape: 287 RuntimeErrors in 3 s of hot load — every
# raise kills the callback's observation batch, so the alert's operand (the
# degradation ratio, the p99s) vanished exactly when the queue was hottest. The
# read is atomic: every store touch holds ``_store_lock``; the percentiles'
# math runs on the COPY taken under it. Zero is a number, not an error — a
# raced read never trades a number for a raise.
_store_lock = threading.Lock()
# Serialize copy/freeze pairs while sorting outside the store lock. New-bucket
# recordings try this lock non-blockingly and defer a busy roll to the next read.
_baseline_roll_lock = threading.Lock()

# (monotonic_ts, queue, seconds), oldest first; trimmed by time and count.
_window: deque[tuple[float, str, float]] = deque()
# Minute bucket -> latencies of the bucket currently being filled; on the
# bucket roll its p99 freezes into _baseline. Single current-bucket buffer
# keeps the baseline's memory at O(buckets), never O(entries).
_current_bucket: dict[tuple[int, str], list[float]] = {}
_baseline: dict[str, deque[tuple[int, float]]] = {}
# The record-time clock; tests inject a monotonic value instead of sleeping.
_clock: Callable[[], float] = time.monotonic


def reset_claim_health_state() -> None:
    """Drop every recorded latency (and any cached scrape — test
    isolation must never leak a prior test's scrape into the next)."""
    global _clock, _scrape_cache
    with _scrape_lock:
        _scrape_cache = None
        with _baseline_roll_lock, _store_lock:
            _window.clear()
            _current_bucket.clear()
            _baseline.clear()
        _clock = time.monotonic


def record_claim_latency(queue: str, seconds: float, *, now: float | None = None) -> None:
    """Record one claim statement's latency (the wiring site is the
    dispatch helper, success or failure - a failed claim round is still a
    latency the queue paid).

    The queue label is bounded here, at record time - the same
    ``_bounded_queue`` discipline every ``taskq.*`` metric uses; a
    payload-shaped string can never become a label.
    """
    if not otel_enabled():
        return
    ts = now if now is not None else _clock()
    q = bounded_queue_label(queue)
    # The store lock covers only mutation; bucket sorting never holds it.
    with _store_lock:
        _window.append((ts, q, seconds))
        # The count cap trims oldest-first; the time trim happens at read.
        while len(_window) > CLAIM_WINDOW_CAP_ENTRIES:
            _window.popleft()
        # Baseline bucket fill: minute buckets keyed on the recording clock.
        bucket = int(ts // 60.0)
        key = (bucket, q)
        lat = _current_bucket.get(key)
        roll_baseline = lat is None
        if lat is None:
            lat = _current_bucket.setdefault(key, [])
        lat.append(seconds)

    # Never let a scrape's bucket sort stall a new-bucket recording. A deferred
    # roll is caught up by the next snapshot before it reads the baseline.
    if roll_baseline and _baseline_roll_lock.acquire(blocking=False):
        try:
            _roll_baseline_buckets(bucket)
        finally:
            _baseline_roll_lock.release()


def _roll_baseline_buckets(up_to_bucket: int) -> None:
    """Freeze completed buckets; the caller holds ``_baseline_roll_lock``."""
    while True:
        with _store_lock:
            completed = [
                (bucket, q, list(lat))
                for (bucket, q), lat in _current_bucket.items()
                if bucket < up_to_bucket
            ]
            if not completed:
                _prune_baseline(up_to_bucket)
                return

        frozen = [(bucket, q, _percentile(lat, 99.0)) for bucket, q, lat in completed]
        with _store_lock:
            # A late record to an old bucket invalidates its copied percentile;
            # retry that copy rather than freezing a partial bucket.
            if any(len(_current_bucket[(bucket, q)]) != len(lat) for bucket, q, lat in completed):
                continue
            for bucket, q, p99 in frozen:
                _freeze_bucket(q, bucket, p99)
                _current_bucket.pop((bucket, q))
            _prune_baseline(up_to_bucket)
            return


def _prune_baseline(up_to_bucket: int) -> None:
    """Rolling 24h: drop buckets that fell out of the day. A minute the
    worker recorded NOTHING in never existed - the baseline is sparse, so
    gaps read as absent, not zero."""
    cutoff = up_to_bucket - CLAIM_BASELINE_MINUTES
    for buckets in _baseline.values():
        while buckets and buckets[0][0] < cutoff:
            buckets.popleft()


def _freeze_bucket(q: str, bucket: int, p99: float) -> None:
    buckets = _baseline.setdefault(q, deque())
    buckets.append((bucket, p99))
    while len(buckets) > CLAIM_BASELINE_MINUTES:
        buckets.popleft()


def _nearest_rank(sorted_values: list[float], pct: float) -> float:
    """Nearest-rank percentile over an ALREADY-SORTED list: the value at
    rank ceil(N * pct/100).

    (The dispatch benchmark's ``int(N * pct/100)`` truncation answers
    data[idx] one past the rank for these 100-value windows; the
    ceil-minus-one form is the textbook nearest-rank.)
    """
    if not sorted_values:
        return 0.0
    idx = max(0, math.ceil(len(sorted_values) * pct / 100.0) - 1)
    return sorted_values[min(idx, len(sorted_values) - 1)]


def _percentile(values: Iterable[float], pct: float) -> float:
    return _nearest_rank(sorted(values), pct)


# ── the snapshot ───────────────────────────────────────────────────────


def claim_health_snapshot(*, now: float | None = None) -> dict[str, ClaimQueueHealth]:
    """Per-queue claim health over the recent window, at *now*.

    Pure read: trims nothing the next record wouldn't, yields NOTHING for
    a queue with no window entries (empty, not zero — a
    scrape of an idle worker produces no data points, never zeros).

    The atomic read: every store touch — the window walk, the baseline
    roll's copy and its commit, and the baseline read — holds
    ``_store_lock``, so the OTel collection thread's scrape cannot
    interleave with the event loop's records inside a deque/dict
    iteration (the measured 287-RuntimeErrors-in-3s race). The O(N log N)
    sorting runs OUTSIDE the lock on the copied latencies — a scrape
    never stalls the record path — and each queue's window is sorted
    exactly once per snapshot; all three percentiles rank into that one
    ordering.
    """
    ts = now if now is not None else _clock()
    cutoff = ts - CLAIM_WINDOW_SECONDS
    by_queue: dict[str, list[float]] = {}
    oldest: dict[str, float] = {}
    newest: dict[str, float] = {}
    # Keep each snapshot's roll and read ordered against other snapshots. The
    # roll copies under _store_lock but sorts outside it; recording never waits
    # for this lock, deferring its own roll when a snapshot is busy.
    with _baseline_roll_lock:
        while True:
            up_to_bucket = int(ts // 60.0)
            _roll_baseline_buckets(up_to_bucket)
            with _store_lock:
                # A preempted recording can add an old bucket after the roll.
                # Retry before reading so its window and baseline stay coherent.
                if any(bucket < up_to_bucket for bucket, _q in _current_bucket):
                    continue
                for entry_ts, q, seconds in _window:
                    if entry_ts < cutoff:
                        continue
                    by_queue.setdefault(q, []).append(seconds)
                    if q not in oldest or entry_ts < oldest[q]:
                        oldest[q] = entry_ts
                    if q not in newest or entry_ts > newest[q]:
                        newest[q] = entry_ts

                baseline_p99s: dict[str, list[float]] = {
                    q: [p for _, p in _baseline[q]] for q in by_queue if q in _baseline
                }
                break

    out: dict[str, ClaimQueueHealth] = {}
    for q, lat in by_queue.items():
        ranked = sorted(lat)
        p99 = _nearest_rank(ranked, 99.0)
        span = max(newest[q] - oldest[q], 1.0)
        out[q] = ClaimQueueHealth(
            p50_seconds=_nearest_rank(ranked, 50.0),
            p95_seconds=_nearest_rank(ranked, 95.0),
            p99_seconds=p99,
            claims_per_second=len(lat) / span,
            degradation_ratio=_degradation_ratio(p99, baseline_p99s.get(q, [])),
        )
    return out


def _degradation_ratio(live_p99: float, baseline_p99s: list[float]) -> float | None:
    """Live p99 / the median of the rolling-24h baseline p99s; ``None``
    before the baseline has the warm-up floor of buckets."""
    if len(baseline_p99s) < CLAIM_BASELINE_WARMUP_MINUTES:
        return None
    ranked = sorted(baseline_p99s)
    mid = len(ranked) // 2
    median = ranked[mid] if len(ranked) % 2 else (ranked[mid - 1] + ranked[mid]) / 2.0
    return live_p99 / max(median, CLAIM_BASELINE_FLOOR_SECONDS)


# ── the gauge scrape reuse cache ──────────────────────────────────────

# Five callbacks in one OTel collect() pass share one snapshot behind a
# short monotonic TTL. Recording deliberately does not invalidate it:
# records interleave between callbacks and must not split their window.
# Direct snapshots bypass this one-slot cache; reset clears it.
_GAUGE_SCRAPE_REUSE_SECONDS: Final[float] = 0.5

# Compute-on-miss is serialized. Lock order is always ``_scrape_lock`` ->
# ``_baseline_roll_lock`` -> ``_store_lock``, never the reverse.
_scrape_lock = threading.Lock()
_scrape_cache: tuple[float, dict[str, ClaimQueueHealth]] | None = None


def _gauges_scrape_snapshot() -> dict[str, ClaimQueueHealth]:
    """The gauge callbacks' snapshot: computed at most once per TTL
    window and shared across the five callbacks of a scrape cycle."""
    global _scrape_cache
    with _scrape_lock:
        cached = _scrape_cache
        if cached is not None:
            age = _clock() - cached[0]
            # A negative age means the clock moved under the stamp (``_clock``
            # is injectable and reset restores the real monotonic one). Read as
            # fresh, it would pin that snapshot for the rest of the process and
            # the five predictor gauges would stop moving.
            if 0.0 <= age < _GAUGE_SCRAPE_REUSE_SECONDS:
                return cached[1]
        snapshot = claim_health_snapshot()
        _scrape_cache = (_clock(), snapshot)
        return snapshot


# ── the gauges ─────────────────────────────────────────────────────────

_GAUGE_NAMES: Final[tuple[str, ...]] = (
    "taskq.claim.latency_p50_seconds",
    "taskq.claim.latency_p95_seconds",
    "taskq.claim.latency_p99_seconds",
    "taskq.claim.claims_per_second",
    "taskq.claim.degradation_ratio",
)


def _observe_p50(options: object) -> Iterable[Observation]:
    for q, h in _gauges_scrape_snapshot().items():
        yield Observation(h.p50_seconds, {"queue": q})


def _observe_p95(options: object) -> Iterable[Observation]:
    for q, h in _gauges_scrape_snapshot().items():
        yield Observation(h.p95_seconds, {"queue": q})


def _observe_p99(options: object) -> Iterable[Observation]:
    for q, h in _gauges_scrape_snapshot().items():
        yield Observation(h.p99_seconds, {"queue": q})


def _observe_rate(options: object) -> Iterable[Observation]:
    for q, h in _gauges_scrape_snapshot().items():
        yield Observation(h.claims_per_second, {"queue": q})


def _observe_ratio(options: object) -> Iterable[Observation]:
    for q, h in _gauges_scrape_snapshot().items():
        # Warm-up guard: None yields no data point, never a fabricated 1.0.
        if h.degradation_ratio is not None:
            yield Observation(h.degradation_ratio, {"queue": q})


get_meter().create_observable_gauge(
    name="taskq.claim.latency_p50_seconds",
    description=(
        "This worker's claim-statement latency p50 over the recent "
        "window, per queue. The claim path's own distribution view - the "
        "degradation shows here before the backlog explodes."
    ),
    unit="s",
    callbacks=[_observe_p50],
)
get_meter().create_observable_gauge(
    name="taskq.claim.latency_p95_seconds",
    description=(
        "This worker's claim-statement latency p95 over the recent "
        "window, per queue. taskq.dispatch.duration's histogram carries "
        "the same signal as a histogram; this gauge exists so the "
        "degradation-ratio operands are directly scrapeable without "
        "histogram_quantile."
    ),
    unit="s",
    callbacks=[_observe_p95],
)
get_meter().create_observable_gauge(
    name="taskq.claim.latency_p99_seconds",
    description=(
        "This worker's claim-statement latency p99 over the recent "
        "window, per queue - the numerator of the degradation ratio."
    ),
    unit="s",
    callbacks=[_observe_p99],
)
get_meter().create_observable_gauge(
    name="taskq.claim.claims_per_second",
    description=(
        "This worker's claim throughput over the recent window, per "
        "queue. Read beside the degradation ratio: a rising ratio with a "
        "collapsing rate is a claim path about to stall (the death "
        "spiral's last visible stage); a rising ratio with a steady rate "
        "is headroom still being spent."
    ),
    unit="1",
    callbacks=[_observe_rate],
)
get_meter().create_observable_gauge(
    name="taskq.claim.degradation_ratio",
    description=(
        "The live claim-latency p99 against its rolling 24h baseline "
        "(minute-bucketed p99s), per queue. ~10x is the pinned-MVCC-"
        "horizon signature: a long transaction is holding VACUUM off and "
        "the claim query's scan is degenerating through dead tuples. "
        "Runbook: TaskQClaimLatencyDegraded. Reports no data until the "
        "baseline has warmed (5 minutes), never a fabricated 1.0."
    ),
    unit="1",
    callbacks=[_observe_ratio],
)
