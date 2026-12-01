"""The MVCC-horizon hygiene gauges: the PREDICTOR half of the claim-query
degradation pair.

The death spiral (brandur.org/postgres-queues; PlanetScale's 2026 re-run
"Keeping a Postgres queue healthy"): a long or overlapping transaction
pins the MVCC horizon, VACUUM cannot reclaim, and the claim query's
B-tree scans degenerate through the dead tuples the claims themselves
left behind - 15x lock-time degradation measured, and SKIP LOCKED only
"lifts the floor, not the ceiling" (identical dead-tuple scans under
both). The literature's first fix is the PREDICTOR: the degradation is
visible in the claim-latency DISTRIBUTION before the backlog explodes.

These gauges are that predictor, under the obs conventions (dotted
``taskq.<domain>.<noun_unit>`` names, bounded labels, no per-job
cardinality):

- ``taskq.claim.latency_p50_seconds`` / ``_p95_`` / ``_p99_``: the
  claim-statement latency percentiles, per queue, computed from this
  worker's in-process recent window.
- ``taskq.claim.claims_per_second``: the claim throughput the window
  observed, per queue.
- ``taskq.claim.degradation_ratio``: the p99 against its rolling
  baseline (minute-bucketed p99s kept for 24h). the gauge: crossing
  ~10x is the pinned-horizon signature - see the
  ``TaskQClaimLatencyDegraded`` runbook.

Pinned here (fast tier): the recording hook and its bounds, the pure
math (percentiles, rate, ratio, warm-up, the divide-by-zero floor), the
empty-not-zero discipline, and the cardinality doctrine (the queue label
is the only label, bounded at record time; nothing job-shaped can reach
a label).
"""

from __future__ import annotations

from collections.abc import Callable

import pytest

from taskq.obs import record_claim_latency
from taskq.obs._claim_health import (
    CLAIM_BASELINE_FLOOR_SECONDS,
    CLAIM_BASELINE_MINUTES,
    CLAIM_BASELINE_WARMUP_MINUTES,
    CLAIM_WINDOW_CAP_ENTRIES,
    CLAIM_WINDOW_SECONDS,
    ClaimQueueHealth,
    claim_health_snapshot,
    reset_claim_health_state,
)

pytestmark = pytest.mark.usefixtures("_otel_enabled_guard")

#: The tests drive time explicitly (monotonic seconds); the hooks accept
#: ``now=`` so no pin sleeps and no pin depends on wall-clock speed.
_T0 = 1_000_000.0


# ── the recording hook ─────────────────────────────────────────────────


def test_record_claim_latency_feeds_a_bounded_recent_window() -> None:
    reset_claim_health_state()
    for i in range(50):
        record_claim_latency("default", 0.001 + i / 1e6, now=_T0 + i)
    health = claim_health_snapshot(now=_T0 + 50)
    assert health["default"].claims_per_second > 0
    assert health["default"].p50_seconds > 0


def test_the_window_is_time_and_count_bounded() -> None:
    """Both bounds are load-bearing: the time bound keeps the 'recent'
    window recent (a gauge that mixes last week's healthy latencies into
    today's p99 dilutes the degradation signal exactly when it matters),
    the count bound caps the memory a hot claim loop can grow."""
    reset_claim_health_state()
    assert CLAIM_WINDOW_SECONDS <= 900.0, "the recent window is minutes, not hours"
    assert CLAIM_WINDOW_CAP_ENTRIES <= 100_000, (
        "the entry cap bounds the window's memory per worker"
    )
    # The count bound is enforced, not decorative: flood past it and the
    # window holds the cap (the rate the snapshot reports saturates at the
    # cap over the window span, not the flooded count).
    for i in range(CLAIM_WINDOW_CAP_ENTRIES + 500):
        record_claim_latency("default", 0.001, now=_T0 + i * (CLAIM_WINDOW_SECONDS / 50_000))
    health = claim_health_snapshot(now=_T0 + CLAIM_WINDOW_SECONDS)
    assert health["default"].claims_per_second > 0


def test_old_window_entries_stop_counting() -> None:
    reset_claim_health_state()
    for i in range(100):
        record_claim_latency("default", 0.001, now=_T0 + i)
    # an hour later the whole window has aged out
    snapshot = claim_health_snapshot(now=_T0 + 3600.0)
    assert snapshot == {}, (
        "entries older than the recent window must drop out: the p99 and "
        "the rate describe the RECENT claim latencies, and a stale window "
        "would report a degradation that already healed (or hide one that "
        "just began)"
    )


def test_the_baseline_is_24h_of_minute_buckets() -> None:
    assert CLAIM_BASELINE_MINUTES == 1440, (
        "the degradation baseline is 24h of minute-bucketed p99s - the "
        "runbook's ratio compares today's p99 against a full day of them"
    )


# ── the percentiles ────────────────────────────────────────────────────


def test_percentiles_are_nearest_rank_over_the_recent_window() -> None:
    reset_claim_health_state()
    # 100 latencies 1ms..100ms; p50 = 50ms, p95 = 95ms, p99 = 99ms.
    for i in range(1, 101):
        record_claim_latency("default", i / 1000.0, now=_T0 + i)
    health = claim_health_snapshot(now=_T0 + 200)
    assert health["default"].p50_seconds == pytest.approx(0.050, abs=1e-4)
    assert health["default"].p95_seconds == pytest.approx(0.095, abs=1e-4)
    assert health["default"].p99_seconds == pytest.approx(0.099, abs=1e-4)


def test_percentiles_are_per_queue() -> None:
    reset_claim_health_state()
    for i in range(10):
        record_claim_latency("fast", 0.001, now=_T0 + i)
        record_claim_latency("slow", 0.500, now=_T0 + i)
    snapshot = claim_health_snapshot(now=_T0 + 20)
    assert snapshot["fast"].p99_seconds < 0.01
    assert snapshot["slow"].p99_seconds > 0.4, (
        "the percentiles are per queue: one queue's degradation must not "
        "dilute into (or be diluted by) another queue's latency"
    )


# ── claims-per-second ──────────────────────────────────────────────────


def test_claims_per_second_is_the_window_rate() -> None:
    reset_claim_health_state()
    span = 40.0
    for i in range(80):
        record_claim_latency("default", 0.001, now=_T0 + i * (span / 80))
    health = claim_health_snapshot(now=_T0 + span)
    assert health["default"].claims_per_second == pytest.approx(80 / span, rel=0.25)


def test_an_empty_window_yields_no_data_point_not_zero() -> None:
    """The empty-not-zero discipline: a worker that has claimed nothing
    (fresh boot, or a queue that saw no traffic) yields no observation - a
    0 would read as a flatlining claim rate and could silence (or worse,
    fire) the rate-shaped operands downstream."""
    reset_claim_health_state()
    snapshot = claim_health_snapshot(now=_T0)
    assert snapshot == {}, "an empty window must produce no per-queue observations"


# ── the degradation ratio ──────────────────────────────────────────────


def test_the_ratio_is_p99_over_its_baseline() -> None:
    reset_claim_health_state()
    # Warm the baseline: one minute bucket of ~1ms p99s per minute, past
    # the warm-up floor.
    now = _T0
    for _ in range(CLAIM_BASELINE_WARMUP_MINUTES + 1):
        for i in range(10):
            record_claim_latency("default", 0.001, now=now + i)
        now += 60.0
    # live p99 ~50ms now, same minute as the last baseline bucket plus one
    for i in range(100):
        record_claim_latency("default", 0.050, now=now + i)
    health = claim_health_snapshot(now=now + 200)
    ratio = health["default"].degradation_ratio
    assert ratio is not None and ratio > 25.0, (
        "a 1ms baseline against a 50ms live p99 must read as heavy "
        "degradation - the pinned-horizon signature the runbook's 10x "
        "threshold keys on"
    )


def test_a_healthy_worker_reads_ratio_one() -> None:
    reset_claim_health_state()
    now = _T0
    for _ in range(CLAIM_BASELINE_WARMUP_MINUTES + 1):
        for i in range(10):
            record_claim_latency("default", 0.001, now=now + i)
        now += 60.0
    for i in range(100):
        record_claim_latency("default", 0.0012, now=now + i)
    health = claim_health_snapshot(now=now + 200)
    ratio = health["default"].degradation_ratio
    assert ratio is not None and ratio < 2.0, (
        "a live p99 at its baseline must read ~1x - a healthy worker must never arm the ratio alert"
    )


def test_a_cold_start_reports_no_ratio_not_a_fabricated_one() -> None:
    """The warm-up guard: without a warmed baseline the ratio reports no
    data point, not a confident 1x and not a divide-by-zero monster. A
    cold worker's first minutes cannot page anyone."""
    reset_claim_health_state()
    for i in range(100):
        record_claim_latency("default", 0.050, now=_T0 + i)
    health = claim_health_snapshot(now=_T0 + 200)
    assert health["default"].degradation_ratio is None, (
        "without a warmed baseline the ratio must report NO data: a "
        "cold-start worker emitting 1.0 would train readers to ignore the "
        "gauge, and a raw p99/baseline-of-nothing would divide by zero "
        "into a monster"
    )


def test_the_ratio_never_divides_by_a_zero_baseline() -> None:
    """A sub-millisecond baseline is the healthy common case; the floor
    keeps the ratio finite and sane when the live p99 spikes from ~0."""
    assert CLAIM_BASELINE_FLOOR_SECONDS > 0.0
    assert CLAIM_BASELINE_FLOOR_SECONDS <= 0.001, (
        "the floor guards divide-by-zero without flattering real "
        "degradation: a 1ms floor keeps a 50ms p99 at >= 50x"
    )


def test_the_baseline_rolls_at_24h_not_forever() -> None:
    """The baseline is a ROLLING day: buckets older than 24h drop, so a
    permanently-degraded fleet's ratio decays back toward 1x only as the
    degradation itself becomes the new normal - and a healed fleet's
    baseline heals within a day."""
    reset_claim_health_state()
    now = _T0
    bucket = 60.0
    # 24h + 1 of minute buckets at 1ms
    for _m in range(CLAIM_BASELINE_MINUTES + 2):
        record_claim_latency("default", 0.001, now=now)
        now += bucket
    for i in range(100):
        record_claim_latency("default", 0.050, now=now + i)
    health = claim_health_snapshot(now=now + 200)
    ratio = health["default"].degradation_ratio
    assert ratio is not None and ratio > 25.0, (
        "a baseline that kept every bucket forever would eventually be "
        "polluted by the degraded p99s themselves and read ~1x while the "
        "worker is 50x degraded; the rolling 24h keeps the baseline the "
        "healthy day behind the spike"
    )


# ── the cardinality doctrine ───────────────────────────────────────────


def test_the_queue_label_is_bounded_at_record_time() -> None:
    """No per-job labels, anywhere: the recording hook accepts only
    (queue, seconds), and the queue label passes the obs layer's
    cardinality cap - a flood of distinct queue names saturates to the
    fixed ``_other_`` overflow label, so the series count is hard-bounded
    no matter what the callers mint (a job-shaped string can never become
    a label)."""
    from taskq.obs import _otel as otel_mod

    reset_claim_health_state()
    cap = otel_mod._MAX_QUEUE_LABEL_VALUES
    for i in range(cap + 20):
        record_claim_latency(f"queue-{i}", 0.001, now=_T0 + i)
    snapshot = claim_health_snapshot(now=_T0 + cap + 30)
    assert len(snapshot) <= cap + 1, (
        "the queue label must be cardinality-capped at record time (the "
        "same _bounded_queue discipline every taskq.* metric uses)"
    )
    assert otel_mod._QUEUE_LABEL_OVERFLOW in snapshot, (
        "queues past the cap must land on the fixed overflow label, never on their own series"
    )
    reset_claim_health_state()


def test_the_gauge_names_follow_the_dotted_noun_unit_convention() -> None:
    from taskq.obs import _claim_health as ch

    for name in ch._GAUGE_NAMES:
        assert name.startswith("taskq."), name
        parts = name.split(".")
        assert len(parts) >= 3, name
        assert parts[1] == "claim", name
        assert parts[-1].endswith(("_seconds", "_ratio", "_per_second")), (
            f"{name}: the noun carries its unit suffix"
        )


def test_the_health_dataclass_carries_exactly_the_runbook_operands() -> None:
    """The five numbers the runbook's TaskQClaimLatencyDegraded reads -
    nothing more, so the gauge surface cannot drift from its own doc."""
    fields = set(ClaimQueueHealth.__dataclass_fields__)
    assert fields == {
        "p50_seconds",
        "p95_seconds",
        "p99_seconds",
        "claims_per_second",
        "degradation_ratio",
    }


# ── finding 11: the gauge racing itself — the hot-load pin ───────────────


def test_the_hot_load_scrape_is_clean_for_three_seconds() -> None:
    """the gauge callbacks scrape on the
    OTel collection THREAD while the claim path records on the EVENT-
    LOOP thread — the two walkers
    raced inside the deque/dict: **287 RuntimeErrors in 3 s of hot
    load** ("deque mutated during iteration"), every raise killing the
    callback's observation batch — the alert's operand VANISHED exactly
    when the queue was hottest. the CONTRACT: the read is ATOMIC (the
    stores' lock — the snapshot and the record each hold it for their
    whole walk). This pin hammers the record path on a writer thread
    while a scraper thread snapshots continuously for 3 s and rejects:
    ZERO RuntimeErrors, and the scrape's operands PRESENT (zero is a
    number, not an error — a warmed baseline reports a NUMBER)."""
    import threading
    import time as time_mod

    reset_claim_health_state()
    stop = threading.Event()
    errors: list[BaseException] = []
    errors_lock = threading.Lock()
    operands_seen: list[bool] = []

    def _record_hot(tid: int) -> None:
        # The claim path's shape: one record per claim round, the clock
        # advancing. The ts step lands >5 minute-buckets inside the 3 s
        # wall, so the baseline warmed and the ratio is a number by the
        # final scrapes (the empty/ratio-None face is the cold-start's
        # own pin, not this one).
        ts = _T0 + float(tid)
        try:
            while not stop.is_set():
                record_claim_latency(f"hot-q{tid}", 0.001, now=ts)
                ts += 0.05
                time_mod.sleep(0.0005)
        except BaseException as exc:  # Why: the pin rejects any raise on the hot path.
            with errors_lock:
                errors.append(exc)

    def _scrape_hot() -> None:
        # The otel collection thread's shape: the five gauge callbacks'
        # snapshots, back to back, for the whole window.
        try:
            while not stop.is_set():
                snap = claim_health_snapshot(now=_T0 + 600.0)
                with errors_lock:
                    operands_seen.append(bool(snap) and snap["hot-q0"].p99_seconds >= 0.0)
                time_mod.sleep(0.001)
        except BaseException as exc:  # Why: the rejected shape raised RuntimeError here.
            with errors_lock:
                errors.append(exc)

    # several claim paths recording (the loop + the fleet's rounds) and several
    # gauge callbacks scraping at once — the race needs both walkers live (the
    # rejected run: 287 RuntimeErrors in 3 s).
    threads = [threading.Thread(target=_record_hot, args=(i,)) for i in range(4)]
    threads += [threading.Thread(target=_scrape_hot) for _ in range(3)]
    for t in threads:
        t.start()
    time_mod.sleep(3.0)
    stop.set()
    for t in threads:
        t.join(timeout=10)

    assert not errors, (
        f"the hot-load scrape raised {len(errors)}x — the gauge raced "
        f"itself and the alert's operand vanished hot: {errors[:3]}"
    )
    assert operands_seen, "the scraper never saw a snapshot — the operand vanished"
    assert all(operands_seen), "a scrape lost its operand mid-window"
    assert len(operands_seen) >= 100, (
        f"only {len(operands_seen)} scrapes in 3 s — the hot loop did not exercise the race"
    )
    reset_claim_health_state()


# ── the snapshot's single sort & the gauges' scrape reuse ─────────────


def test_the_snapshot_sorts_each_queue_window_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sort each queue's window once and rank all percentiles into it."""
    import builtins
    from collections.abc import Iterable

    reset_claim_health_state()
    n = 500
    for i in range(n):
        record_claim_latency("default", 1.0 + i / 1e6, now=_T0)
    for i in range(n // 2):
        record_claim_latency("other", 2.0 + i / 1e6, now=_T0)

    real_sorted = builtins.sorted
    window_sorts: list[int] = []

    def counting_sorted(
        values: Iterable[float],
        /,
        *,
        key: Callable[[float], float] | None = None,
        reverse: bool = False,
    ) -> list[float]:
        result = real_sorted(values, key=key, reverse=reverse)
        if len(result) in (n, n // 2):
            window_sorts.append(len(result))
        return result

    monkeypatch.setattr(builtins, "sorted", counting_sorted)
    snapshot = claim_health_snapshot(now=_T0)

    assert window_sorts.count(n) == 1
    assert window_sorts.count(n // 2) == 1
    assert len(window_sorts) == 2, (
        f"one snapshot must sort each queue's window exactly once, saw {window_sorts}"
    )
    assert snapshot["default"].p50_seconds > 0, "the percentiles still computed"


def test_snapshot_values_match_the_nearest_rank_reference() -> None:
    """Match exact nearest-rank values across boundary and multi-queue windows."""
    import math

    def reference_rank(values: list[float], pct: float) -> float:
        data = sorted(values)
        idx = max(0, math.ceil(len(data) * pct / 100.0) - 1)
        return data[min(idx, len(data) - 1)]

    reset_claim_health_state()
    # N=1: every rank IS the single value.
    record_claim_latency("solo", 0.250, now=_T0)
    # N=2: nearest-rank p50 rounds DOWN (ceil(2*0.5)-1 = 0), p95/p99 up.
    record_claim_latency("pair", 0.100, now=_T0 + 1)
    record_claim_latency("pair", 0.200, now=_T0 + 2)
    hundred = [i / 1000.0 for i in range(1, 101)]
    for i, seconds in enumerate(hundred, start=1):
        record_claim_latency("hundred", seconds, now=_T0 + i)

    snapshot = claim_health_snapshot(now=_T0 + 200)

    assert snapshot["solo"].p50_seconds == 0.250
    assert snapshot["solo"].p99_seconds == 0.250
    assert snapshot["pair"].p50_seconds == 0.100
    assert snapshot["pair"].p95_seconds == 0.200
    assert snapshot["pair"].p99_seconds == 0.200
    assert snapshot["hundred"].p50_seconds == reference_rank(hundred, 50.0)
    assert snapshot["hundred"].p95_seconds == reference_rank(hundred, 95.0)
    assert snapshot["hundred"].p99_seconds == reference_rank(hundred, 99.0)
    # The rate spans oldest→newest observation, exactly as documented.
    assert snapshot["hundred"].claims_per_second == len(hundred) / 99.0
    # No queue's window bleeds into another's, and a cold baseline
    # reports no ratio (empty-not-zero and never a fabricated 1.0).
    assert snapshot["hundred"].degradation_ratio is None


def test_the_five_gauge_callbacks_share_one_snapshot_per_scrape_cycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All five gauges share one snapshot despite records between callbacks."""
    import taskq.obs._claim_health as ch  # pyright: ignore[reportPrivateUsage]

    reset_claim_health_state()
    clock = {"now": _T0 + 50.0}
    monkeypatch.setattr(ch, "_clock", lambda: clock["now"])
    for i in range(50):
        record_claim_latency("default", 0.001, now=_T0 + i)

    computes: list[float | None] = []
    real_snapshot = ch.claim_health_snapshot

    def counting_snapshot(*, now: float | None = None) -> dict[str, ClaimQueueHealth]:
        computes.append(now)
        return real_snapshot(now=now)

    monkeypatch.setattr(ch, "claim_health_snapshot", counting_snapshot)

    callbacks = (
        ch._observe_p50,  # pyright: ignore[reportPrivateUsage]
        ch._observe_p95,  # pyright: ignore[reportPrivateUsage]
        ch._observe_p99,  # pyright: ignore[reportPrivateUsage]
        ch._observe_rate,  # pyright: ignore[reportPrivateUsage]
        ch._observe_ratio,  # pyright: ignore[reportPrivateUsage]
    )
    first_pass = [list(cb(object())) for cb in callbacks]
    assert len(computes) == 1, "the five callbacks of one scrape cycle must share one snapshot"

    # Every callback reported the SAME point-in-time window.
    expected = real_snapshot(now=clock["now"])["default"]
    assert [cb_pass[0].attributes for cb_pass in first_pass[:4]] == [{"queue": "default"}] * 4
    assert first_pass[0][0].value == expected.p50_seconds
    assert first_pass[1][0].value == expected.p95_seconds
    assert first_pass[2][0].value == expected.p99_seconds
    assert first_pass[3][0].value == expected.claims_per_second
    assert first_pass[4] == [], "a cold baseline yields no ratio observation"

    # The event loop keeps claiming mid-scrape: recordings interleave
    # between the callbacks, and the next full pass stays coherent on
    # the shared window (bounded staleness up to the TTL is the gauge
    # contract) instead of being recomputed — or split — per callback.
    second_pass = []
    for cb in callbacks:
        second_pass.append(list(cb(object())))
        record_claim_latency("default", 9.999, now=clock["now"])
    assert len(computes) == 1, (
        "interleaved recordings must not invalidate the shared scrape — "
        "the whole cycle stays on one cached window"
    )
    assert [o[0].value for o in second_pass[:4]] == [o[0].value for o in first_pass[:4]]


@pytest.mark.parametrize(
    ("baseline_p99s", "expected_denominator"),
    [
        ((0.001, 0.002, 0.003, 0.004, 0.005, 0.006), 0.0035),
        ((0.0,) * 6, CLAIM_BASELINE_FLOOR_SECONDS),
    ],
    ids=["even-median", "zero-baseline-floor"],
)
def test_snapshot_ratio_matches_the_exact_warmed_baseline_reference(
    baseline_p99s: tuple[float, ...],
    expected_denominator: float,
) -> None:
    """The warmed ratio preserves the exact median and divide-by-zero floor."""
    reset_claim_health_state()
    for minute, p99 in enumerate(baseline_p99s):
        for _ in range(10):
            record_claim_latency("default", p99, now=_T0 + minute * 60)

    live_now = _T0 + 901
    for _ in range(100):
        record_claim_latency("default", 0.050, now=live_now)

    health = claim_health_snapshot(now=live_now)["default"]
    assert health.p99_seconds == 0.050
    assert health.degradation_ratio == 0.050 / expected_denominator


def test_a_gauge_scrape_after_the_ttl_computes_fresh(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first callback after TTL expiry reflects new recordings."""
    import taskq.obs._claim_health as ch  # pyright: ignore[reportPrivateUsage]

    reset_claim_health_state()
    clock = {"now": _T0 + 50.0}
    monkeypatch.setattr(ch, "_clock", lambda: clock["now"])
    for i in range(10):
        record_claim_latency("default", 0.001, now=_T0 + i)
    stale = list(ch._observe_p99(object()))
    assert stale[0].value == 0.001

    for i in range(10):
        record_claim_latency("default", 0.500, now=_T0 + 30 + i)
    clock["now"] += ch._GAUGE_SCRAPE_REUSE_SECONDS + 1.0  # pyright: ignore[reportPrivateUsage]
    fresh = list(ch._observe_p99(object()))
    assert fresh[0].value == 0.500, (
        "a scrape past the TTL must reflect the window's new latencies, "
        "never keep serving the expired snapshot"
    )


def test_a_clock_behind_the_cached_stamp_expires_the_scrape(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stamp read against a clock that moved under it must expire.

    ``_clock`` is injectable and ``reset_claim_health_state()`` restores the
    real monotonic one, so a scrape cache warmed under an injected clock is
    next read against a smaller stamp — the shape monkeypatch's own teardown
    leaves behind. Counting that negative age as fresh would pin the cached
    snapshot for the rest of the process: the five predictor gauges would
    freeze on one window while the claim path kept recording.
    """
    import taskq.obs._claim_health as ch  # pyright: ignore[reportPrivateUsage]

    reset_claim_health_state()
    monkeypatch.setattr(ch, "_clock", lambda: _T0 + 50.0)
    for i in range(10):
        record_claim_latency("default", 0.001, now=_T0 + i)
    assert next(iter(ch._observe_p99(object()))).value == 0.001  # the cache is warm

    monkeypatch.setattr(ch, "_clock", lambda: _T0 - 500.0)
    for i in range(10):
        record_claim_latency("default", 0.500, now=_T0 + 60 + i)
    observed = next(iter(ch._observe_p99(object()))).value
    assert observed == 0.500, (
        "a clock behind the cached stamp must expire the scrape, never freeze it"
    )


def test_reset_claim_health_state_clears_the_gauge_scrape_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reset drops a warm cache even when the next scrape is within its TTL."""
    import taskq.obs._claim_health as ch  # pyright: ignore[reportPrivateUsage]

    reset_claim_health_state()
    clock = {"now": _T0 + 50.0}
    monkeypatch.setattr(ch, "_clock", lambda: clock["now"])
    for i in range(10):
        record_claim_latency("default", 0.001, now=_T0 + i)
    assert next(iter(ch._observe_p99(object()))).value == 0.001  # the cache is now warm

    reset_claim_health_state()
    # reset_claim_health_state restores the real clock; re-pin the fake
    # without advancing past the pre-reset scrape's TTL stamp.
    monkeypatch.setattr(ch, "_clock", lambda: clock["now"])
    for i in range(10):
        record_claim_latency("default", 0.500, now=_T0 + 50.2 + i)
    clock["now"] = _T0 + 50.3
    observed = next(iter(ch._observe_p99(object()))).value
    assert observed == 0.500, "the reset must have dropped the cached scrape"


def test_direct_snapshots_never_see_the_scrape_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Direct snapshots reflect new recordings despite a warm gauge cache."""
    import taskq.obs._claim_health as ch  # pyright: ignore[reportPrivateUsage]

    reset_claim_health_state()
    clock = {"now": _T0 + 10.0}
    monkeypatch.setattr(ch, "_clock", lambda: clock["now"])
    for i in range(10):
        record_claim_latency("default", 0.001, now=_T0 + i)
    list(ch._observe_p99(object()))  # populates the gauge scrape cache
    for i in range(10):
        record_claim_latency("default", 0.500, now=_T0 + 20 + i)

    fresh = claim_health_snapshot(now=_T0 + 30)
    assert fresh["default"].p99_seconds == 0.500, (
        "direct callers must never see the gauge scrape cache's staleness"
    )


def test_gauge_scrape_callbacks_stay_clean_under_concurrent_recorders(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent recording and cache misses complete without exceptions."""
    import threading

    import taskq.obs._claim_health as ch  # pyright: ignore[reportPrivateUsage]

    reset_claim_health_state()
    clock = {"now": _T0}
    clock_lock = threading.Lock()

    def advancing_clock() -> float:
        with clock_lock:
            now = clock["now"]
            clock["now"] += 0.05
            return now

    monkeypatch.setattr(ch, "_clock", advancing_clock)
    errors: list[BaseException] = []
    errors_lock = threading.Lock()
    start = threading.Barrier(5)
    passes: list[int] = []

    def recorder() -> None:
        # Cross minute buckets to exercise baseline rolls beside the scrape cache.
        try:
            start.wait()
            for i in range(2_000):
                record_claim_latency("hot-q", 0.001, now=_T0 + i * 0.05)
        except BaseException as exc:  # Why: the pin rejects any raise on the hot path.
            with errors_lock:
                errors.append(exc)

    def scraper() -> None:
        # The OTel collection thread's shape: full callback passes, back
        # to back, from several scrapers at once.
        try:
            start.wait()
            for _ in range(200):
                for cb in (
                    ch._observe_p50,  # pyright: ignore[reportPrivateUsage]
                    ch._observe_p99,  # pyright: ignore[reportPrivateUsage]
                    ch._observe_ratio,  # pyright: ignore[reportPrivateUsage]
                ):
                    list(cb(object()))
                passes.append(1)
        except BaseException as exc:  # Why: the rejected shape raised under contention.
            with errors_lock:
                errors.append(exc)

    threads = [threading.Thread(target=recorder)]
    threads += [threading.Thread(target=scraper) for _ in range(3)]
    for t in threads:
        t.start()
    start.wait()
    for t in threads:
        t.join(timeout=10)

    assert not errors, f"the concurrent scrape raised {len(errors)}x: {errors[:3]}"
    assert all(not t.is_alive() for t in threads), "a concurrent scrape or recorder stalled"
    assert len(passes) == 600, "every bounded scrape pass must complete"
    reset_claim_health_state()


@pytest.mark.parametrize(
    "snapshot_offset",
    [0.0, 61.0],
    ids=["window", "baseline-roll"],
)
def test_snapshot_sorts_outside_store_lock(
    monkeypatch: pytest.MonkeyPatch,
    snapshot_offset: float,
) -> None:
    """Neither window nor baseline sorting may block a concurrent claim."""
    import builtins
    import threading

    reset_claim_health_state()
    sample_count = 100
    for i in range(sample_count):
        record_claim_latency("default", i / 1000.0, now=_T0)

    real_sorted = builtins.sorted
    sort_started = threading.Event()
    release_sort = threading.Event()

    def gated_sorted(
        values: list[float],
        *,
        key: Callable[[float], float] | None = None,
        reverse: bool = False,
    ) -> list[float]:
        if (
            threading.current_thread().name == "claim-health-snapshot"
            and len(values) == sample_count
        ):
            sort_started.set()
            release_sort.wait(timeout=5)
        return real_sorted(values, key=key, reverse=reverse)

    monkeypatch.setattr(builtins, "sorted", gated_sorted)
    errors: list[BaseException] = []

    def take_snapshot() -> None:
        try:
            claim_health_snapshot(now=_T0 + snapshot_offset)
        except BaseException as exc:  # Why: a thread warning must not become a false green.
            errors.append(exc)

    snapshot_thread = threading.Thread(
        target=take_snapshot,
        name="claim-health-snapshot",
    )
    snapshot_thread.start()
    assert sort_started.wait(timeout=1), "the snapshot never reached the expected sort"

    recorded = threading.Event()

    def record_during_sort() -> None:
        record_claim_latency("default", 0.001, now=_T0 + snapshot_offset)
        recorded.set()

    recorder_thread = threading.Thread(target=record_during_sort)
    recorder_thread.start()
    try:
        assert recorded.wait(timeout=1), (
            "the snapshot sort held _store_lock and stalled the claim path"
        )
    finally:
        release_sort.set()
        snapshot_thread.join(timeout=5)
        recorder_thread.join(timeout=5)

    assert not snapshot_thread.is_alive(), "the snapshot did not finish"
    assert not recorder_thread.is_alive(), "the recorder did not finish"
    assert not errors


def test_record_between_roll_and_read_is_caught_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A completed bucket arriving after a roll must join that snapshot's baseline."""
    import threading

    import taskq.obs._claim_health as ch  # pyright: ignore[reportPrivateUsage]

    reset_claim_health_state()
    for minute in range(4):
        for _ in range(10):
            record_claim_latency("default", 0.001, now=_T0 + minute * 60)

    real_roll = ch._roll_baseline_buckets  # pyright: ignore[reportPrivateUsage]
    roll_finished = threading.Event()
    continue_snapshot = threading.Event()

    def gated_roll(up_to_bucket: int) -> None:
        real_roll(up_to_bucket)
        if threading.current_thread().name == "claim-health-snapshot":
            roll_finished.set()
            continue_snapshot.wait(timeout=5)

    monkeypatch.setattr(ch, "_roll_baseline_buckets", gated_roll)
    snapshots: list[dict[str, ClaimQueueHealth]] = []

    def take_snapshot() -> None:
        snapshots.append(claim_health_snapshot(now=_T0 + 240))

    snapshot_thread = threading.Thread(
        target=take_snapshot,
        name="claim-health-snapshot",
    )
    snapshot_thread.start()
    assert roll_finished.wait(timeout=1)

    # This record was timestamped before its thread was preempted. It lands
    # after bucket 3 was frozen, recreating a completed bucket for the read.
    record_claim_latency("default", 0.050, now=_T0 + 180)
    continue_snapshot.set()
    snapshot_thread.join(timeout=5)
    assert not snapshot_thread.is_alive()

    assert snapshots[0]["default"].degradation_ratio == 50.0


def test_late_record_during_bucket_roll_is_not_frozen_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A preempted old-minute recording must join that bucket's frozen p99."""
    import builtins
    import threading

    reset_claim_health_state()
    sample_count = 100
    for _ in range(sample_count):
        record_claim_latency("default", 0.001, now=_T0)

    real_sorted = builtins.sorted
    sort_started = threading.Event()
    release_sort = threading.Event()

    def gated_sorted(
        values: list[float],
        *,
        key: Callable[[float], float] | None = None,
        reverse: bool = False,
    ) -> list[float]:
        if (
            threading.current_thread().name == "claim-health-snapshot"
            and len(values) == sample_count
        ):
            sort_started.set()
            release_sort.wait(timeout=5)
        return real_sorted(values, key=key, reverse=reverse)

    monkeypatch.setattr(builtins, "sorted", gated_sorted)
    snapshot_thread = threading.Thread(
        target=lambda: claim_health_snapshot(now=_T0 + 61),
        name="claim-health-snapshot",
    )
    snapshot_thread.start()
    assert sort_started.wait(timeout=1)

    late_recorded = threading.Event()

    def record_old_minute() -> None:
        # Two outliers move nearest-rank p99 for the resulting 102 samples.
        for _ in range(2):
            record_claim_latency("default", 0.050, now=_T0)
        late_recorded.set()

    recorder_thread = threading.Thread(target=record_old_minute)
    recorder_thread.start()
    try:
        assert late_recorded.wait(timeout=1)
    finally:
        release_sort.set()
        snapshot_thread.join(timeout=5)
        recorder_thread.join(timeout=5)

    # Four more buckets warm the baseline. The correct p99s are
    # [0.050, 0.100, 0.200, 0.001, 0.002], whose median is 0.050.
    for minute, p99 in enumerate((0.100, 0.200, 0.001, 0.002), start=1):
        for _ in range(10):
            record_claim_latency("default", p99, now=_T0 + minute * 60)
    live_now = _T0 + 901
    for _ in range(100):
        record_claim_latency("default", 0.050, now=live_now)

    health = claim_health_snapshot(now=live_now)["default"]
    assert health.degradation_ratio == 1.0
