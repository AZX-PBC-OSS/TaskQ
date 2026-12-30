"""The ``taskq doctor`` analysis engine: the finding families.

Every function here is pure analysis — a :class:`DoctorContext` in, report
lines out. Nothing in this module touches Typer, a connection, or any CLI
state: the bounded asyncpg reads live in :mod:`taskq.doctor.fetchers`, the
``typer.echo`` rendering in :mod:`taskq.doctor.render`, and
:class:`DoctorContext` is the one structured input that replaces what used to
be a fifteen-argument call.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Final, cast

from dotenvmodel import DotEnvConfig, UnknownEnvVar, find_unknown_env_vars

from taskq.actor import ActorRef
from taskq.actor_config_ops import ActorConfigRow
from taskq.doctor.pg_engine import PgEngineSnapshot, pg_engine_findings
from taskq.insights import INSIGHTS_WINDOWS, StrandedActorJobs
from taskq.queue_retirement import QueueRetirementStatus
from taskq.settings import OIDCSettings, SAMLSettings, TaskQSettings, WorkerSettings
from taskq.timescale import STORAGE_MODE_SUMMARY, StorageMode
from taskq.worker._stall_tally import remedy_for_kind
from taskq.worker.queue_ops import QueueRow

# ── Doctor's operational-insight families ──────────────────────────────
#
# Every threshold below is derived in place, and each derivation is the
# same three-part argument: what the metric honestly measures, what the
# confound is, and why the number sits past the confound.  The families
# read the already-merged taskq.insights statements — pure SELECTs, so
# the read-only contract holds family by family.

#: The window every insights read runs over, and the label the findings
#: quote.  Derivation: 24h spans one full diurnal traffic cycle — the
#: shortest window that cannot mistake a nightly lull for a fleet to
#: shrink — while staying far inside the default 30-day prune retention,
#: so both union tiers (live + archive) can answer every statement.  It
#: is a member of the insights layer's own closed window set
#: (INSIGHTS_WINDOWS), not a doctor-private value the docs cannot
#: reproduce.
DOCTOR_INSIGHTS_WINDOW: Final[timedelta] = INSIGHTS_WINDOWS["24h"]

#: starved: the utilization (due depth / effective capacity) above which
#: the imbalance family reports.  Derivation: effective capacity is the
#: jobs one claim wave can absorb (sum(max_concurrent) over the actors
#: routed to the queue x live workers).  Crossing 1.0 means more due work
#: than one wave — but any enqueue burst crosses 1.0 transiently, and the
#: dispatcher is built to absorb exactly that.  2.0 means the queue still
#: holds a full second wave after the first drains entirely: a burst that
#: size is a fleet too small for its arrival rate.  The number is also
#: the lever's own granularity — one added worker (or one max_concurrent
#: step) adds exactly one wave of capacity — so a 2x finding is one
#: lever away from resolved.
_IMBALANCE_UTILIZATION_HIGH: Final[float] = 2.0

#: starved (strand arm): the oldest due job's age must exceed the
#: queue's own p95 wait by this factor.  Derivation: the p95 wait is
#: computed over the same window the pathological depth would inflate —
#: a burst raises the p95 with the depth, so a factor arm is what
#: survives that confound.  4x the tail means the row has outlived the
#: entire observed distribution including its tail by a full factor: 95%
#: of the queue's recent deliveries waited less than a quarter of this
#: row's age, which no reading of the same window calls healthy.
_IMBALANCE_STRAND_FACTOR: Final[float] = 4.0

#: The family-wide persistence floor: the oldest due job must have waited
#: this long before any depth-derived verdict may rest on the snapshot.
#: Derivation: the floor is twice the 30s ``admin_worker_liveness_seconds``
#: default, the window in which a claim issued before the snapshot can still
#: land — so a depth younger than the floor is a burst the fleet may clear
#: before the report is read.  It gates the utilization arm and the drain
#: family's depth claim (both measured against the imbalance read's own
#: ``oldest_due_age_s``).  (Measured: a healthy queue's 9-job burst
#: against capacity 4 read as a 2.2x utilization and a healthy idle-
#: capacity fleet's 51-job burst read as a 1.0-day drain eta without
#: this floor; both bursts were younger than the floor and gone before
#: it elapsed.)
_IMBALANCE_STRAND_FLOOR_S: Final[float] = 60.0

#: Time units for the doctor's duration labels.
_SECS_PER_DAY: Final[int] = 86400
_SECS_PER_HOUR: Final[int] = 3600
_SECS_PER_MINUTE: Final[int] = 60


def insights_window_label(window: timedelta) -> str:
    """The window as the findings quote it ("24h"), derived from the
    timedelta so the label cannot drift from the constant it names.
    Hours win below two days — the window's own docs quote 24h, not 1d."""
    seconds = window.total_seconds()
    if seconds >= 2 * _SECS_PER_DAY and seconds % _SECS_PER_DAY == 0:
        return f"{int(seconds // _SECS_PER_DAY)}d"
    if seconds % _SECS_PER_HOUR == 0:
        return f"{int(seconds // _SECS_PER_HOUR)}h"
    return f"{int(seconds)}s"


def format_eta(seconds: float) -> str:
    """An eta in the unit the operator would say it out loud in."""
    if seconds >= _SECS_PER_DAY:
        return f"{seconds / _SECS_PER_DAY:.1f} days"
    if seconds >= _SECS_PER_HOUR:
        return f"{seconds / _SECS_PER_HOUR:.1f} hours"
    if seconds >= _SECS_PER_MINUTE:
        return f"{seconds / _SECS_PER_MINUTE:.0f} minutes"
    return f"{seconds:.0f}s"


# ── The report's inputs and output ─────────────────────────────────────


@dataclass(frozen=True, slots=True)
class DoctorReads:
    """Everything one report reads from the database.

    One field per read, in the shape the owning layer returns it, so the
    unit tier can construct a report from values alone and the real tier
    (``tests/test_doctor_pg_engine.py``, ``tests/test_cli_doctor_insights_pg.py``)
    exercises the statements behind them.
    """

    actor_rows: Sequence[ActorConfigRow]
    queues: Sequence[QueueRow]
    retirement_statuses: Sequence[QueueRetirementStatus]
    stranded: Sequence[StrandedActorJobs]
    worker_stalls: Sequence[tuple[str, Mapping[str, object]]]
    imbalance_rows: Sequence[Mapping[str, Any]]
    wait_rows: Sequence[Mapping[str, Any]]
    overprovisioning_rows: Sequence[Mapping[str, Any]]
    drain_rows: Sequence[Mapping[str, Any]]
    cron_rows: Sequence[Mapping[str, Any]]
    storage_mode: StorageMode | None
    downgraded_policies: Sequence[str]
    #: Why the Apache policy-job catalog could not be read. Required: an
    #: omitted error must never make an unreadable probe look like a healthy
    #: empty one. ``None`` when the read succeeded or was not needed.
    downgraded_policies_error: str | None
    engine: PgEngineSnapshot


@dataclass(frozen=True, slots=True)
class DoctorContext:
    """One immutable doctor run's whole input.

    ``reads`` is the database snapshot; the rest is what only the caller
    holds — the actor registry this process loaded, the environment it was
    started with, the worker's modelled worst-case shutdown, and the
    operator-supplied platform grace.
    """

    registry: Mapping[str, ActorRef[Any, Any]]
    reads: DoctorReads
    #: The worker's own modelled worst-case shutdown, from the settings the
    #: fleet boots with. Required, not defaulted: a default of ``0`` would make
    #: an omitted value confirm any platform grace as sufficient, which is the
    #: one verdict this check exists to get right.
    worst_case_shutdown_seconds: float
    #: The ``TASKQ_*`` names in the caller's environment that match no setting,
    #: as upstream's own record (the source layers each came from and the real
    #: setting names it resembles), and the ``TASKQ_TIMESCALEDB_HYPERTABLES``
    #: flag the fleet boots with. Both required for the same reason as the worst
    #: case: their families report a CONDITION, so an omitted value would read
    #: as "no unknown variables, no storage-mode drift" - a clean verdict on a
    #: check that never ran.
    unknown_env_vars: Sequence[UnknownEnvVar]
    timescaledb_flag: bool
    platform_grace_seconds: float | None = None
    insights_window: timedelta = DOCTOR_INSIGHTS_WINDOW


@dataclass(frozen=True, slots=True)
class DoctorReport:
    """A rendered report: the findings, and the checks that came back green.

    ``confirmations`` are the checks an operator asked a question of (the
    platform stop grace) whose answer was healthy: they print above the
    findings so the report states what it verified, not only what it found.
    """

    findings: tuple[str, ...] = field(default_factory=tuple)
    confirmations: tuple[str, ...] = field(default_factory=tuple)


# ── The environment family ─────────────────────────────────────────────


_SHIPPED_TESTING_ENV_VARS = frozenset(
    {
        # Read by the shipped test harness and documented testing helpers, not by
        # a settings model, so the field registries below cannot see them.
        "TASKQ_TEST_PG_DSN",
        "TASKQ_TEST_PG_IMAGE",
        "TASKQ_TEST_RUN_TOKEN",
        "TASKQ_TEST_TIMESCALEDB_IMAGE",
        "TASKQ_TEST_TMPFS_SIZE",
    }
)
"""``TASKQ_TEST_*`` names the package's own testing harness reads.

An explicit allow-list, not the whole ``TASKQ_TEST_`` prefix: typo detection
stays live on the names it does not define.
"""


_CONFIG_MODELS: Final[tuple[type[DotEnvConfig], ...]] = (
    TaskQSettings,
    WorkerSettings,
    OIDCSettings,
    SAMLSettings,
)
"""Every settings model whose env-var names this package reads.

``WorkerSettings`` carries every inherited ``TaskQSettings`` field; the SSO
sub-configs are separate trees with their own ``TASKQ_OIDC_*`` / ``TASKQ_SAML_*``
prefixes, so a legitimate SSO variable is never flagged unknown.
"""


def scan_unknown_taskq_env_vars(
    env: Mapping[str, str] | None = None,
    *,
    include_suggestions: bool = True,
) -> list[UnknownEnvVar]:
    """Every ``TASKQ_*`` name the operator configured that matches no setting.

    *env* defaults to every name the deployment actually configured, read the
    way ``load()`` reads it: the process environment plus the ``.env*`` cascade,
    each included or excluded by the ``DOTENV_READ_ENVIRON`` / ``DOTENV_READ_DOTFILES``
    knobs. A typo in a ``.env`` file is the same silent-default trap as one
    exported in the shell, so scanning only ``os.environ`` would clear the most
    common way to configure a TaskQ deployment. An explicit *env* is taken
    verbatim - it is the caller's whole picture, and mixing the cascade into it
    would report names the caller deliberately did not supply.

    Sorted by name (upstream's own ordering). *include_suggestions* attaches the
    real setting names (and shipped testing harness names) each unknown one
    resembles; the suggestion pool is derived from the models plus the shipped
    testing allow-list so it cannot drift from the names ``load()`` reads.
    """
    return find_unknown_env_vars(
        _CONFIG_MODELS,
        environ=env,
        # An explicit mapping replaces the cascade as well as the process
        # environment: it is the caller's whole picture of the deployment.
        read_dotfiles=False if env is not None else None,
        extra_ignored_vars=_SHIPPED_TESTING_ENV_VARS,
        include_suggestions=include_suggestions,
        include_ignored_in_suggestions=include_suggestions,
    )


def unknown_taskq_env_vars(env: Mapping[str, str] | None = None) -> list[str]:
    """The unknown ``TASKQ_*`` names alone, sorted.

    This is the config-drift trap the settings loader cannot catch: it
    reads only the names it defines, so a typo'd variable
    (``TASKQ_MAX_PENDNG_LOCK_TIMEOUT_MS``) loads nothing, raises nothing,
    and the intended field applies its documented default. ``doctor`` is
    the loud surface for it, and this name-only projection is its public
    contract; :func:`scan_unknown_taskq_env_vars` carries the provenance
    and suggestions the report itself renders.
    """
    return [unknown.name for unknown in scan_unknown_taskq_env_vars(env, include_suggestions=False)]


#: How the doctor names each layer upstream attributes an unknown variable to.
_ENV_VAR_SOURCE_LABELS: Final[Mapping[str, str]] = {
    "environ": "the process environment",
    "dotenv": "a .env file",
}


def _unknown_env_findings(unknown_env_vars: Sequence[UnknownEnvVar]) -> list[str]:
    """The report lines for the unknown-``TASKQ_``-variable family.

    Each line names the offender, the layer it was set in, states the
    silent-default consequence, and offers the closest real setting name as
    the remedy hint - a typo is nearly always a one-character drift from its
    target. The suggestion is upstream's schema-derived one, which declines to
    guess when nothing similar exists, so the "no similar name" remedy stays
    truthful instead of pointing at an unrelated setting.
    """
    findings: list[str] = []
    for unknown in unknown_env_vars:
        layers = " and ".join(
            _ENV_VAR_SOURCE_LABELS.get(source, source) for source in unknown.sources
        )
        origin = f" (set in {layers})" if layers else ""
        remedy = (
            f"did you mean {unknown.suggestions[0]}?"
            if unknown.suggestions
            else "no similar setting name exists; check the field tables in "
            "docs/guides/configuration.md"
        )
        findings.append(
            f"unknown TASKQ_ setting: {unknown.name}{origin} - a typo applies defaults "
            f"silently, the intended field loads its documented default. {remedy}"
        )
    return findings


# ── The operational-insight families ───────────────────────────────────


def _capacity_remedy(queue: str, stored_by_actor: Mapping[str, ActorConfigRow]) -> str:
    """The capacity sentence the imbalance findings end with: the only
    two levers that add dispatch capacity, with the actors actually
    serving the queue named when the stored config knows them."""
    serving = sorted(a for a, row in stored_by_actor.items() if row.queue == queue)
    actors = f" (actors serving it: {', '.join(repr(a) for a in serving)})" if serving else ""
    return (
        f"The levers that add capacity are the product's own two: start another worker "
        f"serving {queue!r}, or raise the serving actor's max_concurrent{actors}."
    )


def _imbalance_findings(
    imbalance_rows: Sequence[Mapping[str, Any]],
    wait_rows: Sequence[Mapping[str, Any]],
    stored_by_actor: Mapping[str, ActorConfigRow],
    window: timedelta,
    paused_queues: Collection[str],
) -> list[str]:
    """The IMBALANCE family, read from ``fetch_queue_imbalance`` (the
    per-queue depth / armed wave / live workers / effective capacity /
    utilization / oldest-due-age row) with ``fetch_wait_distribution``'s
    per-queue p95 as the strand arm's baseline.

    Two arms, each with its derivation at the threshold constants:

    * utilization (depth / effective capacity) above
      ``_IMBALANCE_UTILIZATION_HIGH``, HELD past the persistence floor
      (``_IMBALANCE_STRAND_FLOOR_S`` — the oldest due row must have
      outlived the claim-in-flight window): the starved queue.  The
      persistence gate is what separates a fleet too small for its
      arrival rate from a burst the dispatcher is absorbing at sampling
      time — a depth snapshot younger than the floor cannot support an
      arrival-rate claim.
    * oldest-due age above ``max(_IMBALANCE_STRAND_FACTOR x p95,
      _IMBALANCE_STRAND_FLOOR_S)`` — the strand.  The p95 is the CLEAN
      segment's (first-delivery rows only): the deferred segment's wait
      excludes its deferral by construction, so its percentile is not a
      queue-latency baseline.  A queue with no clean wait history has no
      honest baseline and the arm stays silent.

    ``utilization IS NULL`` has three shapes, none reported twice here:
    no LIVE worker on the queue is the unserved-queue starvation shape the
    stranded-jobs families above report; a live worker behind a stored
    ``max_concurrent = 0`` is the deliberately-stopped drain mode, which
    the stored-capacity section's own line names (``max_concurrent=0,
    DRAIN MODE``); and live uncapped actors (``max_concurrent IS NULL``)
    have undefined capacity rather than starvation.

    A queue in *paused_queues* never reaches either arm. Pausing is a
    deliberate stop: cron and producers keep filling the queue while
    admission is off, so BOTH arms' inputs (depth past capacity, oldest due
    age past the persistence floor) grow by design, and their remedy
    sentence would tell an operator to add workers to a queue they just
    stopped on purpose. The paused line says what is actually happening and
    names the one action that changes it.
    """
    label = insights_window_label(window)
    p95_by_queue = {
        str(r["queue"]): float(r["p95_wait_s"])
        for r in wait_rows
        if r.get("segment") == "clean" and r.get("p95_wait_s") is not None
    }
    findings: list[str] = []
    for row in imbalance_rows:
        queue = str(row["queue"])
        utilization = row.get("utilization")
        age = row.get("oldest_due_age_s")
        if queue in paused_queues:
            held = (
                f"{row['depth']} due job(s), the oldest waited {float(age):.0f}s"
                if age is not None
                else f"{row['depth']} due job(s)"
            )
            findings.append(
                f"queue {queue!r}: PAUSED, holding {held} because admission is stopped, not "
                "because capacity is short — a pause keeps cron and producers filling the "
                "queue while no round may claim from it. Resume it with "
                f"`taskq queues resume {queue}` when the work should start again."
            )
            continue
        if (
            utilization is not None
            and float(utilization) > _IMBALANCE_UTILIZATION_HIGH
            and age is not None
            and float(age) > _IMBALANCE_STRAND_FLOOR_S
        ):
            findings.append(
                f"queue {queue!r}: STARVED, {row['depth']} due job(s) against effective "
                f"capacity {row['effective_capacity']} (utilization {float(utilization):.1f}x, "
                f"threshold {_IMBALANCE_UTILIZATION_HIGH:.0f}x — a full second claim-wave of "
                f"due work survives after the first drains). {_capacity_remedy(queue, stored_by_actor)}"
            )
        p95 = p95_by_queue.get(queue)
        if (
            age is not None
            and p95 is not None
            and float(age) > max(_IMBALANCE_STRAND_FACTOR * p95, _IMBALANCE_STRAND_FLOOR_S)
        ):
            findings.append(
                f"queue {queue!r}: STRANDED WORK, the oldest due job has waited "
                f"{float(age):.0f}s — {float(age) / p95:.0f}x the queue's own p95 wait of "
                f"{p95:.0f}s over the last {label} (threshold: "
                f"{_IMBALANCE_STRAND_FACTOR:.0f}x p95 with a {_IMBALANCE_STRAND_FLOOR_S:.0f}s "
                "floor — the floor is 2x the 30s worker-liveness window, so a claim already "
                f"in flight is never reported). {_capacity_remedy(queue, stored_by_actor)}"
            )
    return findings


def _overprovisioning_findings(
    overprovisioning_rows: Sequence[Mapping[str, Any]],
    window: timedelta,
    paused_queues: Collection[str],
) -> list[str]:
    """The OVERPROVISIONING family, read from ``fetch_overprovisioning``:
    the statement's own verdict (live workers, ZERO due depth, fewer
    terminalisations across the whole window than workers — fewer than
    one completion per worker). The remedy is consolidation in the
    workgroup config; a destructive suggestion (drop the queue, purge the
    rows) would destroy the very history that proves the verdict, so the
    finding says explicitly that nothing is deleted.

    A paused queue is never reported: its workers are idle on an empty queue
    precisely because an operator stopped it, and consolidating them away
    from a queue about to resume is the same misdiagnosis the paused
    imbalance line exists to prevent.
    """
    label = insights_window_label(window)
    return [
        f"queue {row['queue']!r}: OVERPROVISIONED, {row['live_workers']} live worker(s) with "
        f"{row['depth']} due job(s) and {row['terminalisations']} completion(s) in the last "
        f"{label} — fewer than one completion per worker across the whole window. "
        "Consolidate the workers serving this queue in the workgroup config (fewer "
        "[[workers]] entries or a smaller fleet on the queue's subscriber list); nothing "
        "is deleted — the queue's rows and history are untouched."
        for row in overprovisioning_rows
        if row.get("overprovisioned") and row["queue"] not in paused_queues
    ]


def _drain_findings(
    drain_rows: Sequence[Mapping[str, Any]],
    imbalance_rows: Sequence[Mapping[str, Any]],
    window: timedelta,
    paused_queues: Collection[str],
) -> list[str]:
    """The DRAIN family, read from ``fetch_drain_estimates``.

    Threshold derivation — the eta must exceed the observation window
    itself.  The eta is depth / (terminalisations / window): a
    throughput extrapolation whose only honest input is the traffic the
    window actually carried (``has_traffic``).  An eta beyond the window
    means the due depth exceeds everything the ENTIRE window completed —
    the queue needs more than the full observation period to drain,
    which is the longest horizon the rate has any evidence for, and
    exactly the "will this be done by tomorrow?" period the operator
    recognizes.  Below the window the extrapolation still has support;
    above it the finding fires.

    The finding also requires the depth to have PERSISTED past the
    persistence floor (``_IMBALANCE_STRAND_FLOOR_S``, read from the
    imbalance rows' ``oldest_due_age_s`` — the same read the imbalance
    family runs): the observed rate of an idle-capacity fleet is
    demand-limited, so a depth snapshot younger than the claim-in-flight
    window says nothing about the fleet's drain rate.  A healthy fleet's
    burst is gone before the floor elapses; a depth that outlives it is
    a rate the extrapolation can honestly claim.

    ``has_traffic = false`` (no terminalisations in the window) means the
    estimate is honestly NULL — "already drained" would be a lie — so a
    no-traffic window renders no drain finding; the widening-the-window
    advice lives in docs/guides/insights.md, and the empty queue is what
    the overprovisioning family exists to catch.

    A paused queue is never reported: in-flight completions keep
    ``has_traffic`` true while cron and producers grow the backlog, so the
    eta grows by design and a ``SLOW DRAIN`` line would contradict the
    paused line in the same report.
    """
    label = insights_window_label(window)
    window_s = window.total_seconds()
    age_by_queue = {
        str(r["queue"]): r.get("oldest_due_age_s")
        for r in imbalance_rows
        if r.get("oldest_due_age_s") is not None
    }
    findings: list[str] = []
    for row in drain_rows:
        if not row.get("has_traffic"):
            continue
        if str(row["queue"]) in paused_queues:
            continue
        eta = row.get("eta_seconds")
        if eta is None or float(eta) <= window_s:
            continue
        age = age_by_queue.get(str(row["queue"]))
        if age is None or float(age) <= _IMBALANCE_STRAND_FLOOR_S:
            continue  # a depth younger than the claim-in-flight window: no rate claim
        queue = str(row["queue"])
        armed = (
            f" The armed wave ({row['scheduled_depth']} scheduled job(s)) is not included "
            "in the eta."
            if row.get("scheduled_depth")
            else ""
        )
        findings.append(
            f"queue {queue!r}: SLOW DRAIN, {row['depth']} due job(s) at the observed rate of "
            f"{float(row['completions_per_second']):.3g} completion(s)/s drains in "
            f"~{format_eta(float(eta))}, longer than the {label} window the rate was measured "
            "over (threshold: the eta exceeds the observation window — the depth exceeds "
            f"everything the entire window completed). Confidence caveat: a throughput "
            f"extrapolation resting on {row['terminalisations']} completion(s) of realised "
            "traffic (has_traffic) — it assumes the next window looks like the last one, "
            "the workers stay up, and nothing enqueues behind the current depth." + armed
        )
    return findings


def _cron_lag_findings(
    cron_rows: Sequence[Mapping[str, Any]],
    window: timedelta,
    paused_actors: Collection[str],
) -> list[str]:
    """The CRON LAG family, read from ``fetch_cron_ledger``: one finding
    per schedule whose fan-out outruns its clearance, naming the
    schedule, the backlog, and the two honest remedies (slow the cron /
    add workers for the actor).

    Two trigger arms:

    A schedule whose actor is assigned to a paused queue is excluded: its
    fires continue by design while clearances stop, and the queue's PAUSED
    finding already names the resume remedy. Reporting CRON LAG beside it
    would recommend capacity that cannot drain the hold.

    * ``runaway_trending`` — the statement's own verdict: fires >
      cleared in both the current and the prior window.  One window is a
      burst; two consecutive is the runaway shape.
    * outstanding above the catch-up window's slot capacity.  The
      catch-up window is the same insights window, and its slot capacity
      is the schedule's own demonstrated clearance — the better of the
      current and the prior equal window (``max(cleared_window,
      cleared_prior)``), REQUIRED POSITIVE: what the fleet actually
      cleared in one window at its best, not a theoretical ceiling it has
      never been observed to reach, and never zero — a schedule with no
      demonstrated clearance has nothing to compare against, and its
      in-flight fires are honest work in flight, not a lag (a capacity
      of zero would read every first in-flight fire as an uncatchable
      backlog).  The best-of-two guards the ledger's documented
      right-edge confound (clearance lags fires at the window's edge, so
      a burst of fresh fires must not read as an uncatchable backlog).
      The arm also requires the schedule to have actually fired within
      the two-window trend horizon (``fires_window > 0 or fires_prior >
      0``): a weekly cron with one long-running fire has no measured
      clearance capacity to compare against, and its outstanding row is
      honest work in flight, not a lag.
    """
    label = insights_window_label(window)
    findings: list[str] = []
    for row in cron_rows:
        if not row.get("enabled"):
            continue  # A disabled schedule fires nothing new; its ledger is historical.
        if str(row["actor"]) in paused_actors:
            continue
        runaway = bool(row.get("runaway_trending"))
        outstanding = int(row["outstanding"])
        capacity = max(int(row["cleared_window"]), int(row["cleared_prior"]))
        fired_in_horizon = int(row["fires_window"]) > 0 or int(row["fires_prior"]) > 0
        backlog = fired_in_horizon and capacity > 0 and outstanding > capacity
        if not runaway and not backlog:
            continue
        triggers: list[str] = []
        if runaway:
            triggers.append(
                "the fan-out is trending: fires outran clearances in both the current "
                "and the prior window"
            )
        if backlog:
            triggers.append(
                f"the backlog exceeds one {label} catch-up window's slot capacity (the "
                f"schedule's own demonstrated clearance: {capacity} in its best window)"
            )
        findings.append(
            f"cron schedule {row['schedule_id']} (actor {row['actor']!r}, "
            f"cron {row['cron_expr']}): CRON LAG, {outstanding} fire(s) outstanding with "
            f"{row['cleared_window']} of {row['fires_window']} cleared in the last {label} — "
            f"{' and '.join(triggers)}. Two honest remedies: slow the cron (widen the "
            "interval or raise its budget), or add workers for the actor — raise its "
            "max_concurrent so more fires clear per wave."
        )
    return findings


def _storage_mode_findings(
    mode: StorageMode,
    *,
    flag_on: bool,
    downgraded_policies: Sequence[str],
    downgraded_policies_error: str | None,
) -> list[str]:
    """The report lines for the storage-mode family, the first family in
    every doctor report: the mode the connected server was DETECTED in
    (``taskq.timescale.detect_storage_mode`` — the extension catalog, then
    ``timescaledb.license``, never the settings) plus that mode's
    capability consequences in one glance, from
    ``taskq.timescale.STORAGE_MODE_SUMMARY``.

    Green line: every mode is a supported configuration — the line is
    information, not a defect. The red arms: the flag on in an environment
    whose server detects vanilla, because that contradiction is not workable
    — the next ``taskq migrate up`` refuses; an unreadable Apache policy-job
    catalog, which makes the downgrade question unknowable rather than healthy;
    and the license DOWNGRADE — a server converted under the full TSL license
    whose license was later downgraded to apache: the conversion-era
    policy jobs are still registered (they fail on every background run
    under the downgraded license) and the row-level
    sweeps defer the aged end to them, so rows older than their horizon
    strand — a healthy apache summary alone would be a lie on that server.
    """
    findings = [
        f"storage mode: {mode.value} - {STORAGE_MODE_SUMMARY[mode]} "
        "(the mode x capability matrix: docs/guides/timescaledb.md)"
    ]
    if flag_on and mode is StorageMode.VANILLA:
        findings.append(
            "storage mode drift: TASKQ_TIMESCALEDB_HYPERTABLES=true but this "
            "server detects vanilla (no timescaledb extension installed) - the "
            "next `taskq migrate up` refuses with TimescaleDBUnavailableError. "
            "Unset the flag in this environment, or enable the extension on the "
            "server first (docs/guides/timescaledb.md)."
        )
    if mode is StorageMode.TIMESCALE_APACHE and downgraded_policies_error is not None:
        findings.append(
            "storage mode visibility: the TimescaleDB policy-job catalog could not be read "
            f"({downgraded_policies_error}), so this report cannot tell a healthy apache "
            "installation from a license downgrade with dead retention policies. Restore a "
            "missing catalog, or grant the doctor role SELECT on timescaledb_information.jobs "
            "when the named cause is permissions, then re-run doctor; the row-level sweep "
            "summary is not proof that retention is healthy."
        )
    if mode is StorageMode.TIMESCALE_APACHE and downgraded_policies:
        findings.append(
            f"storage mode drift: this server's timescaledb.license is 'apache' but "
            f"{len(downgraded_policies)} TimescaleDB policy job(s) from an earlier "
            f"timescale-license deployment are still registered "
            f"({', '.join(downgraded_policies)}): they fail on every background run "
            "under this license, and the row-level sweeps defer the aged end to them, "
            "so rows older than their horizon strand - nothing deletes them. Restore "
            "the timescale license (ALTER SYSTEM SET timescaledb.license = 'timescale' "
            "and reload), re-run `taskq migrate up` to converge, then flip and disable "
            "properly (docs/guides/timescaledb.md)."
        )
    return findings


def _stranded_findings(
    stranded: Sequence[StrandedActorJobs],
    registry: Mapping[str, ActorRef[Any, Any]],
) -> list[str]:
    """The stranded-work family: pending/scheduled rows no live path can progress.

    Read from :func:`taskq.insights.fetch_stranded_jobs` — the same
    statement the leader's stranded-jobs sweep runs every tick, issued here
    on demand, because ``doctor`` is the surface an operator reaches for
    mid-incident and it cannot wait on a leader tick. The sweep's own
    reason vocabulary and precedence (one row, one reason) are the
    statement's, so the two surfaces describe one fleet identically; each
    shape below carries the remedy its repair actually needs.
    """
    findings: list[str] = []
    for entry in sorted(stranded, key=lambda e: e.actor):
        if entry.no_actor_config:
            registry_note = (
                " and no entry in the loaded registry" if entry.actor not in registry else ""
            )
            findings.append(
                f"{entry.actor}: {entry.no_actor_config} pending/scheduled job(s) whose "
                f"actor has no stored actor_config row{registry_note}, NEVER DISPATCHES. "
                "The dispatch capacity gate reads only stored rows, so these jobs wait "
                "forever with no error anywhere. Re-register the actor and seed its row "
                "(a worker startup does this), or purge the jobs if the actor was retired."
            )
        if entry.unserved_queue:
            queue_names = ", ".join(repr(q) for q in entry.unserved_queues)
            findings.append(
                f"{entry.actor}: {entry.unserved_queue} pending/scheduled job(s) routed to "
                f"queue(s) {queue_names} that no live worker serves, they wait while "
                "nothing consumes them. Start a worker subscribed to the queue or move "
                "the actor onto a served one."
            )
        if entry.workflow_root_missing:
            runs = (
                f" (runs: {', '.join(entry.root_missing_flow_ids)})"
                if entry.root_missing_flow_ids
                else ""
            )
            findings.append(
                f"{entry.actor}: {entry.workflow_root_missing} pending/scheduled workflow "
                f"job(s) whose run's own __flow__ root row is gone{runs}, STRANDED "
                "WORKFLOW: no claim fence admits a node whose body resolves from the "
                "missing run root, so every remaining node of the run is stranded. This is "
                "control-plane data corruption, not a routing mistake - restore the exact "
                "missing root, or quarantine the orphaned rows and recreate the run "
                "(docs/guides/runbooks.md, TaskQStrandedJobs). Actor registration and queue "
                "moves do not repair it."
            )
        if entry.stamp_unresolved:
            runs = (
                f" (runs: {', '.join(entry.stamp_unresolved_flow_ids)})"
                if entry.stamp_unresolved_flow_ids
                else ""
            )
            findings.append(
                f"{entry.actor}: {entry.stamp_unresolved} pending/scheduled job(s) carry a "
                f"hold stamp whose workflow hold is no longer live{runs}, WAITING ON A DEAD "
                "HOLD: the dispatch fence refuses every stamped row, and only the leader's "
                "hold-stamp reconcile clears the stamp. Check that a leader is elected and "
                "running (the reconcile arm runs there), then watch for "
                "wf-hold-stamp-reclaimed: the rows wait until it fires."
            )
    return findings


def _retirement_findings(
    retirement_statuses: Sequence[QueueRetirementStatus],
) -> list[str]:
    """The queue-retirement family: retiring queues and their remaining blockers.

    Read from the same bounded grouped retirement-status core the CLI and
    Admin queue pages consume, so every surface reports the same blocker
    categories and cap semantics. A retiring queue with no blockers is still
    surfaced because the operator can now safely stop its consumers; a
    blocked retiring queue names the exact categories still keeping it open
    and the CLI remedies that clear each one.
    """
    findings: list[str] = []
    for status in sorted(retirement_statuses, key=lambda s: s.queue):
        if status.retiring_at is None:
            continue
        if status.safe_to_stop_consumers:
            findings.append(
                f"queue {status.queue!r}: RETIRING, no blockers remain; safe to stop consuming. "
                f"Confirm with `taskq queues retirement-status {status.queue}`."
            )
            continue
        breakdown_parts: list[str] = []
        if status.actor_assignments:
            breakdown_parts.append(f"{status.actor_assignments} actor assignment(s)")
        if status.override_pending_scheduled:
            breakdown_parts.append(
                f"{status.override_pending_scheduled} override pending/scheduled"
            )
        if status.override_running:
            breakdown_parts.append(f"{status.override_running} override running")
        if status.override_terminal_retryable:
            breakdown_parts.append(
                f"{status.override_terminal_retryable} override terminal retryable"
            )
        if status.producer_pending_scheduled:
            breakdown_parts.append(
                f"{status.producer_pending_scheduled} non-override pending/scheduled"
            )
        if status.assignment_pending_scheduled:
            breakdown_parts.append(
                f"{status.assignment_pending_scheduled} assignment-routed pending/scheduled"
            )
        breakdown = ", ".join(breakdown_parts)
        capped_note = (
            " Counts are capped at the retirement-status cap; at least this many remain."
            if status.capped
            else ""
        )
        findings.append(
            f"queue {status.queue!r}: RETIRING with {status.blocking} blocker(s) remaining "
            f"({breakdown}).{capped_note} "
            f"Prove the queue drained with `taskq queues retirement-status {status.queue}`, "
            "move assigned actors with `taskq actor-config move-queue ACTOR NEW_QUEUE`, "
            f"and retarget pinned overrides with `taskq queues retarget-overrides --from "
            f"{status.queue} --to NEW` (or --clear)."
        )
    return findings


def _worker_stall_findings(
    worker_stalls: Sequence[tuple[str, Mapping[str, object]]],
) -> list[str]:
    """The attributed event-loop stall family, read from each worker's row
    metadata (``loop_stalls``: actor -> kind -> count)."""
    findings: list[str] = []
    for worker_id, tally in sorted(worker_stalls, key=lambda w: w[0]):
        for actor_name, kinds in sorted(tally.items(), key=lambda kv: str(kv[0])):
            if not isinstance(kinds, dict) or not kinds:
                continue
            kind_map = cast("dict[str, object]", kinds)
            kind_counts: dict[str, int] = {}
            for kind, count in kind_map.items():
                if isinstance(count, (int, float)) and not isinstance(count, bool):
                    kind_counts[str(kind)] = int(count)
            if not kind_counts:
                continue
            total = sum(kind_counts.values())
            dominant = max(kind_counts, key=lambda k: (kind_counts[k], k))
            kind_desc = ", ".join(
                f"{kind} x{count}"
                for kind, count in sorted(kind_counts.items(), key=lambda kv: (-kv[1], kv[0]))
            )
            findings.append(
                f"worker {worker_id}: actor {actor_name} has stalled the event loop "
                f"{total} time(s) ({kind_desc}; {dominant} dominates), "
                f"{remedy_for_kind(dominant)}. The worker's "
                "`event-loop-stall-attributed` warnings name the file:line."
            )
    return findings


def _platform_grace_check(
    platform_grace_seconds: float | None,
    worst_case_shutdown_seconds: float,
) -> tuple[list[str], list[str]]:
    """The one check that needs an operator-supplied number.

    The platform's stop grace (Kubernetes ``terminationGracePeriodSeconds``,
    an ACA/ECS stop timeout, compose ``stop_grace_period``, systemd
    ``TimeoutStopSec``) is invisible to the running worker, and when it sits
    below the worker's own modelled worst case the orchestrator SIGKILLs the
    teardown mid-flight: shutdown degrades to crash reclaim (leases expire,
    in-flight work re-runs) exactly when a deploy is already in progress.
    The comparison runs on the settings the fleet boots with, so "below" is
    this deployment's arithmetic, not a static number.
    """
    if platform_grace_seconds is None:
        return [], []
    if platform_grace_seconds < worst_case_shutdown_seconds:
        return [
            f"platform stop grace ({platform_grace_seconds:g}s) is below the worker's "
            f"modelled worst-case shutdown ({worst_case_shutdown_seconds:.0f}s): the "
            "orchestrator SIGKILLs the worker mid-teardown and shutdown degrades to crash "
            "reclaim (leases expire, in-flight work re-runs). Raise the platform grace "
            "above the worst case, or lower the shutdown budgets the worst case is computed "
            "from (docs/guides/upgrading.md carries the arithmetic)."
        ], []
    return [], [
        f"platform stop grace: {platform_grace_seconds:g}s covers the worker's modelled "
        f"worst-case shutdown ({worst_case_shutdown_seconds:.0f}s)."
    ]


def doctor_report(ctx: DoctorContext) -> DoctorReport:
    """Every condition worth an operator's attention, as one report.

    Every family is a condition TaskQ has decided a worker keeps running
    through, which is why they surface here rather than at boot: each one
    produces no error anywhere, and its only symptom is work that quietly
    does not happen.

    Family order is the order the conditions become possible in. The
    detected storage mode leads (the ground the rest of the report stands
    on: which retention mechanisms exist, what the sweeps own); the
    PostgreSQL engine family follows (the version and the capability it
    selects, the hot tables' health, the MVCC horizon, the server settings);
    then the environment (a typo'd ``TASKQ_`` variable was in force before
    any worker registered); then the stored-config families, the
    stranded-work family, the attributed stalls, the live-traffic insight
    families, and finally the operator-supplied platform grace.
    """
    reads = ctx.reads
    stored_by_actor = {row.actor: row for row in reads.actor_rows}
    findings: list[str] = []

    if reads.storage_mode is not None:
        findings.extend(
            _storage_mode_findings(
                reads.storage_mode,
                flag_on=ctx.timescaledb_flag,
                downgraded_policies=reads.downgraded_policies,
                downgraded_policies_error=reads.downgraded_policies_error,
            )
        )

    findings.extend(pg_engine_findings(reads.engine))

    findings.extend(_unknown_env_findings(ctx.unknown_env_vars))

    # The dispatch capacity gate joins actor_config, so a registered actor
    # with no row is not merely uncapped, it is never a candidate.
    for name in sorted(set(ctx.registry) - set(stored_by_actor)):
        findings.append(
            f"{name}: no stored actor_config row, NEVER DISPATCHES. The dispatch "
            "capacity gate reads only stored rows, so jobs accumulate pending "
            "with no error anywhere. A worker startup seeds the row."
        )

    # A queues row whose queue no actor is assigned to is inert until an
    # actor is moved onto that name and silently inherits its cap.
    assigned = {row.queue for row in stored_by_actor.values()}
    for queue in sorted(
        (q for q in reads.queues if q.name not in assigned and q.max_concurrent is not None),
        key=lambda q: q.name,
    ):
        findings.append(
            f"queue {queue.name!r}: STALE queues row, max_concurrent="
            f"{queue.max_concurrent} but no actor is assigned to it. The cap is "
            "inert now and silently applies to the next actor moved onto this queue."
        )

    queue_caps = {q.name: q.max_concurrent for q in reads.queues}
    for name in sorted(stored_by_actor):
        row = stored_by_actor[name]
        # Neither value is invalid alone: only the combination is
        # unsatisfiable, so only a combination check can catch it.
        if (
            row.max_concurrent is not None
            and row.max_pending is not None
            and row.max_pending < row.max_concurrent
        ):
            findings.append(
                f"{name}: INCOHERENT, max_pending={row.max_pending} is below "
                f"max_concurrent={row.max_concurrent}, so the actor may queue fewer "
                "jobs than it may run at once and its concurrency cap is unreachable."
            )
        queue_cap = queue_caps.get(row.queue)
        if (
            row.max_concurrent is not None
            and queue_cap is not None
            and queue_cap < row.max_concurrent
        ):
            findings.append(
                f"{name}: INCOHERENT, max_concurrent={row.max_concurrent} exceeds "
                f"queue {row.queue!r}'s max_concurrent={queue_cap}, which binds first; "
                "raising the actor cap alone changes nothing."
            )

    findings.extend(_retirement_findings(reads.retirement_statuses))
    findings.extend(_stranded_findings(reads.stranded, ctx.registry))
    findings.extend(_worker_stall_findings(reads.worker_stalls))

    # The operational-insight families, read from the same statements the
    # docs guide documents (taskq/insights.py): the live-shape conditions
    # the stored-config families above cannot see, because they are about
    # traffic, not config.  Every read is a SELECT — the read-only
    # contract holds here exactly as it holds above.  A paused queue turns
    # into depth and age by design, so all three traffic families consult
    # this one set rather than each inventing a pause rule.
    paused_queues = {q.name for q in reads.queues if q.paused_at is not None}
    findings.extend(
        _imbalance_findings(
            reads.imbalance_rows,
            reads.wait_rows,
            stored_by_actor,
            ctx.insights_window,
            paused_queues,
        )
    )
    findings.extend(
        _overprovisioning_findings(reads.overprovisioning_rows, ctx.insights_window, paused_queues)
    )
    findings.extend(
        _drain_findings(reads.drain_rows, reads.imbalance_rows, ctx.insights_window, paused_queues)
    )
    paused_actors = {name for name, row in stored_by_actor.items() if row.queue in paused_queues}
    findings.extend(_cron_lag_findings(reads.cron_rows, ctx.insights_window, paused_actors))

    grace_findings, confirmations = _platform_grace_check(
        ctx.platform_grace_seconds, ctx.worst_case_shutdown_seconds
    )
    findings.extend(grace_findings)
    return DoctorReport(findings=tuple(findings), confirmations=tuple(confirmations))
