"""OpenTelemetry tracer, meter, and metric helpers.

Provides safe, no-raise wrappers around OTel API calls so that observability
failures never propagate to user or actor code.  All metric instruments
are module-level singletons created at import time from the global meter provider,
except the call-time-resolved ones behind :func:`_lazy_counter` /
:func:`_lazy_histogram` (see there for why the singleton pattern does not
fit them).  Every import-time instrument is declared once in
:data:`_MODULE_INSTRUMENTS`, the registry that records its canonical metric
name, unit, description, bucket advisory and gauge callbacks, and from which
:func:`taskq.testing.otel.setup_meter` recreates its default and requested
instruments on a test meter.

Label cardinality contract
--------------------------

Metric dimensions are limited to values that are bounded by construction:

- ``actor``: the set of registered actor names (bounded by the code the
  user ships) on every instrument whose actor flows through registration
 , job-side emitters receive ``ActorRef`` names, and the cron loop's
  success/suppression paths only emit after the tick resolved the actor
  against ``actor_config``.  The raw ``cron_schedules.actor`` string can
  still reach ``taskq.cron.consecutive_failures`` (its failure path) and
  ``taskq.cron.overlap_suppressions`` (a schedule row accepts any actor
  string at creation time), so both cap the actor label like ``queue`` (see
  the cardinality note above ``_bounded_cron_actor``); per-schedule
  attribution and schedule/blocking job ids live on log lines and the
  cron-fire span instead (see the cardinality note above
  ``_lock_expires_in_seconds``).
- ``sweep_name`` / ``lock`` / ``status`` / ``outcome``: closed enums, carried
  as-is.
- ``queue``: caller-supplied per enqueue and only charset-validated -- the
  one open-ended label on the job-side instruments.  The four job-side
  emitters (:func:`record_published_message`, :func:`record_dispatch_duration`,
  :func:`record_consumed_message`, :func:`record_process_duration`) bound it
  to the first ``_MAX_QUEUE_LABEL_VALUES`` distinct names a process sees;
  beyond the cap the label collapses to the fixed ``_other_`` value (see the
  cardinality note above :func:`_bounded_queue`).  Identity-like values
  (``worker_id``, ``job_id``, ``schedule_id``) are never dimensions at all --
  see the cardinality note above ``_lock_expires_in_seconds``.
- ``bucket``: the ``taskq.ratelimit.refund_failures`` emitter's handle
  name. For a keyed bucket it embeds a caller-controlled key
  (``base_name:key``), so it is capped like ``queue``. Queue-partition bucket
  names always collapse onto ``_other_`` (see :func:`_bounded_bucket`).
"""

import contextlib
import functools
import importlib.metadata
import sys
import time
from collections import OrderedDict
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal, Protocol, assert_never
from uuid import UUID
from weakref import WeakKeyDictionary

import structlog
from opentelemetry import metrics, trace
from opentelemetry.context import Context
from opentelemetry.metrics import (
    CallbackOptions,
    Counter,
    Histogram,
    Meter,
    ObservableGauge,
    Observation,
    UpDownCounter,
)
from opentelemetry.trace import Span, StatusCode, Tracer
from opentelemetry.util.types import Attributes

from taskq._json import sanitize_surrogates
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP, QUEUE_PARTITION_CONCURRENCY_PREFIX
from taskq.obs._redact_exc import add_exception_event, render_exception, safe_str

INSTRUMENTATION_NAME: str = "taskq"

type ConsumedOutcome = Literal["succeeded", "failed", "cancelled", "scheduled"]
"""The ``outcome`` label set of ``messaging.client.consumed.messages``.

Every value has a producer: the three terminal outcomes, and ``scheduled``
for an attempt that ended with the row released back to the queue, a
retryable failure, a ``Snooze`` / ``RetryAfter``, or an admission denial.
``taskq.jobs.attempt_failures`` separates the failure share of
``scheduled``; ``taskq.jobs.abandoned`` counts real abandonment, which is
an operator cancel outlasting its graces and never a consumer outcome.
"""

__all__ = [
    "INSTRUMENTATION_NAME",
    "BudgetedDispatchStage",
    "ConsumedOutcome",
    "IsolateRecycleReason",
    "QueueClaimTranche",
    "ScheduleBulkDrainOperation",
    "SseListenDegradationReason",
    "SseRejectionReason",
    "SseSurface",
    "StrandedReason",
    "TimeoutKind",
    "clear_disabled_schedules_count",
    "clear_isolate_pool_source",
    "clear_run_reservations_cache",
    "disabled_schedules_count",
    "failure_disabled_schedules_count",
    "get_meter",
    "get_tracer",
    "otel_enabled",
    "reconcile_cron_failures",
    "record_archived_jobs",
    "record_attempt_failure",
    "record_backpressure_error",
    "record_budgeted_dispatch_duration",
    "record_budgeted_dispatch_failure",
    "record_caller_page_deferrals",
    "record_cancel_actored",
    "record_cancel_requested",
    "record_chain_barrier_settled",
    "record_consumed_message",
    "record_cron_failure",
    "record_cron_overlap_suppression",
    "record_cron_skipped_slots",
    "record_dead_letter_classified",
    "record_deadline_exceeded_swept",
    "record_decision_persist_failure",
    "record_dispatch_duration",
    "record_election_attempt",
    "record_error_reporter_failure",
    "record_expired_archive_jobs",
    "record_heartbeat_miss",
    "record_isolate_process_crash",
    "record_isolate_process_recycle",
    "record_isolate_slot_wait",
    "record_job_abandoned",
    "record_leader_lease_expires_in_seconds",
    "record_lease_renewal_skipped",
    "record_lock_expires_in_seconds",
    "record_partition_denial",
    "record_partition_reconciliation",
    "record_process_duration",
    "record_progress_flush_failure",
    "record_progress_publish_failure",
    "record_pruned_jobs",
    "record_published_message",
    "record_queue_wait",
    "record_ratelimit_denial",
    "record_ratelimit_refund_failure",
    "record_reclaimed_jobs",
    "record_reservation_denial",
    "record_reservation_reclaim_drain_duration",
    "record_reservation_reclaim_drain_failure",
    "record_reservation_reclaim_drain_rows",
    "record_reservation_reclaim_heal_failure",
    "record_schedule_bulk_drain_timeout",
    "record_sse_connection_closed",
    "record_sse_connection_opened",
    "record_sse_listen_closed",
    "record_sse_listen_degraded",
    "record_sse_listen_opened",
    "record_sse_rejection",
    "record_sub_enqueue_failure",
    "record_sweep_timeout",
    "record_sweep_unexpected_error",
    "record_worker_queue_claims",
    "record_workflow_deps_resolved",
    "record_workflow_deps_torn_down",
    "safe_start_span",
    "set_isolate_pool_source",
    "set_otel_enabled",
    "set_worker_queue_capacity_source",
    "update_cancel_pending_cache",
    "update_chain_barriers_armed_cache",
    "update_cron_slots_behind",
    "update_dead_letter_cache",
    "update_dead_letter_prune_backlog_cache",
    "update_disabled_schedules_count",
    "update_failure_disabled_schedules_count",
    "update_heartbeat_consecutive_failures",
    "update_jobs_retry_headroom_cache",
    "update_jobs_retrying_cache",
    "update_jobs_running_cache",
    "update_keyed_reclaim_pending",
    "update_queue_depth_by_status_cache",
    "update_queue_depth_cache",
    "update_queue_live_workers_cache",
    "update_queue_utilization_cache",
    "update_ratelimit_bucket_tokens_cache",
    "update_reservation_slots_cache",
    "update_run_reservations_cache",
    "update_scheduled_horizon_cache",
    "update_terminal_hooks_backlog_cache",
]

_log: structlog.stdlib.BoundLogger = structlog.get_logger("taskq.obs._otel")

_otel_enabled: bool = True

_NOOP_SPAN_CONTEXT = trace.INVALID_SPAN_CONTEXT


def set_otel_enabled(enabled: bool) -> None:
    """Set the module-level OTel enabled flag.

    Called by worker startup code after loading ``WorkerSettings`` so that
    all safe helpers check the flag without requiring a ``WorkerSettings``
    import at every call site. Avoids circular imports (modules like
    ``dispatch.py`` import from ``obs`` and should not import from
    ``settings.py`` in a circular path).
    """
    global _otel_enabled
    _otel_enabled = enabled


def otel_enabled() -> bool:
    """Whether telemetry emission is currently enabled.

    Read at call time, never imported by value: the flag is module state
    flipped once by worker startup (see :func:`set_otel_enabled`), and a
    reader checks it to skip WORK whose only consumer is a metric, a
    query whose result only a reconcile would export is a wasted round
    trip when the flag is off.  The emitters themselves stay gated
    individually regardless.
    """
    return _otel_enabled


@functools.lru_cache(maxsize=1)
def _version() -> str:
    """Return the installed ``taskq-py`` version, resolved once per process.

    Why cached: ``importlib.metadata.version`` walks the site-packages
    metadata on every call (~300µs), and
    :func:`get_tracer` runs per span and per enqueue -- the lookup alone
    was ~700µs of every job's telemetry tax.  The installed version cannot
    change while the process runs, so a single lookup is exact.
    """
    try:
        return importlib.metadata.version("taskq-py")
    except importlib.metadata.PackageNotFoundError:
        return "0.0.0"


_library_tracer: Tracer | None = None
"""The tracer :func:`get_tracer` resolves once and hands back (see there)."""


def get_tracer() -> Tracer:
    """Return the library's tracer. Honors any globally-configured provider.

    The tracer object is resolved on first use and memoized.  That is safe
    across the no-provider → real-provider transition: with no SDK set up,
    ``trace.get_tracer`` returns a ``ProxyTracer``, which re-checks the
    global provider on every span start and rebinds to the real one when an
    SDK registers later -- so memoization never pins the proxy/no-op
    behavior.
    """
    global _library_tracer
    if _library_tracer is None:
        _library_tracer = trace.get_tracer(INSTRUMENTATION_NAME, _version())
    return _library_tracer


_library_meter: Meter | None = None
"""The meter :func:`get_meter` resolves once and hands back (see there)."""


def get_meter() -> Meter:
    """Return the library's meter. Honors any globally-configured provider.

    The meter object is resolved on first use and memoized, exactly like
    :func:`get_tracer`: with no SDK set up, ``metrics.get_meter`` returns
    a ``_ProxyMeter``, which rebinds to the real provider's meter when an
    SDK registers later (``on_set_meter_provider`` notifies every proxy
    meter, and every proxy instrument on it), so memoization never pins
    the proxy/no-op behavior. And unlike the uncached call, it never asks
    the proxy provider for a second meter: ``_ProxyMeterProvider`` appends
    every ``get_meter`` result to a list with no cleanup path, so an
    unmemoized accessor grows that list on every lazy-instrument call ,
    one entry per rate-limit denial, reservation denial, flush failure,
    and drain row-count, in exactly the default deployment (taskq never
    installs a provider itself).
    """
    global _library_meter
    if _library_meter is None:
        _library_meter = metrics.get_meter(INSTRUMENTATION_NAME, _version())
    return _library_meter


type _InstrumentKind = Literal["counter", "histogram", "up_down_counter", "observable_gauge"]
"""The instrument kinds :class:`_InstrumentSpec` describes."""

type _GaugeCallback = Callable[[CallbackOptions], Iterable[Observation]]
"""An observable gauge's collection callback."""


@dataclass(frozen=True, slots=True)
class _InstrumentSpec:
    """Declarative identity of one import-time module instrument.

    ``name`` is the canonical public metric name; ``attr`` is the module
    attribute the singleton is bound to (``None`` for the gauges registered
    only for their callback).  The rest is everything another meter needs to
    recreate the instrument faithfully: unit, description, histogram bucket
    advisory, and gauge callbacks.

    The module builds each singleton through the ``create_*`` methods below,
    and :func:`taskq.testing.otel.setup_meter` rebuilds its default and
    requested instruments from these same specs on its test meter, so a
    production instrument and its test double cannot drift in name, unit,
    description, or buckets.
    """

    name: str
    kind: _InstrumentKind
    attr: str | None = None
    unit: str = ""
    description: str = ""
    boundaries: tuple[float, ...] = ()
    callbacks: tuple[_GaugeCallback, ...] = ()

    def create_counter(self, meter: Meter) -> Counter:
        return meter.create_counter(self.name, unit=self.unit, description=self.description)

    def create_histogram(self, meter: Meter) -> Histogram:
        return meter.create_histogram(
            self.name,
            unit=self.unit,
            description=self.description,
            explicit_bucket_boundaries_advisory=self.boundaries or None,
        )

    def create_up_down_counter(self, meter: Meter) -> UpDownCounter:
        return meter.create_up_down_counter(self.name, unit=self.unit, description=self.description)

    def create_observable_gauge(self, meter: Meter) -> ObservableGauge:
        return meter.create_observable_gauge(
            self.name,
            callbacks=list(self.callbacks),
            unit=self.unit,
            description=self.description,
        )

    def create(self, meter: Meter) -> Counter | Histogram | UpDownCounter | ObservableGauge:
        """Create this spec's instrument on *meter*, dispatching on its kind."""
        match self.kind:
            case "counter":
                return self.create_counter(meter)
            case "histogram":
                return self.create_histogram(meter)
            case "up_down_counter":
                return self.create_up_down_counter(meter)
            case "observable_gauge":
                return self.create_observable_gauge(meter)
            case _ as unhandled:
                assert_never(unhandled)


_MODULE_INSTRUMENTS: dict[str, _InstrumentSpec] = {}
"""Every import-time instrument this module owns, keyed by canonical metric name.

The single source of truth for the module singletons below and for
:func:`taskq.testing.otel.setup_meter`, which rebuilds the selected instruments
on a test meter. Populated at import time by the ``_module_*`` factories that
create each singleton, so an instrument cannot exist without its spec and a
spec cannot exist without its instrument.
"""


def _record(spec: _InstrumentSpec) -> _InstrumentSpec:
    """Add *spec* to :data:`_MODULE_INSTRUMENTS`, the module's one registry."""
    _MODULE_INSTRUMENTS[spec.name] = spec
    return spec


def _module_counter(name: str, *, attr: str, unit: str = "", description: str = "") -> Counter:
    """Register and create the counter singleton bound to the module *attr*."""
    spec = _record(
        _InstrumentSpec(name=name, kind="counter", attr=attr, unit=unit, description=description)
    )
    return spec.create_counter(get_meter())


def _module_histogram(
    name: str,
    *,
    attr: str,
    unit: str = "",
    description: str = "",
    boundaries: tuple[float, ...] = (),
) -> Histogram:
    """Register and create the histogram singleton bound to the module *attr*."""
    spec = _record(
        _InstrumentSpec(
            name=name,
            kind="histogram",
            attr=attr,
            unit=unit,
            description=description,
            boundaries=boundaries,
        )
    )
    return spec.create_histogram(get_meter())


def _module_up_down_counter(
    name: str, *, attr: str, unit: str = "", description: str = ""
) -> UpDownCounter:
    """Register and create the up-down counter singleton bound to the module *attr*."""
    spec = _record(
        _InstrumentSpec(
            name=name, kind="up_down_counter", attr=attr, unit=unit, description=description
        )
    )
    return spec.create_up_down_counter(get_meter())


def _module_observable_gauge(
    name: str,
    *,
    callbacks: Sequence[_GaugeCallback],
    attr: str | None = None,
    unit: str = "",
    description: str = "",
) -> ObservableGauge:
    """Register and create an observable gauge.

    Binds the singleton to the module *attr* when one is given; a gauge with
    no *attr* is registered for its callback alone, which is how the
    always-on process gauges are wired.
    """
    spec = _record(
        _InstrumentSpec(
            name=name,
            kind="observable_gauge",
            attr=attr,
            unit=unit,
            description=description,
            callbacks=tuple(callbacks),
        )
    )
    return spec.create_observable_gauge(get_meter())


def _record_scrubbed_error(span: Span, exc: BaseException) -> None:
    """Give *span* a scrubbed error signal for whichever half the call site left unset.

    Why: :func:`safe_start_span` turns the SDK's automatic exception handling
    off (see there), so a call site that does not handle the exception itself
    -- the ``attempt.N`` span in ``worker/_consumer.py``, which wraps user job
    code -- would otherwise export with no error signal at all. Suppressing a
    leak must not cost the signal.

    Each half is supplied only when missing, so the call sites that already
    scrub (``dispatch_batch``, ``cron fire``, the consumer's ``attempt.N``
    span) do not get a duplicate event or have their description rewritten,
    while ``enqueue_span`` -- which marks the span ERROR but records no event
    -- still gets the scrubbed exception text it needs to stay diagnostic.

    A span that is not recording takes neither half: the text would be
    rendered and scrubbed only to be dropped, and rendering is the dominant
    cost of a failed job.
    """
    try:
        if not span.is_recording():
            return
        status_code = getattr(getattr(span, "status", None), "status_code", None)
        needs_status = status_code is not StatusCode.ERROR
        events: Iterable[object] = getattr(span, "events", ())
        needs_event = not any(getattr(event, "name", None) == "exception" for event in events)
        if not (needs_status or needs_event):
            return
        text = render_exception(exc)
        if needs_status:
            # The status description is surrogate-escaped like the event's
            # attributes (the otlp face); NUL handling stays the log
            # channel's recipe.
            span.set_status(StatusCode.ERROR, sanitize_surrogates(text.message))
        if needs_event:
            add_exception_event(span, text)
    except Exception:
        _log.warning("otel-span-error-record-failed", span_name=getattr(span, "name", ""))


@contextlib.contextmanager
def safe_start_span(
    name: str,
    *,
    kind: trace.SpanKind | None = None,
    attributes: Attributes = None,
    links: Sequence[trace.Link] | None = None,
    new_root: bool = False,
) -> Generator[Span, None, None]:
    """Start a span safely, never propagates exceptions from OTel API calls.

    Checks ``_otel_enabled`` first; when ``False``, yields a no-op
    ``NonRecordingSpan``. When ``True``, delegates to
    ``get_tracer().start_as_current_span`` with a ``try/except`` around
    span *creation and entry*, since the SDK starts the span when the
    context manager is entered. Exceptions from code inside the ``with``
    block propagate normally; only OTel API failures (misconfiguration,
    exporter unavailability, a failing sampler or span processor) are
    suppressed.

    When ``new_root=True``, passes an empty ``Context()`` so the span
    has no parent, it is a root span linked (not parented) to the
    ambient trace. This satisfies the "linked, not parented"
    requirement for PRODUCER spans in the cron loop.

    The SDK's own exception handling is switched off and replaced by
    :func:`_record_scrubbed_error`, see the comment at the call below.
    """
    if not _otel_enabled:
        yield trace.NonRecordingSpan(_NOOP_SPAN_CONTEXT)
        return

    ctx: Context | None = Context() if new_root else None

    with contextlib.ExitStack() as stack:
        try:
            span_cm = get_tracer().start_as_current_span(
                name,
                context=ctx,
                kind=kind if kind is not None else trace.SpanKind.INTERNAL,
                attributes=attributes,
                links=links,
                # Why: both default to True, and the SDK derives its event and its
                # status description from the raw ``str(exc)`` with no hook to
                # override it. At every call site that scrubs and re-raises, that
                # emitted a second, unscrubbed ``exception`` event and overwrote
                # the scrubbed status description -- shipping the Postgres detail
                # row values (idempotency_key / identity_key / fairness_key, all
                # caller-supplied) straight to the telemetry backend, undoing
                # ``_redact_exc`` entirely. No source-level guard can see this:
                # the leaking call is made by the SDK, not by TaskQ.
                record_exception=False,
                set_status_on_exception=False,
            )
            # The real SDK starts the span on ``__enter__``, not on the
            # ``start_as_current_span`` call, so a failing provider, sampler or
            # processor surfaces here. ``ExitStack`` registers the exit only
            # after a successful entry, leaving a failed manager unexited.
            span = stack.enter_context(span_cm)
        except Exception as exc:
            _log.warning(
                "otel-span-creation-failed",
                span_name=name,
                error_type=type(exc).__name__,
                error=safe_str(exc),
            )
            yield trace.NonRecordingSpan(_NOOP_SPAN_CONTEXT)
            return

        try:
            yield span
        except Exception as exc:
            # ``Exception``, not ``BaseException``: mirrors what the SDK's own
            # ``use_span`` catches, so cancellation semantics are unchanged.
            _record_scrubbed_error(span, exc)
            raise


def record_cancel_requested() -> None:
    """Bump the cancel-requested counter.
    This counter is unconditional:
    incremented once per ``JobsClient.cancel()`` call regardless of
    ``cancellation_initiated`` outcome.
    """
    try:
        _cancellation_requested.add(1)
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.cancellation.requested")


_cancellation_requested = _module_counter(
    "taskq.cancellation.requested", attr="_cancellation_requested"
)

_cancels_actored = _module_counter(
    "taskq.jobs.cancels_actored",
    attr="_cancels_actored",
    description=(
        "Operator cancel requests this worker observed in its cancel-poll "
        "and began acting on (the cooperative observation, or the "
        "PG-observation fast-advance when the request was first seen at "
        "FORCED), labeled by actor. The EXECUTING side of the cancel "
        "story: taskq.cancellation.requested counts what the ISSUING "
        "process incremented and dies with it, while this counter moves "
        "on the worker whose heartbeat poll is the durable surface, so a "
        "CLI cancel is visible in the worker scrape even after the "
        "issuing process has exited. Attributes: actor (the running "
        "job's registered actor name, bounded cardinality)."
    ),
    unit="1",
)


def record_cancel_actored(actor: str) -> None:
    """Count one operator cancel the worker began acting on, labeled by actor.

    Called from the cancel controller's first-observation arms only
    (``worker/cancel.py``): the phase-1 cooperative observation, the
    PG-observation fast-advance when the local phase was still NONE, and
    the phase-2 escalation that proves a request appeared between the poll
    and its write. The shutdown orchestrator's FORCING probe is the fourth
    site (``worker/shutdown.py``): its escalation landing on a row still at
    ``cancel_phase = 1`` proves an operator asked, and no later tick can
    record that request once the probe restamps the origin OPERATOR. A
    re-issue arm or a later tick walking an already-observed row records
    nothing, so one cancel request is one increment no matter how many
    heartbeat ticks it spans.

    Unconditional (not gated by ``_otel_enabled``), like the other
    cancel-plane counters: a cancel the operator asked for and the fleet
    cannot see acting on is the exact defect this counter exists to
    expose, and it must survive an exporter misconfiguration.
    """
    try:
        _cancels_actored.add(1, {"actor": actor})
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.jobs.cancels_actored")


_backpressure_errors = _module_counter(
    "taskq.backpressure.errors",
    attr="_backpressure_errors",
    description=(
        "Synchronous backpressure signals raised at enqueue. "
        "Attributes: actor (registered actor name, bounded cardinality; the "
        "workflow name for workflow-run admission), kind ('max_pending' | "
        "'max_pending_lock_timeout' | 'unique_for_lock_timeout' | "
        "'idempotency_lock_timeout' | 'max_active_runs' | "
        "'max_active_runs_lock_timeout'). The unique_for/idempotency "
        "lock-timeout kinds count identity serialization, not capacity; the "
        "max_pending/max_active_runs lock-timeout kinds count bounded "
        "admission waits beside their typed errors."
    ),
)


def record_backpressure_error(actor: str, *, kind: str = "max_pending") -> None:
    """Bump the backpressure.errors counter.

    Unconditional (not gated by ``_otel_enabled``): backpressure errors are
    safety-critical signals that must be counted even when OTel is disabled,
    so operators always have visibility into enqueue rejections. ``kind``
    is the bounded enum named on the counter: the two capacity kinds, the
    two identity-serialization lock-timeout kinds that count their
    refusals beside the typed errors' warning logs, and the two
    workflow active-run admission kinds.
    """
    try:
        _backpressure_errors.add(1, {"actor": actor, "kind": kind})
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.backpressure.errors")


def _resolve_error_type(error_type: str | None) -> str:
    """Resolve the ``error_type`` label value for a failure counter.

    The established failure-counter idiom (``record_progress_publish_failure``,
    ``record_reservation_reclaim_drain_failure``) takes the exception class
    name explicitly. The recorders swept onto that idiom are called from
    ``except`` blocks whose call sites predate the label, so an omitted
    *error_type* derives from the exception currently being handled
    (``sys.exception()``). Callers outside an exception handler pass the label
    explicitly.
    With no explicit value and no active exception the label falls back to
    the fixed ``"unknown"`` value: the value set stays a closed class set ,
    the exception types these paths can raise, plus that one constant ,
    never caller-supplied text, so the label cannot mint unbounded series
    the way an identity value would.
    """
    if error_type is not None:
        return error_type
    active = sys.exception()
    return type(active).__name__ if active is not None else "unknown"


_capacity_refresh_failures = _module_counter(
    "taskq.backpressure.capacity_refresh_failures",
    attr="_capacity_refresh_failures",
    description=(
        "Failed refreshes of the enqueue-side actor_config capacity cache. "
        "Attributes: degraded ('stale_snapshot' when a previous snapshot is "
        "still being served, 'no_snapshot' when the cache never loaded and "
        "every enqueue is falling back to the @actor literal), error_type "
        "(exception class name, a closed set; see _resolve_error_type)."
    ),
    unit="1",
)


def record_capacity_refresh_failure(*, has_snapshot: bool, error_type: str | None = None) -> None:
    """Count a failed capacity-cache refresh.

    The cache fails OPEN by design -- it keeps the last snapshot, or falls back
    to the ``@actor`` literal, and stamps ``refreshed_at`` so a sick backend is
    not re-queried on every enqueue. That reasoning is sound; the problem was
    that a load-shedding gate which relaxes precisely when the backend is
    degraded had no signal an operator could alert on, only a warning log.

    ``has_snapshot=False`` is the materially worse case: the first refresh at
    process start failed, so there is no stored data at all and every enqueue
    enforces the code literal rather than the operator's tightened
    ``max_pending`` -- for a full TTL at a time, indefinitely while the backend
    stays sick.

    ``error_type`` is the exception class name; omitted, it derives from the
    exception being handled (``_resolve_error_type``), the call site records
    from the refresh read's ``except`` block.

    Unconditional (not gated by ``_otel_enabled``) for the same reason as
    ``record_backpressure_error``: this is a safety-critical signal.
    """
    try:
        _capacity_refresh_failures.add(
            1,
            {
                "degraded": "stale_snapshot" if has_snapshot else "no_snapshot",
                "error_type": _resolve_error_type(error_type),
            },
        )
    except Exception:
        _log.warning(
            "otel-metric-record-failed",
            instrument_name="taskq.backpressure.capacity_refresh_failures",
        )


_deadline_exceeded_sweep_jobs_failed = _module_counter(
    "taskq.deadline_exceeded_sweep.jobs_failed",
    attr="_deadline_exceeded_sweep_jobs_failed",
    description="Jobs transitioned to failed by the deadline-exceeded sweep, labeled by actor.",
    unit="1",
)


def record_deadline_exceeded_swept(actor: str, count: int = 1) -> None:
    """Bump the deadline-exceeded sweep counter.

    Unconditional (not gated by ``_otel_enabled``): deadline-exceeded sweeps
    indicate jobs that violated their execution budget, a correctness signal
    that must be counted even when OTel is disabled, so operators always have
    visibility into sweep activity.
    """
    try:
        _deadline_exceeded_sweep_jobs_failed.add(count, {"actor": actor})
    except Exception:
        _log.warning(
            "otel-metric-record-failed", instrument_name="taskq.deadline_exceeded_sweep.jobs_failed"
        )
    # The sweep's arm of the whole-job deadline, on the timeouts family
    # beside the handler arms (gated, unlike the sweep counter above).
    record_job_timeout(actor, kind="schedule_to_close", count=count)


_reclaimed_jobs = _module_counter(
    "taskq.jobs.reclaimed",
    attr="_reclaimed_jobs",
    description=(
        "Running jobs reclaimed by the expired-locks sweep (the holder broke "
        "its liveness promise - lease expiry or heartbeat timeout), labeled "
        "by actor and disposition: repended (attempts remained, the row went "
        "back to pending on its retry curve), crashed (budget exhausted, "
        "terminal), cancelled (a cancel request was in-flight when the "
        "holder died - the honest terminal label)."
    ),
    unit="1",
)


def record_reclaimed_jobs(actor: str, disposition: str, count: int = 1) -> None:
    """Bump the per-actor, per-disposition reclaimed-jobs counter.

    Unconditional (not gated by ``_otel_enabled``): a reclaim is a worker
    death the fleet recovered from -- the same class of fleet-health
    signal as :func:`record_deadline_exceeded_swept`, which must be
    counted even when OTel is disabled. Recorded aggregated per (actor,
    disposition) after the sweep's transaction, by the Postgres sweep
    (from its RETURNING) and by the in-memory twin alike, so the two
    backends' label sets cannot drift. The disposition values are the
    code-fixed enum ``repended`` / ``crashed`` / ``cancelled``
    (``taskq.backend._sweeps._RECLAIM_DISPOSITIONS``); ``actor`` flows
    through registration like every other actor-labeled instrument.
    """
    try:
        _reclaimed_jobs.add(count, {"actor": actor, "disposition": disposition})
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.jobs.reclaimed")


_caller_page_deferrals = _module_counter(
    "taskq.jobs.caller_page_deferrals",
    attr="_caller_page_deferrals",
    description=(
        "Crashed-reclaim deferrals granted to a caller-held page: the sweep "
        "found an expired running row still carrying the caller page's hold "
        "mark and granted it one lease instead of reclaiming it. The mark "
        "only counts AFTER the caller's page commits: while the transaction "
        "is open its row lock and uncommitted mark are invisible to the "
        "sweep, which steps over the row. A steady rate here is a fleet "
        "carrying caller transactions longer than the claim lease - the "
        "pages it cannot renew - and it is the benign counterpart of "
        "taskq.jobs.reclaimed, which counts the crashes. Labeled by actor, "
        "like the reclaim counter it sits beside."
    ),
    unit="{row}",
)


def record_caller_page_deferrals(actor: str, count: int = 1) -> None:
    """Count the caller-page deferral grants one sweep call made.

    Unconditional (not gated by ``_otel_enabled``), for the same reason as
    :func:`record_reclaimed_jobs`: a deferral is a maintenance-loop outcome
    that must be visible even when OTel exporters are off. Aggregated per
    actor after the sweep's transaction.
    """
    try:
        _caller_page_deferrals.add(count, {"actor": actor})
    except Exception:
        _log.warning(
            "otel-metric-record-failed", instrument_name="taskq.jobs.caller_page_deferrals"
        )


_chain_barrier_settled = _module_counter(
    "taskq.workflows.chain_barrier.settled",
    attr="_chain_barrier_settled",
    description=(
        "Chain barriers settled, by outcome and by the seat that settled "
        "them. outcome=released is the healthy reactive release; "
        "outcome=failed_parent is a chain that failed (the barrier's record "
        "names the row); outcome=flow_dead is a run that terminalized with "
        "its barrier still armed; outcome=cancelled_source is a barrier whose "
        "chain source was cancelled, so the run it belongs to can never drain "
        "it (the record names the cancelled source). seat=reactive is a "
        "finalize's own tx2, "
        "seat=healer is the bounded sweep arm catching the crash window "
        "between the two finalize transactions. A healer-only rate means the "
        "reactive seat is missing; a failed_parent/flow_dead/cancelled_source "
        "rate means runs are dying before their chains drain."
    ),
    unit="1",
)


def record_chain_barrier_settled(count: int, *, outcome: str, seat: str) -> None:
    """Count settled chain barriers by outcome and seat.

    Unconditional (not gated by ``_otel_enabled``): a fenced barrier is a run
    that can never reach its downstream work, the same class of durable-state
    signal as :func:`record_reclaimed_jobs`. Both labels are closed sets
    (``released``/``failed_parent``/``flow_dead``/``cancelled_source`` and
    ``reactive``/``healer``).
    """
    try:
        _chain_barrier_settled.add(count, {"outcome": outcome, "seat": seat})
    except Exception:
        _log.warning(
            "otel-metric-record-failed", instrument_name="taskq.workflows.chain_barrier.settled"
        )


_workflow_fork_duration = _module_histogram(
    "taskq.workflow.fork.duration_seconds",
    attr="_workflow_fork_duration",
    description=(
        "Duration of the entire fork lifecycle on every exit path: pre-write "
        "reads, lock-free idempotent adoptions, validation/budget refusals, "
        "and the write transaction. outcome=created is a fresh fork; "
        "outcome=replayed is an idempotent adoption; outcome=timeout is a "
        "preflight refusal or rolled-back write that exceeded a bound; "
        "outcome=error is any other refusal or failure. A timeout or error "
        "rate is the fork failure path "
        "becoming visible, not just the successes."
    ),
    unit="s",
    # Seconds-scaled buckets covering fast adoptions/refusals through the
    # 15s statement ceiling and 30s default write deadline; without explicit
    # boundaries the SDK defaults to 0..10000 ms buckets.
    boundaries=(
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
        10.0,
        15.0,
        30.0,
    ),
)

_workflow_fork_timeouts = _module_counter(
    "taskq.workflow.fork.timeouts",
    attr="_workflow_fork_timeouts",
    description=(
        "Fork phases that exceeded a bound, labeled by reason: "
        "reason=statement_timeout is the per-statement ceiling "
        "(server-side GUC or a pool's client command_timeout); "
        "reason=lock_timeout is the bounded wait for a locked row losing its "
        "race; reason=deadline is the phase's outer deadline. Covers both "
        "pre-write validation reads and the write transaction; the "
        "accompanying warning log carries the phase. All are typed, retryable "
        "refusals (the HTTP surfaces answer 504), never a generic database "
        "outage."
    ),
    unit="1",
)


def record_workflow_fork_duration(elapsed_s: float, *, outcome: str) -> None:
    """Record one fork lifecycle exit by outcome.

    Unconditional (not gated by ``_otel_enabled``): the single ``finally``
    around the whole :func:`~taskq.workflows.fork.execute_fork` lifecycle
    records on every exit (created, replayed, timeout, and the refusals a
    rejecting fleet produces) so failure paths stay visible.
    ``outcome`` is the closed set
    ``created``/``replayed``/``timeout``/``error``.
    """
    try:
        _workflow_fork_duration.record(elapsed_s, {"outcome": outcome})
    except Exception:
        _log.warning(
            "otel-metric-record-failed", instrument_name="taskq.workflow.fork.duration_seconds"
        )


def record_workflow_fork_timeout(*, reason: str) -> None:
    """Count one refused or rolled-back fork phase by which bound fired.

    Unconditional: the counter is the failure path's own signal (a metric
    that only fired on success would be a failure dressed as success).
    ``reason`` is the closed set
    ``statement_timeout``/``lock_timeout``/``deadline``.
    """
    try:
        _workflow_fork_timeouts.add(1, {"reason": reason})
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.workflow.fork.timeouts")


#: Why the ``queue`` label is capped on the job-side instruments
#: ------------------------------------------------------------
#: Unlike ``actor`` (bounded by the registered actor set the user ships),
#: ``queue`` is caller-supplied per enqueue and only charset-validated
#: (``backend/_protocol.py``) -- nothing bounds it.  5,000 distinct queue
#: names minted 100k+ time series and 763ms scrapes in the cardinality
#: bench, and the failure mode is the Azure Monitor one described in the
#: ``worker_id`` note below: throttled ingestion across every custom metric
#: in the subscription, not repairable after the fact.  So the four
#: job-side emitters admit the first ``_MAX_QUEUE_LABEL_VALUES`` distinct
#: names a process sees (the ~100-values-per-dimension ceiling Azure's
#: guidance sets) and collapse everything past the cap onto the fixed
#: ``_other_`` value.  The cap never evicts: admitted names keep their own
#: series for the life of the process, so steady-state traffic on real
#: queues is unaffected and the series count is hard-bounded at cap + 1.
#: Per-queue attribution is not lost -- the queue name rides on the
#: enqueue/dispatch/consume span attributes and log lines, where
#: cardinality is free.
#:
#: The admission check runs on the emitting (event-loop) thread only and
#: is never iterated by the SDK reader thread, so the rebind discipline
#: below does not apply; the worst a racing thread could do is admit one
#: name past the cap, which stays bounded.

_MAX_QUEUE_LABEL_VALUES: int = 100
_QUEUE_LABEL_OVERFLOW: str = "_other_"

_queue_label_values: set[str] = set()


def _admitted_label_value(admitted: set[str], value: str, cap: int, overflow: str) -> str:
    """Return *value*, or the fixed *overflow* label once *cap* distinct
    values are admitted.

    The shared first-N-then-overflow core of :func:`_bounded_queue` and
    :func:`_bounded_cron_actor`: admission never evicts, so an admitted
    value keeps its own series for the life of the process and the series
    count is hard-bounded at cap + 1 no matter how many distinct values
    the callers mint.
    """
    if value in admitted:
        return value
    if len(admitted) >= cap:
        return overflow
    admitted.add(value)
    return value


def _bounded_queue(queue: str) -> str:
    """Return *queue*, or the fixed overflow label once the cap is reached.

    See the cardinality note above.
    """
    return _admitted_label_value(
        _queue_label_values, queue, _MAX_QUEUE_LABEL_VALUES, _QUEUE_LABEL_OVERFLOW
    )


def bounded_queue_label(queue: str) -> str:
    """The label-bound cardinality cap's public obs-layer seam: the same
    first-N-then-overflow admission :func:`_bounded_queue` applies, for
    the obs-internal consumers outside this module (the claim-health
    gauges) that must not reach the private helper by name."""
    return _bounded_queue(queue)


_published_messages = _module_counter(
    "messaging.client.published.messages",
    attr="_published_messages",
    description=(
        "Count of jobs enqueued, labeled by actor and queue "
        "(queue capped at the first _MAX_QUEUE_LABEL_VALUES distinct "
        "names per process; overflow collapses to '_other_')."
    ),
    unit="1",
)


def record_published_message(actor: str, queue: str) -> None:
    """Bump the published-messages counter.

    Called after successful enqueue, outside the PRODUCER span body,
    to ensure sampling independence.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _published_messages.add(1, {"actor": actor, "queue": _bounded_queue(queue)})


_dispatch_duration = _module_histogram(
    "taskq.dispatch.duration",
    attr="_dispatch_duration",
    description=(
        "Dispatch query latency (SQL execution only), labeled by queue "
        "(capped -- see _bounded_queue)."
    ),
    unit="s",
    # Seconds-scaled buckets: TaskQDispatchLatencyHigh reads p99 off this
    # histogram at a 50ms threshold, and the SDK's default boundaries are
    # the 0..10000 set (unit-agnostic), which renders every healthy
    # sub-50ms dispatch as a ~4.95s p99 - the alert firing on a healthy
    # fleet (review proven: mass in the le=5s bucket quantiles to 4.95).
    boundaries=(
        0.001,
        0.0025,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
    ),
)


def record_dispatch_duration(queue: str, elapsed: float) -> None:
    """Record dispatch query latency on the histogram.

    Called outside the ``dispatch`` span body for sampling independence.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _dispatch_duration.record(elapsed, {"queue": _bounded_queue(queue)})


_pool_acquire_duration = _module_histogram(
    "taskq.dispatch.pool_acquire_duration",
    attr="_pool_acquire_duration",
    description=(
        "Dispatch round pool-acquire wait (no SQL), labeled by queue "
        "(capped -- see _bounded_queue). Kept apart from "
        "taskq.dispatch.duration, whose contract is SQL execution "
        "latency only: a pool-exhausted pod's multi-second zero-query "
        "waits would otherwise inflate the query-latency percentiles of "
        "pods running healthy SQL."
    ),
    unit="s",
    # Seconds-scaled: healthy waits are sub-second, pool exhaustion runs
    # to the dispatcher command timeout; the SDK's default 0..10000
    # boundaries cannot express that range usefully.
    boundaries=(
        0.001,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
        10.0,
        30.0,
    ),
)


def record_pool_acquire_duration(queue: str, elapsed: float) -> None:
    """Record the dispatch round's pool-acquire wait on the histogram.

    Called outside the ``dispatch`` span body for sampling independence.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _pool_acquire_duration.record(elapsed, {"queue": _bounded_queue(queue)})


_dispatch_failures = _module_counter(
    "taskq.dispatch.failures",
    attr="_dispatch_failures",
    description=(
        "Count of dispatch rounds that raised before returning a claim set, "
        "labeled by queue (capped -- see _bounded_queue) and error_type "
        "(exception class name, a closed set; see _resolve_error_type). A "
        "producer that fails every round emits successful-looking silence on "
        "every other dispatch signal; this counter is what separates a "
        "failing producer from an idle queue without reading logs, and "
        "error_type separates a self-healing class (a lock timeout, a "
        "connection reset) from a permanent one (an auth failure, schema "
        "drift)."
    ),
    unit="1",
)


def record_dispatch_failure(queue: str, error_type: str | None = None) -> None:
    """Bump the dispatch-failure counter.

    Called from the dispatch round's exception path, outside the span body
    for sampling independence.  ``error_type`` is the exception class name;
    omitted, it derives from the exception being handled
    (``_resolve_error_type``), every call site records from an ``except``
    block, so the derived value is the caught exception's class.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _dispatch_failures.add(
        1, {"queue": _bounded_queue(queue), "error_type": _resolve_error_type(error_type)}
    )


type QueueClaimTranche = Literal["reserved", "elastic"]
"""Which capacity tranche a budgeted claim filled."""

type BudgetedDispatchStage = Literal["acquire", "resolve_state", "pass1", "pass2"]
"""Which stage of a budgeted dispatch round raised."""

_worker_queue_claims = _module_counter(
    "taskq.worker.queue_claims",
    attr="_worker_queue_claims",
    description=(
        "Jobs claimed in budgeted dispatch mode, labeled by routing queue "
        "(capped -- see _bounded_queue) and tranche ('reserved' | 'elastic')."
    ),
    unit="1",
)


def record_worker_queue_claims(queue: str, *, tranche: QueueClaimTranche, count: int = 1) -> None:
    """Count rows claimed for *queue* under *tranche* ('reserved' or 'elastic')."""
    if not _otel_enabled or count <= 0:
        return
    _worker_queue_claims.add(count, {"queue": _bounded_queue(queue), "tranche": tranche})


_budgeted_round_duration = _module_histogram(
    "taskq.dispatch.budgeted_round_duration",
    attr="_budgeted_round_duration",
    description=(
        "Total wall-clock duration of a budgeted dispatch round (including pool "
        "acquisition wait, queue-state resolution, Pass 1, and Pass 2 through "
        "completion or failure)."
    ),
    unit="s",
    boundaries=(
        0.001,
        0.0025,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
    ),
)


def record_budgeted_dispatch_duration(elapsed: float) -> None:
    """Record total duration of one budgeted dispatch round (called in ``finally``)."""
    if not _otel_enabled:
        return
    _budgeted_round_duration.record(elapsed)


_budgeted_round_failures = _module_counter(
    "taskq.dispatch.budgeted_round_failures",
    attr="_budgeted_round_failures",
    description=(
        "Budgeted dispatch rounds that failed, labeled by stage "
        "('acquire' | 'resolve_state' | 'pass1' | 'pass2')."
    ),
    unit="1",
)


def record_budgeted_dispatch_failure(*, stage: BudgetedDispatchStage) -> None:
    """Count a budgeted dispatch round failure at *stage*."""
    if not _otel_enabled:
        return
    _budgeted_round_failures.add(1, {"stage": stage})


_corrupt_dispatch_rows = _module_counter(
    "taskq.dispatch.corrupt_rows",
    attr="_corrupt_dispatch_rows",
    description=(
        "Count of claimed rows whose jsonb columns could not be decoded to "
        "the row contract, labeled by queue (capped -- see _bounded_queue) "
        "and column (a closed set: payload, metadata, progress_state, "
        "result). Each counted row is terminally failed in the same round "
        "with error_class='CorruptJobDataError', so a poisoned row is "
        "visible here instead of as a producer loop that keeps dying on "
        "the unexpected-failure backstop."
    ),
    unit="1",
)


def record_corrupt_dispatch_row(queue: str, column: str) -> None:
    """Bump the corrupt-claimed-row counter.

    Called from the dispatch round's per-row decode path. ``column`` is
    the jsonb column that refused to decode (a closed set). Respects
    ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _corrupt_dispatch_rows.add(1, {"queue": _bounded_queue(queue), "column": column})


_consumed_messages = _module_counter(
    "messaging.client.consumed.messages",
    attr="_consumed_messages",
    description=(
        "Count of jobs consumed, labeled by actor, queue (capped -- see "
        "_bounded_queue), and outcome."
    ),
    unit="1",
)


def record_consumed_message(actor: str, queue: str, *, outcome: ConsumedOutcome) -> None:
    """Bump the consumed-messages counter.

    Called after job completion, outside the CONSUMER span body,
    to ensure sampling independence.
    Respects ``_otel_enabled``, no-op when False.

    ``outcome`` is the closed :data:`ConsumedOutcome` set. A consumer-path
    ``AttemptOutcome`` of ``"scheduled"`` (retry, snooze, admission denial)
    is recorded as exactly that, the row went back to the queue, never
    as ``abandoned``, which is the operator-cancel outcome and has its own
    counter (:func:`record_job_abandoned`). A ``"noop"`` attempt consumed
    nothing and must not reach this recorder.
    """
    if not _otel_enabled:
        return
    _consumed_messages.add(1, {"actor": actor, "queue": _bounded_queue(queue), "outcome": outcome})


def record_attempt_failure(actor: str, error_type: str | None = None, *, retryable: bool) -> None:
    """Count one attempt that ended in an actor failure, retried or terminal.

    Called from the failure handlers (``worker/_handlers.py``) once per
    handled exception, after the retry decision and before the terminal
    write: an attempt that raised failed whether or not the row write that
    follows lands, and the consumed-messages ``outcome`` says what happened
    to the row. ``retryable`` is the classifier's decision, ``true`` when
    the attempt is rescheduled for another try, ``false`` when the failure
    is terminal (a non-retryable class, or the attempt budget exhausted) ,
    which is what a retry-rate alert reads. ``error_type`` is the exception
    class name; omitted, it derives from the exception being handled
    (``_resolve_error_type``): a closed set, never caller text.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.jobs.attempt_failures",
        description=(
            "Attempts that ended in an actor failure. Attributes: actor, "
            "error_type (exception class name, a closed set; see "
            "_resolve_error_type), retryable ('true' when the attempt is "
            "rescheduled for another try, 'false' when the failure is "
            "terminal). The failure share of consumed outcome='scheduled'."
        ),
    ).add(
        1,
        {
            "actor": actor,
            "error_type": _resolve_error_type(error_type),
            "retryable": "true" if retryable else "false",
        },
    )


def record_job_abandoned(actor: str) -> None:
    """Count one job abandoned by an operator cancel that outlasted its graces.

    Called from ``mark_abandoned`` on both backends once the abandon write
    applied: the actor was asked to stop, then forced, and never exited, so
    the row is taken from it. Shutdowns never produce this, a deploy
    interrupts running attempts back to the fleet instead, which is why
    any non-zero rate is worth a page. Attributes: actor.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.jobs.abandoned",
        description=(
            "Jobs abandoned: an operator cancel outlasted the cooperative and "
            "forced grace periods and the running attempt was taken away. "
            "Never produced by a shutdown (those interrupt). Attributes: actor."
        ),
    ).add(1, {"actor": actor})


def record_loop_stall_attribution(actor: str | None, *, kind: str) -> None:
    """Count one event-loop stall attributed to the frame holding the GIL.

    Called from the loop-lag watchdog's daemon thread at the stall's warn
    and trip tiers: sampling the main thread's current frame from there is
    the only attribution that works mid-block, and it needs no loop
    cooperation. ``actor`` is ``None`` when no registered actor function
    appeared in the sampled stack (the block sits under taskq's own code
    or a non-actor coroutine). Respects ``_otel_enabled``, no-op when
    False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.worker.loop_stall_attributions",
        description=(
            "Event-loop scheduling stalls attributed to the synchronous work "
            "holding the interpreter while the loop could not schedule. "
            "kind='blocking_call' marks a synchronous call that released the "
            "GIL (I/O wait, a subprocess); kind='gil_held' marks synchronous "
            "work that held it (a C extension without GIL release, or a hot "
            "pure-Python loop). The actor label names the registered actor "
            "function whose frame sat under the blocking call; run it down by "
            "moving the cited work off the event loop. Attributes: actor, kind."
        ),
    ).add(
        1,
        {
            "actor": (_bounded_cron_actor(actor) if actor is not None else _ACTOR_LABEL_OVERFLOW),
            "kind": kind,
        },
    )


_process_duration = _module_histogram(
    "messaging.process.duration",
    attr="_process_duration",
    description=(
        "Job execution duration, labeled by actor, queue (capped -- see "
        "_bounded_queue) and outcome (the consumed-messages outcome set), so "
        "a timed-out or failed attempt's duration is not folded into the "
        "success distribution."
    ),
    unit="s",
    # Seconds-scaled buckets: the ops playbook reads p95/p50 off the
    # outcome-split distributions ("p95 far above p50"), and the SDK's
    # default 0..10000 boundaries render every sub-5s attempt as a ~4.95s
    # quantile - the documented read impossible.
    boundaries=(
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
        10.0,
        30.0,
        60.0,
        120.0,
        300.0,
        600.0,
    ),
)


def record_process_duration(
    actor: str, queue: str, elapsed: float, *, outcome: ConsumedOutcome
) -> None:
    """Record job execution duration on the histogram.

    Called outside the CONSUMER span body for sampling independence, with
    the same ``outcome`` the consumed-messages counter records for the
    attempt: a ``start_to_close`` timeout lands at exactly the budget and
    a failure at whatever it took, and either would drag a success
    percentile if the distributions were shared.
    Respects ``_otel_enabled``, no-op when False.
    Finer resolution is an operator's SDK View away (the shipped
    boundaries are seconds-scaled, not operator-tuned).
    """
    if not _otel_enabled:
        return
    _process_duration.record(
        elapsed, {"actor": actor, "queue": _bounded_queue(queue), "outcome": outcome}
    )


def record_queue_wait(actor: str, queue: str, waited_seconds: float) -> None:
    """Record how long a job waited from eligibility to claim.

    Called once per dispatch from the claimed row's own server-clock
    stamps: ``started_at - scheduled_at``, eligibility to claim. The
    per-job companion of the sampled ``oldest_pending_age_seconds``: the
    gauge shows the head of the line, this histogram shows what every
    dispatched job actually waited, retries and re-pends included. Labels
    are the job-side pair (actor, queue capped as everywhere).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_histogram(
        "taskq.jobs.queue_wait_seconds",
        description=(
            "Seconds a job waited between becoming eligible (scheduled_at) "
            "and being claimed (started_at), both server-clock stamps on the "
            "dispatched row. Attributes: actor, queue (capped, see "
            "_bounded_queue)."
        ),
        unit="s",
        # Seconds-scaled: the ops playbook reads this histogram's p99
        # ("queue_wait p99 rises with flat depth is dispatch starvation");
        # sub-second waits need sub-second buckets.
        boundaries=(
            0.001,
            0.005,
            0.01,
            0.025,
            0.05,
            0.1,
            0.25,
            0.5,
            1.0,
            2.5,
            5.0,
            10.0,
            30.0,
            60.0,
            120.0,
            300.0,
            600.0,
            1200.0,
            3600.0,
        ),
    ).record(waited_seconds, {"actor": actor, "queue": _bounded_queue(queue)})


type TimeoutKind = Literal["start_to_close", "schedule_to_close"]
"""Which budget a job exceeded, the closed ``kind`` label set of
``taskq.jobs.timeouts``."""


def record_job_timeout(actor: str, *, kind: TimeoutKind, count: int = 1) -> None:
    """Count *count* jobs that exceeded a time budget.

    ``start_to_close`` is recorded at the timeout handler once per
    attempt that hit its per-attempt budget, retried or not.
    ``schedule_to_close`` is recorded wherever the whole-job deadline is
    what ended it: the deadline sweep (which counts a batch at a time),
    and the handler arms where the backend's deadline arbitration refused
    a retry, a snooze or a denial's requeue with ``DeadlineExceeded``.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.jobs.timeouts",
        description=(
            "Jobs that exceeded a time budget. Attributes: actor, kind "
            "('start_to_close', the per-attempt budget, at the timeout "
            "handler; 'schedule_to_close', the whole-job deadline, at the "
            "deadline sweep and the handler arms the backend refused with "
            "DeadlineExceeded)."
        ),
    ).add(count, {"actor": actor, "kind": kind})


#: Why identity values are not metric dimensions
#: ------------------------------------------------
#: ``worker_id`` is a fresh UUID per worker process. Azure Monitor counts every
#: unique (metric, dimension key, dimension value) combination seen in 12 hours
#: as an active time series, caps a subscription at 50,000 of them per region,
#: and advises staying under ~100 values per dimension. On Kubernetes every
#: deploy, restart and autoscale event mints a new ``worker_id``, so the
#: dimension grows without bound -- and the failure mode is throttled ingestion
#: across every custom metric in the subscription, with no backfill of what was
#: dropped. Not repairable after the fact, so it is not carried at all.
#:
#: The signal is not lost: per-worker and per-schedule attribution lives on
#: spans and log lines, where cardinality is free (``worker_id`` is bound via
#: contextvars onto every log line; ``taskq.worker_id`` and
#: ``taskq.cron_schedule_id`` are cron-fire span attributes; ``schedule_id``
#: is on the ``cron fired`` / ``cron fire failed`` / ``cron schedule
#: auto-disabled`` log lines).
#:
#: ``schedule_id`` was the one identity-like dimension that survived the
#: ``worker_id`` campaign, on the argument that schedules are a bounded set
#: an operator creates by hand.  That argument does not hold:
#: cron_schedules rows are runtime-creatable (``create_schedule`` is public
#: client API, and the admin UI exposes it), each minting a fresh per-row
#: UUID, so the value set is unbounded by construction -- nothing the
#: library ships caps it.  ``taskq.cron.consecutive_failures`` is therefore
#: labeled by ``actor`` -- a premise that needs its own guard, because the
#: failure path emits the raw schedule-row actor and schedule rows accept
#: any string at creation time, so the label is capped at the emitter
#: (``_bounded_cron_actor`` below) rather than carried as-is.  The
#: alerting purpose survives the relabel: the series carries the actor's
#: outstanding failure count and both directions hold, because each tick
#: reconciles it against the database's own sum read over the whole
#: ``cron_schedules`` table (``reconcile_cron_failures``) rather than
#: accumulating this process's deltas -- an enable, disable or delete
#: performed anywhere in the fleet self-corrects on the next tick with
#: due work, and the value returns to zero when no schedule is failing.
#: What the summed value loses -- which schedule -- no shipped consumer
#: ever read: ``cron_schedules.last_fire_error`` names it, and
#: per-schedule debugging lives on the log lines and span attributes
#: named above.
#:
#: The ``worker_id`` parameters below are kept: they are part of the published
#: ``taskq.obs`` surface, and dropping them would be a breaking change for a
#: value the callers already have to hand.

_lock_expires_in_seconds = _module_histogram(
    "taskq.lock.expires_in_seconds",
    attr="_lock_expires_in_seconds",
    description=(
        "Lease remaining on this worker's job locks at the moment the "
        "heartbeat's jobs-lock UPDATE landed: lock_lease minus the gap since "
        "the previous beat's UPDATE, measured, so a late or failed tick "
        "lowers the sample. 0 when the beat landed after expiry. Under "
        "threshold-gated renewal the sample is stamped on every successful "
        "beat (renewed or not), so it measures the beat cadence, the floor "
        "the renewal threshold keeps is pinned by tests, not by this "
        "histogram. No dimensions."
    ),
    unit="s",
    boundaries=(0, 5, 10, 15, 20, 30, 45, 60),
)


def record_lock_expires_in_seconds(worker_id: str, remaining_ttl: float) -> None:
    """Record the measured remaining lock TTL on the histogram.

    Called in heartbeat.py at each successful renewal after the first,
    with the lease the previous renewal stamped minus the time elapsed
    since, a measurement, never the configured constant, so the
    lock-expiry alert can fire when renewals run late.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    del worker_id  # Why: not a dimension -- see the cardinality note above.
    _lock_expires_in_seconds.record(remaining_ttl)


_heartbeat_misses = _module_counter(
    "taskq.heartbeat.misses",
    attr="_heartbeat_misses",
    description="Heartbeat renewal failures.",
    unit="1",
)

_lease_renewal_skipped = _module_counter(
    "taskq.heartbeat.lease_renewal_skipped",
    attr="_lease_renewal_skipped",
    description=(
        "Due job-lock leases a heartbeat beat could not renew because "
        "another transaction held the row (the lock-first renewal's "
        "SKIP LOCKED winner set). One dimension, at_risk (true/false): true "
        "when the row's earliest reclaim deadline - its lock lease, or an "
        "active per-job heartbeat_timeout when that is sooner - lapses "
        "before the next beat can renew it. A steady rate of at_risk=true "
        "means the worker is holding jobs whose reclaim deadline passes "
        "under a caller-owned transaction - the reclaim sweep will hand "
        "them back."
    ),
    unit="{row}",
)


def record_lease_renewal_skipped(skipped: int, *, at_risk: bool) -> None:
    """Count the due leases one beat stepped over (SKIP LOCKED).

    Called in heartbeat.py on a beat whose lock-first renewal skipped rows,
    with the separate count for this ``at_risk`` class. A row is at risk when
    its earliest reclaim deadline (lock lease or active heartbeat_timeout)
    lapses before the next beat. Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lease_renewal_skipped.add(skipped, {"at_risk": "true" if at_risk else "false"})


def record_heartbeat_miss(worker_id: str) -> None:
    """Bump the heartbeat.misses counter.

    Called in heartbeat.py on each heartbeat renewal failure.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    del worker_id  # Why: not a dimension -- see the cardinality note above.
    _heartbeat_misses.add(1)


_slot_pool_acquire_failures = _module_counter(
    "taskq.worker.slot_pool.acquire_failures",
    attr="_slot_pool_acquire_failures",
    description=(
        "Bounded acquires from the per-slot transaction pool that failed "
        "(timeout or connection error). An acquire failure is "
        "infrastructure, not a job outcome: the claimed job recovers by "
        "lock-lease expiry. One dimension: error_type (exception class "
        "name, a closed set; see _resolve_error_type). The pool name is "
        "in the instrument name and the per-occurrence job id stays in "
        "the log event."
    ),
    unit="1",
)


def record_slot_pool_acquire_failure(error_type: str | None = None) -> None:
    """Bump the worker.slot_pool.acquire_failures counter.

    Called from the exception branch of the bounded per-job acquire in
    ``taskq.worker.dispatch``, never the success path, matching
    ``record_sweep_timeout``'s contract. A rate here is what separates
    one transient timeout from every transactional job on a worker
    failing to acquire, and ``error_type`` is the exception class name ,
    omitted, it derives from the exception being handled
    (``_resolve_error_type``).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _slot_pool_acquire_failures.add(1, {"error_type": _resolve_error_type(error_type)})


class _PoolOccupancySource(Protocol):
    """Structural slice of asyncpg.Pool the occupancy gauge reads.

    Keeps this observability leaf free of an asyncpg import: the only
    producers (slot-pool bootstrap and credential reload) pass real
    pools, which satisfy this shape structurally.
    """

    def get_size(self) -> int: ...

    def get_idle_size(self) -> int: ...


_slot_pool_occupancy_source: _PoolOccupancySource | None = None
"""The asyncpg pool the occupancy gauge reads, set at slot-pool open
and refreshed on credential-reload swaps."""


def set_slot_pool_occupancy_source(pool: _PoolOccupancySource | None) -> None:
    """Point the slot-pool occupancy gauge at *pool*.

    Called at slot-pool bootstrap open and whenever a credential reload
    swaps the pool, so the gauge always reads the live one. ``None``
    clears the source, the gauge reports nothing, matching the
    pool-not-open state.
    """

    global _slot_pool_occupancy_source
    _slot_pool_occupancy_source = pool


def clear_slot_pool_occupancy_source(pool: _PoolOccupancySource) -> None:
    """Clear the slot-pool gauge's source if it is still *pool*.

    Called at slot-pool teardown. The identity check mirrors
    :func:`clear_pool_occupancy_source`: a credential reload may already have
    pointed the gauge at a replacement pool, and closing the superseded one
    must not unsubscribe the live pool.
    """
    global _slot_pool_occupancy_source
    if _slot_pool_occupancy_source is pool:
        _slot_pool_occupancy_source = None


def _observe_slot_pool_occupancy(options: CallbackOptions) -> Iterable[Observation]:
    pool = _slot_pool_occupancy_source
    if pool is None:
        return
    try:
        # Why defensive: the source can be a pool that teardown has since
        # closed (the gauge outlives the swap/close notifications); a
        # collection read must never raise into the SDK's export path.
        in_use = pool.get_size() - pool.get_idle_size()
    except Exception:
        return
    yield Observation(in_use)


_slot_pool_occupancy_gauge = _module_observable_gauge(
    "taskq.worker.slot_pool.connections_in_use",
    attr="_slot_pool_occupancy_gauge",
    description=(
        "Connections of the per-slot transaction pool currently held by "
        "dispatching jobs. A pool pinned at its maximum for hours with "
        "zero acquire timeouts is healthy saturation, not health - this "
        "gauge is what makes that degradation visible below the "
        "acquire-failure cliff."
    ),
    unit="1",
    callbacks=[_observe_slot_pool_occupancy],
)


# ── PG pool lifecycle (per role) ─────────────────────────────────────
#
# The role pools (dispatcher, heartbeat, worker) had no lifecycle
# telemetry at all: a pool stuck at its ceiling, or one reconnecting far
# more often than the workload explains, was invisible until it started
# failing. Two signals cover it, both labelled by the closed set of role
# names below (a fixed vocabulary, so cardinality is bounded by the code,
# not by the fleet).

_pool_occupancy_sources: dict[str, _PoolOccupancySource] = {}
"""The role pools the occupancy gauge reads, keyed by role."""


def set_pool_occupancy_source(role: str, pool: _PoolOccupancySource | None) -> None:
    """Point the role-pool occupancy gauge at *role*'s live pool (copy-on-write)."""
    global _pool_occupancy_sources
    if pool is None:
        if role in _pool_occupancy_sources:
            _pool_occupancy_sources = {
                k: v for k, v in _pool_occupancy_sources.items() if k != role
            }
        return
    _pool_occupancy_sources = {**_pool_occupancy_sources, role: pool}


def _pool_in_use(pool: _PoolOccupancySource) -> int | None:
    """The pool's checked-out connection count, or ``None`` if unreadable."""
    try:
        return pool.get_size() - pool.get_idle_size()
    except Exception:
        return None


def clear_pool_occupancy_source(role: str, pool: _PoolOccupancySource) -> None:
    """Remove *role*'s occupancy source if it is still *pool* (copy-on-write)."""
    global _pool_occupancy_sources
    if _pool_occupancy_sources.get(role) is pool:
        _pool_occupancy_sources = {k: v for k, v in _pool_occupancy_sources.items() if k != role}


def _observe_pool_occupancy(options: CallbackOptions) -> Iterable[Observation]:
    for role, pool in _pool_occupancy_sources.items():
        in_use = _pool_in_use(pool)
        if in_use is None:
            continue
        yield Observation(in_use, {"role": role})


_pool_occupancy_gauge = _module_observable_gauge(
    "taskq.pool.connections_in_use",
    attr="_pool_occupancy_gauge",
    description=(
        "Connections of one TaskQ-built role pool currently checked out. "
        "Compare against the role's configured pool ceiling for saturation; "
        "one dimension: role (dispatcher, heartbeat, worker)."
    ),
    unit="1",
    callbacks=[_observe_pool_occupancy],
)


_pool_reconnects = _module_counter(
    "taskq.pool.reconnects_total",
    attr="_pool_reconnects",
    description=(
        "Physical connections a TaskQ-built role pool opened after its first "
        "generation (warm set plus initial growth up to pool ceiling), i.e. "
        "idle recycling, max_queries cycling, and dropped-backend replacements. "
        "One dimension: role (dispatcher, heartbeat, worker)."
    ),
    unit="1",
)


def record_pool_reconnect(role: str) -> None:
    """Count one physical connection a role pool opened past its warm-up.

    Called from the pool's per-connection init hook (the only callback
    asyncpg runs on every new physical connection). Respects
    ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _pool_reconnects.add(1, {"role": role})


# ── Worker capacity ──────────────────────────────────────────────────
#
# The health socket renders taskq_active_jobs by hand, which no scrape
# reaches; these are the OTel twins a real exporter carries. No labels:
# one series per process is the shape (the pod is the identity, on the
# scrape target's own labels), and utilisation is the per-process ratio
# active_jobs / max_concurrency.


class _ActiveJobsSource(Protocol):
    """Structural slice of ``ActiveJobRegistry`` the active-jobs gauge reads.

    Keeps this observability leaf free of a worker import; bootstrap
    passes the real registry, which satisfies this shape structurally.
    ``count`` is a dict length, safe to read from the SDK reader thread.
    """

    def count(self) -> int: ...


_worker_capacity_source: tuple[_ActiveJobsSource, int] | None = None
"""(active-jobs registry, max_concurrency), set once by worker bootstrap."""


def set_worker_capacity_source(active_jobs: _ActiveJobsSource | None, max_concurrency: int) -> None:
    """Point the worker capacity gauges at *active_jobs* and *max_concurrency*.

    Called once at worker bootstrap, after the deps that own the
    registry exist. ``None`` clears the source, both gauges report
    nothing, matching a process that hosts no worker.
    """
    global _worker_capacity_source
    _worker_capacity_source = (active_jobs, max_concurrency) if active_jobs is not None else None


def _observe_worker_active_jobs(options: CallbackOptions) -> Iterable[Observation]:
    source = _worker_capacity_source
    if source is None:
        return
    try:
        # Why defensive: a collection read must never raise into the
        # SDK's export path, whatever the registry is mid-way through.
        count = source[0].count()
    except Exception:
        return
    yield Observation(count)


def _observe_worker_max_concurrency(options: CallbackOptions) -> Iterable[Observation]:
    source = _worker_capacity_source
    if source is None:
        return
    yield Observation(source[1])


_module_observable_gauge(
    "taskq.worker.active_jobs",
    description=(
        "Jobs in flight on this worker process. No dimensions: one series "
        "per process. Divide by taskq.worker.max_concurrency for utilisation."
    ),
    unit="1",
    callbacks=[_observe_worker_active_jobs],
)

_module_observable_gauge(
    "taskq.worker.max_concurrency",
    description=(
        "This worker process's configured max_concurrency, the ceiling "
        "taskq.worker.active_jobs saturates against. No dimensions."
    ),
    unit="1",
    callbacks=[_observe_worker_max_concurrency],
)


class _QueueOccupancySource(Protocol):
    """Structural slice of ``ActiveJobRegistry`` for per-queue occupancy gauges."""

    def occupancy_by_queue(self) -> Mapping[str, int]: ...


class _QueueCapacityPolicySource(Protocol):
    """Structural slice of ``QueueCapacityPolicy`` for per-queue capacity gauges."""

    @property
    def queues(self) -> tuple[str, ...]: ...

    @property
    def reserved(self) -> Mapping[str, int]: ...


_worker_queue_capacity_source: tuple[_QueueOccupancySource, _QueueCapacityPolicySource] | None = (
    None
)
"""(active-jobs registry, resolved queue capacity policy), set by worker bootstrap."""


def set_worker_queue_capacity_source(
    active_jobs: _QueueOccupancySource | None,
    policy: _QueueCapacityPolicySource | None,
) -> None:
    """Point the per-queue reserved/elastic worker gauges at *active_jobs* and *policy*.

    Pass ``None`` for either argument to clear the source (unconfigured worker
    or teardown).
    """
    global _worker_queue_capacity_source
    _worker_queue_capacity_source = (
        (active_jobs, policy) if active_jobs is not None and policy is not None else None
    )


def _observe_worker_queue_reserved_slots(options: CallbackOptions) -> Iterable[Observation]:
    source = _worker_queue_capacity_source
    if source is None:
        return
    active_jobs, policy = source
    try:
        occupancy = active_jobs.occupancy_by_queue()
    except Exception as exc:
        _log.warning(
            "otel-gauge-observe-failed",
            instrument_name="taskq.worker.queue_reserved_slots",
            error_type=type(exc).__name__,
            error=safe_str(exc),
        )
        return
    used_by_label: dict[str, int] = {}
    free_by_label: dict[str, int] = {}
    for queue in policy.queues:
        reserved = policy.reserved.get(queue, 0)
        if reserved <= 0:
            continue
        label = _bounded_queue(queue)
        used = min(occupancy.get(queue, 0), reserved)
        free = reserved - used
        used_by_label[label] = used_by_label.get(label, 0) + used
        free_by_label[label] = free_by_label.get(label, 0) + free
    for label, used in sorted(used_by_label.items()):
        yield Observation(used, {"queue": label, "state": "used"})
        yield Observation(free_by_label[label], {"queue": label, "state": "free"})


def _observe_worker_queue_elastic_occupancy(options: CallbackOptions) -> Iterable[Observation]:
    source = _worker_queue_capacity_source
    if source is None:
        return
    active_jobs, policy = source
    try:
        occupancy = active_jobs.occupancy_by_queue()
    except Exception as exc:
        _log.warning(
            "otel-gauge-observe-failed",
            instrument_name="taskq.worker.queue_elastic_occupancy",
            error_type=type(exc).__name__,
            error=safe_str(exc),
        )
        return
    elastic_by_label: dict[str, int] = {}
    seen_queues = set(policy.queues) | set(occupancy)
    for queue in seen_queues:
        elastic = max(0, occupancy.get(queue, 0) - policy.reserved.get(queue, 0))
        label = _bounded_queue(queue)
        elastic_by_label[label] = elastic_by_label.get(label, 0) + elastic
    for label, value in sorted(elastic_by_label.items()):
        yield Observation(value, {"queue": label})


_module_observable_gauge(
    "taskq.worker.queue_reserved_slots",
    description=(
        "Per-queue reserved worker slots broken down by state ('used' | 'free'), "
        "labeled by queue (capped -- see _bounded_queue)."
    ),
    unit="1",
    callbacks=[_observe_worker_queue_reserved_slots],
)

_module_observable_gauge(
    "taskq.worker.queue_elastic_occupancy",
    description=(
        "Per-queue occupancy currently drawing from the shared elastic slot pool "
        "(max(0, occupancy[queue] - reserved[queue])), labeled by queue "
        "(capped -- see _bounded_queue)."
    ),
    unit="1",
    callbacks=[_observe_worker_queue_elastic_occupancy],
)


_queue_depth_cache: dict[str, int] = {}


def update_queue_depth_cache(data: dict[str, int]) -> None:
    """Replace the queue-depth cache with fresh data from the leader's PG query.

    Called by the background async task in the leader loop every 15s.
    The synchronous gauge callback reads from this cache.
    """
    global _queue_depth_cache
    _queue_depth_cache = dict(data)


def _observe_capped_per_queue(cache: Mapping[str, float]) -> Iterable[Observation]:
    """Yield one observation per queue from *cache*, capped like the depth gauge.

    A gauge is observable, not additive, so the counter sites' per-item
    label mapping cannot be reused here: every overflow queue yielding its
    own `_other_` observation would report one queue's value instead of
    the total. The partition is therefore computed before yielding: the
    `_MAX_QUEUE_LABEL_VALUES` largest queues keep their own series (ties
    broken by queue name, for determinism), and everything smaller
    collapses onto one `_other_` observation carrying the summed overflow,
    so the reported total always equals the true total. Value ranking --
    not name order and not first-seen admission -- keeps the largest
    queues, the ones an operator pages on, individually visible past the
    cap. Nothing shared is mutated: `_queue_label_values` stays owned by
    the job-side instruments. Shared by every queue-keyed gauge the
    sampler tick feeds - queue-depth, live-workers, utilization,
    queue-paused, queue-paused-age and the three partition gauges - so
    all of them carry one label vocabulary and one bound.
    """
    ranked = sorted(cache.items(), key=lambda item: (-item[1], item[0]))
    admitted = ranked[:_MAX_QUEUE_LABEL_VALUES]
    overflow = ranked[_MAX_QUEUE_LABEL_VALUES:]
    for queue, value in admitted:
        yield Observation(value, {"queue": queue})
    if overflow:
        yield Observation(
            sum(value for _queue, value in overflow), {"queue": _QUEUE_LABEL_OVERFLOW}
        )


def _observe_queue_depth(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_capped_per_queue(_queue_depth_cache)


_queue_depth_gauge = _module_observable_gauge(
    "taskq.queue.depth",
    attr="_queue_depth_gauge",
    description=(
        "Number of pending/scheduled jobs per queue, sampled by the leader "
        "(capped: the _MAX_QUEUE_LABEL_VALUES deepest queues keep their own "
        f"series; shallower queues collapse onto one '{_QUEUE_LABEL_OVERFLOW}' "
        "series carrying their summed depth)."
    ),
    unit="1",
    callbacks=[_observe_queue_depth],
)


_queue_depth_by_status_cache: dict[tuple[str, str], int] = {}


def update_queue_depth_by_status_cache(data: Mapping[tuple[str, str], int]) -> None:
    """Replace the per-(queue, status) depth cache with fresh data.

    Fed by the leader's queue-depth loop from the same tick's grouped
    read (the depth read's own GROUP BY extended with ``status``), so the
    status split describes the same moment the depth gauge does. Keyed by
    ``(queue, status)`` — the JOINABLE status split: joining it against
    the other queue-keyed gauges works on ``queue``, and the
    pending/scheduled split a promotion stall lives in is one label
    away, without a PromQL join modifier.
    """
    global _queue_depth_by_status_cache
    _queue_depth_by_status_cache = dict(data)


def _observe_capped_per_queue_status(
    cache: Mapping[tuple[str, str], float],
) -> Iterable[Observation]:
    """The (queue, status)-keyed sibling of :func:`_observe_capped_per_queue`.

    Same rank-by-value partition, one cap over the (queue, status) PAIRS:
    the largest _MAX_QUEUE_LABEL_VALUES pairs keep their own series and
    everything smaller collapses onto one observation carrying their
    summed depth, labeled queue='_other_', status='_other_' — the pair
    cap's overflow mixes statuses by construction, so its status label
    says bookkeeping, not a status.
    """
    ranked = sorted(cache.items(), key=lambda item: (-item[1], item[0]))
    admitted = ranked[:_MAX_QUEUE_LABEL_VALUES]
    overflow = ranked[_MAX_QUEUE_LABEL_VALUES:]
    for (queue, status), value in admitted:
        yield Observation(value, {"queue": queue, "status": status})
    if overflow:
        yield Observation(
            sum(value for _pair, value in overflow),
            {"queue": _QUEUE_LABEL_OVERFLOW, "status": _QUEUE_LABEL_OVERFLOW},
        )


def _observe_queue_depth_by_status(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_capped_per_queue_status(_queue_depth_by_status_cache)


_queue_depth_by_status_gauge = _module_observable_gauge(
    "taskq.queue.depth_by_status",
    attr="_queue_depth_by_status_gauge",
    description=(
        "Pending and scheduled jobs per (queue, status), sampled by the "
        "leader in the same tick as taskq.queue.depth (same cap: the "
        f"largest _MAX_QUEUE_LABEL_VALUES (queue, status) pairs keep their "
        f"own series; the rest collapse onto one '{_QUEUE_LABEL_OVERFLOW}' "
        "pair carrying their summed depth — bookkeeping, not alertable). "
        "The status split of the depth gauge, kept on a separate "
        "instrument because the shipped alert set and the cardinality "
        "proofs pin taskq.queue.depth's one-series-per-queue label set: "
        "join THIS gauge to the other queue-keyed gauges on queue when "
        "the pending/scheduled split matters."
    ),
    unit="1",
    callbacks=[_observe_queue_depth_by_status],
)


_queue_live_workers_cache: dict[str, int] = {}


def update_queue_live_workers_cache(data: dict[str, int]) -> None:
    """Replace the per-queue live-worker cache with fresh data from the
    leader's query, sampled in the same tick as the queue depth, so the
    two can be joined on ``queue`` without describing different moments.

    A worker is live when its ``last_seen_at`` is within the liveness
    window (``admin_worker_liveness_seconds``); a dead-but-unswept worker
    row does not count. A queue with pending work and no live worker is
    the condition ``TaskQQueueUnserved`` fires on, and it is invisible to
    every other gauge: depth alone cannot say whether anyone is consuming.
    """
    global _queue_live_workers_cache
    _queue_live_workers_cache = dict(data)


def _observe_queue_live_workers(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_capped_per_queue(_queue_live_workers_cache)


_queue_live_workers_gauge = _module_observable_gauge(
    "taskq.queue.live_workers",
    attr="_queue_live_workers_gauge",
    description=(
        "Workers whose last_seen_at is within the liveness window, per queue "
        "they subscribe to, sampled by the leader with taskq.queue.depth "
        "(same cap: the largest _MAX_QUEUE_LABEL_VALUES queues keep their own "
        f"series; the rest collapse onto one '{_QUEUE_LABEL_OVERFLOW}' series). "
        "A queue with depth > 0 and no live worker is unserved."
    ),
    unit="1",
    callbacks=[_observe_queue_live_workers],
)


_queue_utilization_cache: dict[str, float] = {}


def update_queue_utilization_cache(data: dict[str, float]) -> None:
    """Replace the per-queue utilization cache with fresh data from the
    leader's query, sampled in the same tick as the queue depth and the
    live workers, so the three gauges join on ``queue`` without
    describing different moments.

    The ratio is :func:`taskq.insights.fetch_queue_imbalance`'s
    ``utilization`` column — due depth ÷ effective capacity (routed actor
    capacity x live workers) — exported as a first-class gauge so a
    scaling operator reads it straight off the scrape instead of
    recomputing it client-side (the computation needs ``actor_config``,
    a table the scraper does not have). A queue whose effective capacity
    is zero reports no utilization series: the insights row's NULL.
    That can mean starvation or uncapped actors, so the depth,
    live-worker, stranded, and actor-config facts must distinguish them;
    a frozen zero would read as "idle", the opposite of the truth.
    """
    global _queue_utilization_cache
    _queue_utilization_cache = dict(data)


def _observe_queue_utilization(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_capped_per_queue(_queue_utilization_cache)


_queue_utilization_gauge = _module_observable_gauge(
    "taskq.queue.utilization",
    attr="_queue_utilization_gauge",
    description=(
        "Due depth divided by effective capacity (routed actor capacity x "
        "live workers) per queue, sampled by the leader with "
        "taskq.queue.depth and taskq.queue.live_workers (same cap: the "
        f"largest _MAX_QUEUE_LABEL_VALUES queues keep their own series; the "
        f"rest collapse onto one '{_QUEUE_LABEL_OVERFLOW}' series). > 1 is "
        "a starved queue; depth > 0 with NO series here means zero effective "
        "capacity, which can be starvation or an uncapped fleet, never a measured zero."
    ),
    unit="1",
    callbacks=[_observe_queue_utilization],
)


_queue_paused_cache: dict[str, int] = {}


def update_queue_paused_cache(data: Mapping[str, int]) -> None:
    """Replace the per-queue paused-flag cache with fresh data.

    Fed by the leader's queue-depth loop from a read of the same
    ``queues`` table the claim statement gates on, in the same tick as the
    depth/live-worker gauges, so an operator joining ``paused`` against
    ``depth`` describes one moment. Every configured queue appears, 1 while
    its ``paused_at`` is set and 0 while it runs; a queue with no row at all
    is absent (it runs on the defaults, and ``depth`` has no series for a
    queue with no work either).

    Why a gauge at all: pause stops new claims, so a paused queue's depth
    only grows. The alertable condition - depth climbing while nothing
    drains - is invisible on ``depth`` alone, and every existing
    starved/unserved rule fires on a healthy paused queue. This flag is the
    suppression term those rules need.
    """
    global _queue_paused_cache
    _queue_paused_cache = dict(data)


def _observe_queue_paused(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_capped_per_queue(_queue_paused_cache)


_queue_paused_gauge = _module_observable_gauge(
    "taskq.queue.paused",
    attr="_queue_paused_gauge",
    description=(
        "1 while a queue's operators have paused it (queues.paused_at is "
        "set), 0 while it is running, sampled by the leader with "
        "taskq.queue.depth (same cap: the largest "
        f"_MAX_QUEUE_LABEL_VALUES queues keep their own series, the rest "
        f"collapse onto one '{_QUEUE_LABEL_OVERFLOW}' series). Pause stops "
        "NEW CLAIMS only; running jobs and their successes/failures keep "
        "reporting. Join it into the queue alert rules as a suppression term: "
        "depth climbing on a paused queue is intentional, not starvation."
    ),
    unit="1",
    callbacks=[_observe_queue_paused],
)


_queue_paused_age_cache: dict[str, float] = {}


def update_queue_paused_age_cache(data: Mapping[str, float]) -> None:
    """Replace the per-queue pause-age cache with fresh data.

    Seconds since ``queues.paused_at``, computed server-side in the same
    sampler tick as :func:`update_queue_paused_cache`. Only PAUSED queues
    appear: a running queue has no pause age, and a 0 series there would
    read as "just paused". The age is the whole reason the state is a
    timestamp rather than a flag - a pause nobody remembers is the incident
    this gauge surfaces.
    """
    global _queue_paused_age_cache
    _queue_paused_age_cache = dict(data)


def _observe_queue_paused_age(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_capped_per_queue(_queue_paused_age_cache)


_queue_paused_age_gauge = _module_observable_gauge(
    "taskq.queue.paused_age_seconds",
    attr="_queue_paused_age_gauge",
    description=(
        "Seconds since the queue was paused, per paused queue only, sampled "
        "by the leader with taskq.queue.paused (same cap: the largest "
        f"_MAX_QUEUE_LABEL_VALUES queues keep their own series, the rest "
        f"collapse onto one '{_QUEUE_LABEL_OVERFLOW}' series). Alert on the "
        "age to catch a forgotten pause: a queue paused for hours is "
        "usually an operator error, and the backlog behind it is invisible "
        "to every starved/unserved rule once taskq.queue.paused suppresses "
        "them."
    ),
    unit="s",
    callbacks=[_observe_queue_paused_age],
)


type StrandedReason = Literal[
    "no_actor_config", "unserved_queue", "workflow_root_missing", "stamp_unresolved"
]
"""Why a pending/scheduled row cannot make progress, the closed ``reason``
label set of ``taskq.jobs.stranded``.

The three dispatch-invisible reasons (``no_actor_config`` — the actor has
no actor_config row, so the dispatch CTE's candidate derivation never
sees the row; ``unserved_queue`` — no live registered worker serves the
queue dispatch routes the row on; ``stamp_unresolved`` — the row carries a
``metadata.hold`` stamp whose ``wf_signals`` hold is no longer ``'held'``
(delivered, abandoned, cancelled, or absent), so the fleet's dispatch fence
refuses it and the leader's hold-stamp reconcile is its only repair) are
conditions NO dispatch round and no deadline sweep will ever touch. The
fourth (``workflow_root_missing``) is also claim-fenced, for a different
reason: the row's own ``__flow__`` root row is gone, and no body resolves
without the root's workflow stamp. What cannot progress is the row's RUN
(control-plane data corruption; restore the root or quarantine the run —
the runbook's remedy, never a worker knob)."""

_stranded_jobs_cache: dict[tuple[str, StrandedReason], int] = {}


def update_stranded_jobs_cache(data: Mapping[tuple[str, StrandedReason], int]) -> None:
    """Replace the stranded-jobs cache with fresh data from the leader's query.

    Stranded jobs are pending/scheduled rows that cannot make progress.
    Three reasons are DISPATCH-INVISIBLE: the actor has no `actor_config`
    row (the dispatch CTE derives its candidates from
    `per_actor_capacity`, which is `FROM actor_config`); the row sits
    on a queue no LIVE registered worker serves (dispatch probes only its
    own subscription's queues, and a worker whose last_seen_at has gone
    stale is not dispatching); or the row carries a `metadata.hold` stamp
    whose `wf_signals` hold is no longer `'held'` (a dead stamp — the
    fleet's dispatch fence refuses every stamped row, and the leader's
    hold-stamp reconcile is its only repair). All three shapes accumulate
    invisibly to dispatch and the deadline sweep. The fourth reason,
    `workflow_root_missing`, is a WORKFLOW-progress fault and a
    claim-fenced row: the row's own run has lost its `__flow__` root row,
    so no claim fence admits it (its body resolves from the root's
    workflow stamp) and the run can make no progress — its remedy is
    control-plane recovery (restore the root or quarantine the run),
    never actor registration or a queue move. Keyed by ``(actor, reason)``
    so the gauge says which condition held, the dispatch-invisible reasons
    have different remediations (register the actor, subscribe a worker
    to the queue, or wait for the hold-stamp reconcile tick), and a
    per-actor total made an operator who found the actor_config row
    present conclude the detector lied.

    This gauge exists because a log line alone is invisible in metrics: the
    detector's WARN fires
    exactly once per actor per process lifetime -- so the
    condition is invisible in metrics and its only trace is a single WARN at
    onset, which is the moment nobody is looking. An empty mapping clears the
    gauge, so recovery is visible too.
    """
    global _stranded_jobs_cache
    _stranded_jobs_cache = dict(data)


def _observe_stranded_jobs(options: CallbackOptions) -> Iterable[Observation]:
    for (actor, reason), count in _stranded_jobs_cache.items():
        yield Observation(count, {"actor": actor, "reason": reason})


_stranded_jobs_gauge = _module_observable_gauge(
    "taskq.jobs.stranded",
    attr="_stranded_jobs_gauge",
    description=(
        "Pending/scheduled jobs that cannot make progress, sampled by the "
        "leader. Attributes: actor, reason ('no_actor_config', the actor "
        "has no actor_config row — the row is invisible to every dispatch "
        "round; 'unserved_queue', the queue dispatch routes the row on has "
        "no live worker subscribed — likewise never dispatched; "
        "'stamp_unresolved', the row carries a metadata.hold stamp whose "
        "hold is no longer held, so the dispatch fence refuses it until the "
        "hold-stamp reconcile clears the stamp; "
        "'workflow_root_missing', the row's own run has lost its __flow__ "
        "root row — no claim fence admits the row because its body resolves "
        "from the root's workflow stamp; the run can make no progress and "
        "needs control-plane recovery, not a worker knob)."
    ),
    unit="1",
    callbacks=[_observe_stranded_jobs],
)


_reservation_slots_cache: dict[str, int] = {}


def update_reservation_slots_cache(data: dict[str, int]) -> None:
    """Replace the reservation-slots cache with fresh data from the leader's PG query.

    Called by the background async task in the leader loop every 15s.
    The synchronous gauge callback reads from this cache.
    """
    global _reservation_slots_cache
    _reservation_slots_cache = dict(data)


def _observe_reservation_slots(options: CallbackOptions) -> Iterable[Observation]:
    for bucket, count in _reservation_slots_cache.items():
        yield Observation(count, {"bucket": bucket})


_reservation_slots_gauge = _module_observable_gauge(
    "taskq.reservation.slots_used",
    attr="_reservation_slots_gauge",
    description=(
        "In-use reservation slots per bucket, sampled by the leader. The "
        "tenant-partition namespace is excluded (one bucket per tenant would "
        "mint unbounded series); partition occupancy is reported queue-only "
        "by taskq.queue.partition_held_slots."
    ),
    unit="1",
    callbacks=[_observe_reservation_slots],
)

# The run-coupled hold split, sampled by the same leader read: a run whose root
# is live (or still unwinding under a cooperative cancel) HOLDS its seats
# legitimately, while a run that is over and whose graph has drained is due for
# reclaim. One undifferentiated slots_used count cannot tell a fleet that is
# fully occupied from one whose reclaim keeps failing, which is exactly the
# silence that lets orphaned holds grow behind a healthy-looking gauge.
_run_reservations_cache: dict[str, float] = {}


def update_run_reservations_cache(
    *, live: int, reclaimable: int, oldest_reclaimable_age_seconds: float
) -> None:
    """Replace the run-coupled hold sample (copy-on-write, like its siblings:
    the OTel reader thread iterates these while the leader writes them)."""
    global _run_reservations_cache
    _run_reservations_cache = {
        "live": float(live),
        "reclaimable": float(reclaimable),
        "oldest_age": float(oldest_reclaimable_age_seconds),
    }


def _observe_run_reservations(options: CallbackOptions) -> Iterable[Observation]:
    for state in ("live", "reclaimable"):
        if state in _run_reservations_cache:
            yield Observation(_run_reservations_cache[state], {"state": state})


def _observe_oldest_reclaimable_run_hold(options: CallbackOptions) -> Iterable[Observation]:
    if "oldest_age" in _run_reservations_cache:
        yield Observation(_run_reservations_cache["oldest_age"])


def clear_run_reservations_cache() -> None:
    """Drop the run-coupled hold sample entirely — the demotion clear.

    Emptiness, not zero: the same discipline ``clear_leader_lease_expires_in_seconds``
    follows at the same site. A demoted process exporting zeros would assert
    that no run holds any seat, which is a claim it no longer samples.
    """
    global _run_reservations_cache
    _run_reservations_cache = {}


_run_reservations_gauge = _module_observable_gauge(
    "taskq.reservation.run_holds",
    attr="_run_reservations_gauge",
    description=(
        "Root-coupled run-reservation slot holds, by state: 'live' "
        "(the run's root is still live, or its graph is still unwinding under "
        "a cooperative cancel) or 'reclaimable' (the run is over and its graph "
        "has drained, so the reclaim sweep should free it). Sampled by the "
        "leader."
    ),
    unit="1",
    callbacks=[_observe_run_reservations],
)

_run_reservations_oldest_age_gauge = _module_observable_gauge(
    "taskq.reservation.oldest_reclaimable_run_hold_seconds",
    attr="_run_reservations_oldest_age_gauge",
    description=(
        "Age in seconds of the oldest reclaimable run-coupled reservation "
        "hold (0 when none is due). A value that keeps growing while "
        'taskq.reservation.run_holds{state="reclaimable"} stays non-zero is '
        "a reclaim sweep that is not landing. Sampled by the leader."
    ),
    unit="s",
    callbacks=[_observe_oldest_reclaimable_run_hold],
)


_progress_publish_failures = _module_counter(
    "taskq.progress.publish_failures",
    attr="_progress_publish_failures",
    description=(
        "Redis publish failures for progress fanout. "
        "Attributes: channel ('per_job' | 'root' | 'global'), error_type (exception class name)."
    ),
    unit="1",
)


def record_progress_publish_failure(channel: str, error_type: str) -> None:
    """Bump the progress.publish_failures counter.

    ``channel`` must be ``'per_job'``, ``'root'`` or ``'global'``, bounded cardinality
    (never a job or root id, so a fleet's tree count cannot explode the series set).
    ``error_type`` is the exception class name (e.g. ``'ResponseError'``).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _progress_publish_failures.add(1, {"channel": channel, "error_type": error_type})


def record_progress_flush_failure(stage: str, error_type: str, count: int = 1) -> None:
    """Bump the progress.flush_failures counter.

    ``stage`` names the unit that lost the flush, and each is a materially
    different incident that must stay distinguishable in an alert rule:

    ``'per_job'``
        one job's flush UPDATE statement failed, so that job's progress
        since its last flush is lost.
    ``'batch'``
        one bounded row-batch's statement failed inside a tick, so every
        job in that batch lost this tick's flush (their buffers stay
        dirty for the next one).
    ``'pool'``
        a PostgreSQL connection could not be obtained outside tick expiry:
        the loop-level pool getter failed, a single-row flush's checkout
        failed or timed out, or a tick batch's checkout failed before the
        tick deadline.
    ``'tick'``
        the whole flush tick exceeded its deadline, leaving every
        remaining unrecorded dirty job in the tick for the next tick.
    ``'workflow_node'``
        a workflow node's ``ProgressEmitter`` flush or close wait/drain
        failed, losing that node's buffered progress.

    Every stage uses one strictly summable unit: one lost job flush
    attempt. A failure that loses a batch or cancels a tick passes
    ``count`` for the remaining affected jobs not already flushed or
    recorded under another stage, so N lost flushes record N with no
    double-counting across stages.
    ``error_type`` is the exception class name (``'TimeoutError'`` for
    the ``tick`` stage).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.progress.flush_failures",
        description=(
            "Progress flush failures, by stage; every stage counts lost "
            "job flush attempts so totals are summable across stages. "
            "Attributes: stage "
            "('per_job' | 'batch' | 'pool' | 'tick' | 'workflow_node'), error_type "
            "(exception class name)."
        ),
    ).add(count, {"stage": stage, "error_type": error_type})


def record_sub_enqueue_failure(actor: str, count: int, error_type: str | None = None) -> None:
    """Bump the sub_enqueue.failures counter by *count* failed child enqueues.

    Called at the post-commit flush catch site: the parent job has already
    been reported as succeeded, so every failed child enqueue is a job the
    caller believes exists but does not. ``actor`` is the parent's actor
    (bounded by the registered actor set). ``count`` is the number of
    child enqueues that failed, so one incident with N lost children
    records N, not 1. ``error_type`` is the exception class name; omitted,
    it derives from the exception being handled (``_resolve_error_type``).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.sub_enqueue.failures",
        description=(
            "Sub-enqueue flush failures after the parent job committed; "
            "each counted unit is one child job that was reported as "
            "enqueued but was not. Attributes: actor (parent job's actor), "
            "error_type (exception class name, a closed set; see "
            "_resolve_error_type)."
        ),
    ).add(count, {"actor": actor, "error_type": _resolve_error_type(error_type)})


_ratelimit_refund_failures = _module_counter(
    "taskq.ratelimit.refund_failures",
    attr="_ratelimit_refund_failures",
    description=(
        "Rate-limit refund/rollback failures and unrecovered in-flight acquires, "
        "labeled by bucket, backend, and error_type (exception class name, a "
        "closed set; see _resolve_error_type). The bucket label is capped at "
        "the first 100 distinct names per meter, overflow collapses onto "
        "'_other_'; queue-partition buckets always use '_other_'. On "
        "rollback/release and cancellation-settlement paths, "
        "per-bucket attribution also rides the ratelimit-rollback-failure, "
        "ratelimit-cancel-inflight-timeout, or ratelimit-cancel-inflight-error "
        "log line."
    ),
    unit="1",
)


def record_ratelimit_refund_failure(
    bucket: str, backend: str, error_type: str | None = None
) -> None:
    """Bump the ratelimit.refund_failures counter.

    Called when a refund/release fails or an acquire is abandoned at its
    settlement bound or fails without returning a recoverable decision.
    ``bucket`` is the handle's concrete bucket name,
    admitted through the same cap as
    ``queue`` / the cron ``actor``: a keyed bucket's name embeds a
    caller-controlled key (``base_name:key``), so carried as-is it would
    mint one never-released OTel series per distinct key ever seen (see
    the cardinality note above ``_bounded_bucket``). ``error_type`` is
    the exception class name; omitted, it derives from the exception being
    handled (``_resolve_error_type``).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _ratelimit_refund_failures.add(
        1,
        {
            "bucket": _bounded_bucket(bucket),
            "backend": backend,
            "error_type": _resolve_error_type(error_type),
        },
    )


_lazy_counters: dict[str, tuple[Meter, Counter]] = {}
"""Memoized lazy-counter instruments: name → (owning meter, instrument)."""

_lazy_histograms: dict[str, tuple[Meter, Histogram]] = {}
"""The histogram sibling of ``_lazy_counters`` (see the note below)."""


def _cached_lazy_instrument[T: (Counter, Histogram)](
    name: str,
    cache: dict[str, tuple[Meter, T]],
    create: Callable[[Meter], T],
) -> T:
    """Return instrument *name* on the current meter, memoized per meter.

    An SDK ``Meter`` caches instruments by name, kind, description, and
    unit, so on an SDK-backed meter the pre-memo shape was already a dict
    lookup. The no-SDK ``_ProxyMeter`` caches nothing: every
    ``create_counter`` mints a fresh ``_ProxyCounter`` and appends it to a
    list with no cleanup path, so without this memo, the default
    deployment (no provider installed, which is taskq's own default)
    leaked one instrument per lazy-instrument call, growing through
    exactly the denial and flush-failure storms the counters exist to
    measure. The cache key carries the owning METER by identity, not just
    the name: a meter swap (the meter-isolating test fixtures patch
    ``get_meter`` per test) must mint a fresh instrument on the new meter
    so the isolated reader sees the counts; a stale entry is replaced on
    the first call after the swap. Emitter-thread only, nothing iterates
    these dicts on the SDK reader thread, so the rebind discipline the
    gauge caches follow does not apply.
    """
    meter = get_meter()
    cached = cache.get(name)
    if cached is not None and cached[0] is meter:
        return cached[1]
    instrument = create(meter)
    cache[name] = (meter, instrument)
    return instrument


def _lazy_counter(name: str, *, description: str) -> Counter:
    """Create-or-lookup counter *name* on the CURRENT global meter provider.

    Unlike the module-level singletons in this file, instruments created
    through this helper are resolved at call time, because the singleton
    pattern freezes whatever meter provider was global at import: an
    application that configures its SDK after importing taskq (and the
    meter-isolating test harnesses, which swap ``get_meter`` per test)
    would never see these counts. Call-time resolution alone is not
    enough, the no-SDK proxy meter caches nothing, so the instrument is
    memoized per (meter identity, name); see
    :func:`_cached_lazy_instrument` for why that exact key.
    """
    return _cached_lazy_instrument(
        name,
        _lazy_counters,
        lambda meter: meter.create_counter(name, description=description, unit="1"),
    )


def _lazy_histogram(
    name: str, *, description: str, unit: str, boundaries: tuple[float, ...] = ()
) -> Histogram:
    """The histogram sibling of :func:`_lazy_counter` (see there for why).

    *boundaries* forwards ``explicit_bucket_boundaries_advisory`` when
    non-empty: a seconds-unit histogram whose documented read is a
    percentile needs buckets scaled to its unit, or every sub-5s sample
    collapses into the SDK's default ``le=5`` bucket (the SDK's default
    boundaries are the unit-agnostic 0..10000 set) and the quantile reads
    the bucket edge, not the data.
    """
    return _cached_lazy_instrument(
        name,
        _lazy_histograms,
        lambda meter: meter.create_histogram(
            name,
            description=description,
            unit=unit,
            explicit_bucket_boundaries_advisory=boundaries or None,
        ),
    )


def record_ratelimit_denial(backend: str) -> None:
    """Bump the ratelimit.denials counter.

    Called from the rate-limit decision logger whenever a decision denies
    admission. ``backend`` is the rate-limit backend enum (bounded). The
    bucket name is deliberately not a dimension: keyed bucket names are
    caller-derived and unbounded, so a bucket label would reintroduce the
    cardinality class the queue-label cap exists to prevent.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.ratelimit.denials",
        description=(
            "Rate-limit decisions that denied admission. Attributes: "
            "backend (rate-limit backend). Bucket names are not a "
            "dimension (caller-controlled cardinality)."
        ),
    ).add(1, {"backend": backend})


def record_partition_denial(queue: str, reason: str) -> None:
    """Bump the queue.partition_denials counter.

    Called where a worker records that it fielded a per-partition admission
    denial, beside the denial log line describing the same event. ``queue`` is
    label-capped (:func:`_bounded_queue`), and ``reason`` is the denial's own
    bounded kind: ``concurrency`` (the partition's budget is fully held, so
    waiting helps) or ``key_capacity`` (this worker is at its tracked-partition
    guardrail, so a NEW partition waits for idle eviction or an operator
    raising the budget). The partition itself is deliberately not a
    dimension: its identity comes from a
    caller-controlled fairness key, so a per-tenant label would reintroduce the
    unbounded-cardinality class the queue-label cap exists to prevent.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.queue.partition_denials",
        description=(
            "Per-partition admission denials. Attributes: queue (capped -- see "
            "_bounded_queue) and reason ('concurrency' | 'key_capacity'). "
            "Partition identities are not a dimension (caller-controlled "
            "fairness-key cardinality)."
        ),
    ).add(1, {"queue": _bounded_queue(queue), "reason": reason})


def record_partition_reconciliation(queue: str, outcome: str) -> None:
    """Bump the queue.partition_capacity_reconciliations counter.

    Called for every attempt to bring one partition bucket's slot rows in line
    with the queue's stored ``max_concurrent_per_key``. ``outcome`` is the
    bounded verdict the reconcile itself decided: ``created`` / ``grown`` /
    ``shrunk`` / ``unchanged`` (the rows now match the budget), ``rejected``
    (the authority fence refused a stale budget) or ``retired`` (the budget is
    gone and the bucket was drained). ``rejected`` climbing means an operator is
    changing the budget faster than the fleet's refresh can follow; ``retired``
    on a queue nobody cleared means a queue row is being deleted underneath
    running work. ``queue`` is label-capped like every other queue dimension.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.queue.partition_capacity_reconciliations",
        description=(
            "Queue-partition capacity reconciliations and their verdicts. "
            "Attributes: queue (capped -- see _bounded_queue) and outcome "
            "('created' | 'grown' | 'shrunk' | 'unchanged' | 'rejected' | "
            "'retired')."
        ),
    ).add(1, {"queue": _bounded_queue(queue), "outcome": outcome})


@dataclass(frozen=True, slots=True)
class QueuePartitionSample:
    """One queue's tenant-partition load, as the leader's sampler read it.

    ``active_partitions`` counts the partitions holding at least one live
    leased slot; ``saturated_partitions`` the ones whose live rows below the
    queue's current ``max_concurrent_per_key`` reach that budget (never any
    while the queue carries no budget); ``held_slots`` every live leased slot,
    including winding-down surplus. One sample per queue, because a
    partition's identity comes from a caller-controlled fairness key and must
    never reach a metric label.
    """

    active_partitions: int
    saturated_partitions: int
    held_slots: int


_queue_partition_cache: dict[str, QueuePartitionSample] = {}


def update_queue_partition_cache(data: Mapping[str, QueuePartitionSample]) -> None:
    """Replace the per-queue partition-load sample with a completed pass.

    The sampler publishes only after it has walked every queue's partition
    buckets, so a value here is always whole per queue; a pass that failed
    part-way calls :func:`clear_queue_partition_cache` instead.
    """
    global _queue_partition_cache
    _queue_partition_cache = dict(data)


def clear_queue_partition_cache() -> None:
    """Drop the partition-load sample entirely - the failure and demotion clear.

    Emptiness, not zero: a process that failed to finish its pass, or that no
    longer leads, would otherwise keep exporting a frozen partition count as
    if it had just read one.
    """
    global _queue_partition_cache
    _queue_partition_cache = {}


def _observe_queue_partition_metric(
    select: Callable[[QueuePartitionSample], int],
) -> Iterable[Observation]:
    """Project one field of the per-queue sample through the queue-label cap."""
    return _observe_capped_per_queue(
        {queue: select(sample) for queue, sample in _queue_partition_cache.items()}
    )


def _observe_queue_partition_active_count(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_queue_partition_metric(lambda sample: sample.active_partitions)


def _observe_queue_partition_saturated_count(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_queue_partition_metric(lambda sample: sample.saturated_partitions)


def _observe_queue_partition_held_slots(options: CallbackOptions) -> Iterable[Observation]:
    return _observe_queue_partition_metric(lambda sample: sample.held_slots)


_queue_partition_active_gauge = _module_observable_gauge(
    "taskq.queue.partition_active_count",
    attr="_queue_partition_active_gauge",
    description=(
        "Tenant partitions of a round-robin queue that hold at least one live "
        "leased slot, per queue, sampled by the leader (the 100 highest keep "
        "their own series; the rest collapse onto one '_other_' series). A "
        "partition is one fairness key; its identity is never a label."
    ),
    unit="1",
    callbacks=[_observe_queue_partition_active_count],
)

_queue_partition_saturated_gauge = _module_observable_gauge(
    "taskq.queue.partition_saturated_count",
    attr="_queue_partition_saturated_gauge",
    description=(
        "Tenant partitions of a round-robin queue that hold their whole "
        "max_concurrent_per_key budget, per queue, sampled by the leader "
        "(same cap: the 100 highest keep their own series). The partitions "
        "whose next claim the claim-time damper refuses; a queue carrying no "
        "budget reports none."
    ),
    unit="1",
    callbacks=[_observe_queue_partition_saturated_count],
)

_queue_partition_held_slots_gauge = _module_observable_gauge(
    "taskq.queue.partition_held_slots",
    attr="_queue_partition_held_slots_gauge",
    description=(
        "Leased reservation slots held across a round-robin queue's tenant "
        "partitions, per queue, sampled by the leader (same cap). Read beside "
        "the queue's max_concurrent cap to see how much of it the partitions "
        "are actually spending."
    ),
    unit="1",
    callbacks=[_observe_queue_partition_held_slots],
)


_INTERRUPTED_RELEASE_HISTORY_LIMIT: Final[int] = 4096
_interrupted_releases: OrderedDict[tuple[UUID, int, int | None], None] = OrderedDict()
"""Recent claims whose ``jobs.interrupted`` increment has been emitted.

The release identity ``(job_id, attempt, claim_epoch)`` is the same for the
statement and read-back observers, and a later claim has a different key. The
FIFO bound preserves their short shutdown-window deduplication without
retaining every release when an embedded worker restarts in one process. Both
observers run on the worker's event loop with no await in the check-and-record
below, so the pair needs no lock.
"""


def record_job_interrupted(
    actor: str,
    *,
    held: bool,
    job_id: UUID | None = None,
    attempt: int | None = None,
    claim_epoch: int | None = None,
) -> None:
    """Bump the jobs.interrupted counter, once per released claim.

    Called when a worker shutdown releases a running attempt back to the
    fleet (``mark_interrupted`` landed). ``held`` buckets the release by
    whether the row was parked behind a hold (the actor was still running
    when the graces expired) or re-pended immediately, the split an
    operator reads to see whether deploys are interrupting responsive or
    unresponsive actors. Attributes: actor, hold ("0" | ">0").
    Respects ``_otel_enabled``, no-op when False.

    The claim identity (``job_id``, ``attempt``, ``claim_epoch``) is
    optional, and the published call shape ``record_job_interrupted(actor,
    held=...)`` keeps working without it: such a caller counts every call,
    the contract this helper always had. With the identity the counter
    counts releases, not observations: a release has two writers, the
    statement that closed it (the consumer's arm or the shutdown's
    RELEASING phase, whichever won the fence) and the read-back that
    proves a committed write whose acknowledgement was lost
    (``worker/_terminal_ack_recovery.py``). Both derive the same
    ``actor``/``held`` pair from the row, so whichever arrives first is
    the single increment for that claim and the second is dropped;
    without the key the read-back would double-count the releases the
    fence race also reports. ``claim_epoch`` may be ``None`` (a row with
    no epoch); ``job_id`` and ``attempt`` together are the identity, the
    pair that separates one release of a job from the next.
    """
    if not _otel_enabled:
        return
    if job_id is not None and attempt is not None:
        key = (job_id, attempt, claim_epoch)
        if key in _interrupted_releases:
            return
        _interrupted_releases[key] = None
        while len(_interrupted_releases) > _INTERRUPTED_RELEASE_HISTORY_LIMIT:
            _interrupted_releases.popitem(last=False)
    _lazy_counter(
        "taskq.jobs.interrupted",
        description=(
            "Running attempts released back to the fleet by a worker "
            "shutdown (the spent attempt stands: the attempt did start "
            "executing, so its increment is not refunded and re-dispatch "
            "advances the attempt epoch). "
            "Attributes: actor, hold ('0' | '>0')."
        ),
    ).add(1, {"actor": actor, "hold": ">0" if held else "0"})


def record_job_interrupted_noop(actor: str | None) -> None:
    """Bump the jobs.interrupted_noop counter.

    Called when ``mark_interrupted``'s fence declines the release (the row
    moved: a reclaim, a terminal write, or an operator cancel in flight
    owns it). A silent no-op here is the failure mode the project rule
    names, an interruption that looks released but never landed, so the
    fenced-out path is instrumented alongside the success path.
    ``actor`` is None when the fenced-out read cannot attribute one.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.jobs.interrupted_noop",
        description=(
            "mark_interrupted calls declined by the fence (row not "
            "running-owned at the attempt epoch, or an operator cancel in "
            "flight). Attributes: actor (when attributable)."
        ),
    ).add(1, {"actor": actor if actor is not None else ""})


def record_enqueue_dedup(dedup_reason: str) -> None:
    """Bump the enqueue.dedups counter.

    Called from the shared dedup-report helper
    (``backend/_enqueue.py::_log_enqueue_dedup``) at every dedup hit, on
    both backends, the log lines are per-hit observability, and the
    per-hit terminal-target WARNING arm is budget-bounded at batch
    scale, so the RATE a stampede produces has no log channel left to
    ride on; this counter is that rate. ``dedup_reason`` is the bounded
    enum of reasons a hit can occur (``unique_for`` |
    ``idempotency_key`` | ``zombie_ack_lost``), the same value the
    helper logs, never a caller-controlled string.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.enqueue.dedups",
        description=(
            "Enqueue dedup hits (an enqueue returned an existing row instead "
            "of writing one). Attributes: dedup_reason ('unique_for' | "
            "'idempotency_key' | 'zombie_ack_lost'). The per-hit log lines "
            "are budget-bounded at batch scale; this counter is the rate "
            "signal that survives the bound."
        ),
    ).add(1, {"dedup_reason": dedup_reason})


def record_ratelimit_acquire_dependency_failure(error_type: str) -> None:
    """Bump the ratelimit.acquire_dependency_failures counter.

    Called when a rate-limit acquire fails because the limiter's store ,
    Redis, or the PG fallback behind it, could not answer: on the active
    dispatch path, where the worker fails the acquire closed as a denial,
    and when an in-flight acquire settles with a store error while its
    caller was being cancelled (the same outage seen from the settlement
    path, reported there on the ``ratelimit-cancel-inflight-error``
    warning). An AVAILABILITY
    signal, distinct from ``taskq.reservation.denials``, which counts
    admission decisions: a denial with this counter rising is an outage
    masquerading as contention, and an operator must read the two
    together before scaling a bucket. ``error_type`` is the exception
    class name.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.ratelimit.acquire_dependency_failures",
        description=(
            "Rate-limit acquires that failed on a store dependency (Redis "
            "or the PG fallback): failed closed as denials on the active "
            "dispatch path, or settled with a store error while their "
            "caller was cancelled. An availability signal, distinct from "
            "reservation.denials (admission decisions). Attributes: "
            "error_type (exception class name)."
        ),
    ).add(1, {"error_type": error_type})


def record_reservation_denial(bucket_name: str, source: str) -> None:
    """Bump the reservation.denials counter.

    Called at the reservation-class denial handler for every
    ``ReservationUnavailable`` a worker fields. ``source`` is
    ``'reservation'`` or ``'rate_limit'`` (bounded). ``bucket_name`` is
    accepted so the call site reads naturally but is deliberately not a
    dimension: keyed bucket names are caller-derived and unbounded, so
    the label would reintroduce the cardinality class the queue-label cap
    exists to prevent.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    del bucket_name  # Why: not a dimension -- see the cardinality note above.
    _lazy_counter(
        "taskq.reservation.denials",
        description=(
            "Reservation/rate-limit admission denials surfaced to a worker "
            "handler. Attributes: source ('reservation' | 'rate_limit'). "
            "Bucket names are not a dimension (caller-controlled "
            "cardinality)."
        ),
    ).add(1, {"source": source})


def record_reservation_reclaim_drain_failure(error_type: str) -> None:
    """Bump the ratelimit.reclaim_drain_failures counter.

    Called when the keyed-reservation slot-row reclaim drain fails. A
    persistently failing drain strands ``reservation_slots`` rows, a
    STORAGE signal, and the pending-depth gauge shows the backlog
    forming. Distinct from heal failures, which are an AVAILABILITY
    signal; the two must not share a counter.
    ``error_type`` is the exception class name.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.ratelimit.reclaim_drain_failures",
        description=(
            "Failures of the keyed-reservation slot-row reclaim drain (a "
            "failed drain strands reservation_slots rows -- storage). "
            "Attributes: error_type. Distinct from reclaim_heal_failures "
            "(availability)."
        ),
    ).add(1, {"error_type": error_type})


def record_reservation_reclaim_drain_duration(elapsed_seconds: float) -> None:
    """Record the wall-clock duration of one reclaim drain statement.

    Recorded on success and failure alike (callers pass it from a
    ``finally``), so a timeout that aborted the drain still leaves a
    duration sample.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_histogram(
        "taskq.ratelimit.reclaim_drain_duration",
        description="Wall-clock duration of one keyed-reservation reclaim drain statement.",
        unit="s",
    ).record(elapsed_seconds)


def record_reservation_reclaim_drain_rows(rows: int) -> None:
    """Count rows deleted by one keyed-reclaim drain, ``reservation_slots``
    slot rows and ``rate_limit_buckets`` bucket rows alike.

    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.ratelimit.reclaim_drain_rows",
        description=(
            "Rows deleted by the keyed-reclaim drain, reservation_slots and "
            "rate_limit_buckets alike (RETURNING-confirmed)."
        ),
    ).add(rows)


def record_reservation_reclaim_heal_failure(error_type: str) -> None:
    """Bump the ratelimit.reclaim_heal_failures counter.

    Called when the acquire-path re-materialisation heal for a keyed
    bucket whose slot rows were deleted by a sibling worker's drain
    fails. A failing heal denies new admissions for that bucket, an
    AVAILABILITY signal, the opposite of a drain failure (storage); the
    two must not share a counter.
    ``error_type`` is the exception class name.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.ratelimit.reclaim_heal_failures",
        description=(
            "Failures of the acquire-path re-materialisation heal for keyed "
            "buckets whose slot rows a sibling worker's drain deleted (a "
            "failed heal denies new admissions -- availability). "
            "Attributes: error_type. Distinct from reclaim_drain_failures "
            "(storage)."
        ),
    ).add(1, {"error_type": error_type})


_keyed_reclaim_pending: int = 0


def update_keyed_reclaim_pending(depth: int) -> None:
    """Replace the pending-reclaim depth (evicted bucket names waiting for
    the next drain tick).

    A persistently non-zero value alongside a rising drain-failure
    counter is the visible signature of broken reclamation; the depth is
    a scalar because bucket names are caller-controlled and must not
    become label cardinality.
    """
    global _keyed_reclaim_pending
    _keyed_reclaim_pending = depth


def _observe_keyed_reclaim_pending(options: CallbackOptions) -> Iterable[Observation]:
    yield Observation(_keyed_reclaim_pending)


_keyed_reclaim_pending_gauge = _module_observable_gauge(
    "taskq.ratelimit.reclaim_pending",
    attr="_keyed_reclaim_pending_gauge",
    description=(
        "Evicted keyed bucket names, reservations and rate limits alike, "
        "waiting for their rows (slot or bucket) to be reclaimed by the next "
        "drain tick (scalar: bucket names are not a dimension)."
    ),
    unit="1",
    callbacks=[_observe_keyed_reclaim_pending],
)


# ── Rate-limit bucket tokens: the scrape's live admission state ────────
#
# Before this gauge the admin's rate-limits page was the only surface a
# bucket's live token state reached (it peeks via
# ``RateLimitRegistry.peek_all``); a scrape showed only the denial and
# refund-failure rates, never the bucket LEVEL. A bucket parked at 0
# tokens with a healthy-looking denial rate's cause invisible, a
# misconfigured capacity nobody could see, all page-render-only.
#
# Cardinality doctrine, applied exactly: statically-registered buckets
# (the operator's own ``registry.register`` calls, bounded by the code
# the user ships) get one series per (bucket, kind). keyed buckets
# (``base_name:key`` materialised per tenant/session id — caller-
# controlled, unbounded) contribute no per-key series: their tokens are
# summed into one aggregate per kind under the fixed ``_other_`` bucket
# label, the reclaim_pending precedent (keyed values never labels, the
# aggregate scalar). The kind label is the ops.py page's own bounded
# derivation (token_bucket / sliding_window_log / sliding_window_gcra).

_ratelimit_bucket_tokens_cache: dict[tuple[str, str], float] = {}


def update_ratelimit_bucket_tokens_cache(data: Mapping[tuple[str, str], float]) -> None:
    """Replace the rate-limit bucket-tokens cache with fresh peek data.

    Fed by the leader's rate-limit sampler every 15s, keyed
    ``(bucket, kind)``; keyed-materialised buckets arrive PRE-AGGREGATED
    under ``bucket='_other_'`` with their own kind, so the cache's shape
    is the series set and nothing at scrape time can mint a per-key
    series.
    """
    global _ratelimit_bucket_tokens_cache
    _ratelimit_bucket_tokens_cache = dict(data)


def _observe_ratelimit_bucket_tokens(options: CallbackOptions) -> Iterable[Observation]:
    for (bucket, kind), tokens in _ratelimit_bucket_tokens_cache.items():
        yield Observation(tokens, {"bucket": bucket, "kind": kind})


_ratelimit_bucket_tokens_gauge = _module_observable_gauge(
    "taskq.ratelimit.bucket_tokens",
    attr="_ratelimit_bucket_tokens_gauge",
    description=(
        "Admission budget currently left in each rate-limit bucket: "
        "tokens_remaining for a token bucket, remaining admissions for a "
        "sliding window, sampled by the leader every 15s via the same "
        "peek the admin rate-limits page renders. Attributes: bucket, "
        "kind (token_bucket / sliding_window_log / sliding_window_gcra, "
        "the page's own derivation). STATICALLY-REGISTERED buckets only "
        "as named series (bounded by the code the user ships); "
        "keyed-materialised buckets (base_name:key) contribute NO per-key "
        "series — their tokens are summed per kind under bucket='_other_' "
        "(the reclaim_pending precedent: keyed values never become label "
        "cardinality). A named series pinned at 0 is an exhausted "
        "admission budget; read beside taskq.ratelimit.denials for the "
        "rate."
    ),
    unit="1",
    callbacks=[_observe_ratelimit_bucket_tokens],
)


_leader_election_attempts = _module_counter(
    "taskq.leader.election_attempts",
    attr="_leader_election_attempts",
    description="Leader election attempts. No dimensions.",
    unit="1",
)

_leader_election_failures = _module_counter(
    "taskq.leader.election_failures",
    attr="_leader_election_failures",
    description="Election attempts that did not win the lock. No dimensions.",
    unit="1",
)


def record_election_attempt(worker_id: str, *, won: bool) -> None:
    """Record a leader election attempt.

    Always increments ``election_attempts``; increments ``election_failures``
    only when the attempt did not win the lock.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    del worker_id  # Why: not a dimension -- see the cardinality note above.
    _leader_election_attempts.add(1)
    if not won:
        _leader_election_failures.add(1)


#: Why the ``actor`` label on the cron failure balance is capped
#: ------------------------------------------------------------
#: Every other actor-labeled instrument receives actors that flowed
#: through registration: the job-side emitters get ``ActorRef`` names
#: (``JobsClient.enqueue`` and its batch variants only accept registered
#: refs), and the cron loop's success/suppression paths
#: (:func:`record_published_message`, :func:`record_backpressure_error`)
#: only emit after the tick resolved the actor against ``actor_config``.
#: :func:`record_cron_failure`'s failure path and
#: :func:`record_cron_overlap_suppression` cannot lean on that: they emit
#: the raw ``cron_schedules.actor`` string, and ``create_schedule`` accepts
#: any string at creation time (validation is deferred to fire time by
#: design -- a schedule may legitimately reference an actor that registers
#: later).  A dangling, misspelled or tenant-generated actor
#: name then fails every tick's planning loop, each failure adding +1
#: under its own arbitrary string -- one metric series per distinct
#: string, unbounded, the exact otlp cardinality failure the module
#: header warns about.  The label is therefore admitted through the same
#: first-N-then-overflow mechanism as ``queue`` (see the note above
#: ``_bounded_queue``): the first ``_MAX_ACTOR_LABEL_VALUES`` distinct
#: names a process sees keep their own series, later names collapse onto
#: the fixed ``_other_`` value, and the real name still rides the
#: ``cron fired`` / ``cron fire failed`` log lines and the cron-fire
#: span, where cardinality is free.

_MAX_ACTOR_LABEL_VALUES: int = 100
_ACTOR_LABEL_OVERFLOW: str = "_other_"

_cron_actor_label_values: set[str] = set()


def _bounded_cron_actor(actor: str) -> str:
    """Return *actor*, or the fixed overflow label once the cap is reached.

    See the cardinality note above.
    """
    return _admitted_label_value(
        _cron_actor_label_values, actor, _MAX_ACTOR_LABEL_VALUES, _ACTOR_LABEL_OVERFLOW
    )


#: The ``bucket`` label of ``taskq.ratelimit.refund_failures`` is the one
#: remaining open-ended label the contract above did not yet name: a keyed
#: bucket's handle name is ``f"{base_name}:{key}"`` and the key part is
#: caller-controlled payload data (a tenant id, a session id) with no
#: cardinality bound. The registry's own entry cap bounds the live
#: registry, but the counter is emitted from rollback / release failures and
#: unrecovered in-flight acquires with the concrete bucket name, so the OTel
#: SDK's cumulative storage would mint one never-released series per
#: distinct (key, backend, error_type) triple ever seen: a map keyed by
#: caller-controlled strings that grows monotonically for the life of the
#: process (the slow-leak shape the registry caps exist to prevent
#: everywhere else). The same first-N-then-overflow mechanism as ``queue``
#: bounds it: the first ``_MAX_BUCKET_LABEL_VALUES`` distinct names keep
#: their own series, later names collapse onto ``_other_``. Queue-partition
#: buckets always collapse: their per-tenant names never become metric labels.
#: On rollback/release
#: and cancellation-settlement paths, per-bucket attribution also rides the
#: ``ratelimit-rollback-failure``, ``ratelimit-cancel-inflight-timeout``,
#: or ``ratelimit-cancel-inflight-error`` log line, where cardinality is free.
_MAX_BUCKET_LABEL_VALUES: int = 100
_BUCKET_LABEL_OVERFLOW: str = "_other_"

_bucket_label_values: set[str] = set()


def _bounded_bucket(bucket: str) -> str:
    """Return a bounded bucket label; partition buckets always overflow."""
    if bucket.startswith(QUEUE_PARTITION_CONCURRENCY_PREFIX):
        return _BUCKET_LABEL_OVERFLOW
    return _admitted_label_value(
        _bucket_label_values, bucket, _MAX_BUCKET_LABEL_VALUES, _BUCKET_LABEL_OVERFLOW
    )


_cron_consecutive_failures = _module_up_down_counter(
    "taskq.cron.consecutive_failures",
    attr="_cron_consecutive_failures",
    description=(
        "Cron execution failures currently outstanding per actor: the SUM "
        "of cron_schedules.consecutive_failures over the actor's schedules. "
        "Each tick reconciles the series against that sum over the whole "
        "table, so enables, disables and deletes performed by any process "
        "self-correct on the next tick with due work and the value returns "
        "to zero once no schedule is failing. The actor label is capped "
        "at the first 100 distinct names per process (overflow collapses "
        "to '_other_'). Per-schedule attribution is on the cron fired / "
        "cron fire failed log lines and the cron-fire span's per-schedule "
        "identity attribute, not on this label -- see the cardinality note "
        "above _lock_expires_in_seconds."
    ),
    unit="1",
)


_cron_lock_contention = _module_counter(
    "taskq.cron.lock_contention",
    attr="_cron_lock_contention",
    unit="1",
    description=(
        "Cron ticks that returned without firing because another session held "
        "the cron advisory lock."
    ),
)


def record_cron_lock_contention(worker_id: str) -> None:
    """Count a cron tick skipped because the advisory lock was held.

    A steady low rate is the benign leader-handover overlap. A rate equal to
    the tick rate, sustained, means cron is not running anywhere: the lock is
    transaction-scoped and releases on COMMIT/ROLLBACK, which never happens if
    the holding session was partitioned without a FIN. Before this counter the
    two were indistinguishable, because the contended branch returned in
    silence.
    Respects ``_otel_enabled`` -- no-op when False.
    """
    if not _otel_enabled:
        return
    del worker_id  # Why: not a dimension -- see the cardinality note above.
    _cron_lock_contention.add(1)


_cron_budget_deferrals = _module_counter(
    "taskq.cron.budget_deferrals",
    attr="_cron_budget_deferrals",
    unit="1",
    description=(
        "Cron fires deferred without a strike because the factory could not be "
        "started this tick: either the tick's funded factory budget had no "
        "fundable grant left (deferral_reason='tick_budget' on "
        "cron-fire-budget-deferred) or the bounded daemon factory pool refused "
        "admission (deferral_reason='factory_pool_refused': full queue, failed "
        "worker start, or the 16-thread process-wide residue ceiling reached "
        "after saturated generations retired with "
        "cron-factory-pool-saturated-retired). A brief burst is catch-up "
        "draining in tick-sized batches; a SUSTAINED rate means either one "
        "slow-but-successful factory is monopolizing the tick budget every tick "
        "or abandoned hung factories have saturated the factory pool. For "
        "tick-budget monopolization, tighten TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT "
        "below the monopolizing factory's duration (so it strikes and "
        "auto-disables) or raise TASKQ_DISPATCHER_COMMAND_TIMEOUT. For "
        "factory-pool refusal, transient hangs self-heal when blocked factories "
        "return, but permanently parked threads cannot be interrupted by tuning "
        "knobs or auto-disabling the schedule: disable or fix the hanging "
        "factory and restart the worker to reclaim them. Per-schedule "
        "attribution and deferral_reason are on the cron-fire-budget-deferred "
        "log line; the actor label is capped like "
        "taskq.cron.consecutive_failures (first 100 distinct names, overflow "
        "collapses to '_other_')."
    ),
)


def record_cron_budget_deferral(actor: str) -> None:
    """Count one cron fire deferred without a strike (tick budget or pool refusal).

    The alertable face of the no-strike deferral path: the log event
    (``cron-fire-budget-deferred``) is unconditional and carries per-schedule
    attribution plus ``deferral_reason`` (``"tick_budget"`` or
    ``"factory_pool_refused"``); this counter is the series an operator alerts
    on when deferrals stop being transient. See the counter's description for
    diagnosis and remediation of both causes.
    Labeled by ``actor``, admitted through the same cap as
    :func:`record_cron_failure` (schedule rows accept any string at
    creation time, so the label is bounded).
    Respects ``_otel_enabled``: no-op when False.
    """
    if not _otel_enabled:
        return
    label = _bounded_cron_actor(actor)
    _cron_budget_deferrals.add(1, {"actor": label})


def record_cron_overlap_suppression(actor: str) -> None:
    """Count one cron fire suppressed because its schedule already has an active job.

    Emitted from the tick's commit-gated emission (``cron_loop._emit``), so a
    rolled-back tick reports nothing. One increment per committed due fire
    skipped under ``overlap_policy='skip'``; a sustained rate means the
    schedule's work outlasts its period, and ``last_fired_at`` not advancing
    is the schedule-level confirmation. The actor label is admitted through
    the same cap as :func:`record_cron_failure` (schedule rows accept any
    string at creation time); per-schedule attribution and the blocking job
    id ride the ``cron-overlap-suppressed`` log line and cron-fire span, never
    the metric label.
    Respects ``_otel_enabled``: no-op when False.
    """
    if not _otel_enabled:
        return
    label = _bounded_cron_actor(actor)
    _lazy_counter(
        "taskq.cron.overlap_suppressions",
        description=(
            "Cron fires skipped because the same schedule already had a job "
            "in pending, scheduled, or running (overlap_policy='skip'). One "
            "increment per committed suppressed due fire; a sustained rate "
            "means the schedule's work outlasts its period. Read beside "
            "taskq.cron.skipped_slots and taskq.cron.slots_behind; the "
            "blocking job id and per-schedule attribution ride the "
            "cron-overlap-suppressed log line and cron-fire span. The actor "
            "label is capped like taskq.cron.consecutive_failures (first 100 "
            "distinct names, overflow collapses to '_other_')."
        ),
    ).add(1, {"actor": label})


#: Why the skipped-slots counter resolves lazily
#: ---------------------------------------------
#: The instrument follows the :func:`_lazy_counter` discipline (resolved on
#: the current meter at call time, memoized per meter identity) rather than
#: the import-time singletons its cron siblings use: the meter-isolating
#: test harnesses and an application that configures its SDK after import
#: both need the call-time resolution, and this counter is new enough to
#: have no import-time consumer that would pin the older pattern.
def record_cron_skipped_slots(actor: str, count: int) -> None:
    """Count *count* cron slots a fire attempt dropped, labeled by actor.

    The catch-up window's skip branch (``cron_loop._plan_fire``) is the
    system ADMITTING it is losing the race: a schedule's ``next_fire_at``
    fell behind ``server_now - cron_catch_up_window``, and every schedule
    occurrence between the owed slot and the recomputed one is a fire the
    system will not even attempt. Until this counter existed that
    admission was log-only (the ``cron missed slots skipped`` warning),
    so "jobs clearing slower than the cron period" -- the runaway
    fan-out -- was invisible on the metrics plane.

    *count* is in FIRE UNITS, not seconds: a ``*/5`` schedule reported as
    3 is three dropped fires (about 15 minutes of schedule time), the
    unit the runaway predicate compares against the cron period. The
    count is emitted from the tick's commit-gated emission, so a rolled
    back tick (whose owed slots are re-attempted, not dropped) reports
    nothing. It covers committed advances from both fires and suppressions
    (a budget-deferred fire of an overdue schedule durably advances
    ``next_fire_at`` past the owed slots, so its skips count too); a
    phase-guard-preserved concurrent edit leaves those slots due and counts
    nothing. The clearance comparison itself -- fires vs. job completion
    rate, the runaway PREDICATE -- lives in ``taskq.insights``; this
    counter is one of the producer-side facts it reads.

    A floor, not always the depth: the count walk is bounded by a slice
    of the tick's own deadline (``cron_loop._SKIP_WALK_BUDGET_FRACTION``)
    so a fleet-down backlog cannot outlive the tick and livelock the
    fleet. A walk its budget cut short reports the count it reached and
    flags it ``skipped_slots_partial=True`` on the ``cron missed slots
    skipped`` warning, the ``cron fired`` line and the fire span; the
    counter and the depth gauge then read that lower bound. Every
    consumer tolerates it -- the runaway predicate compares the depth
    against the cron period, and a backlog deeper than the budget's
    reach is deeper than any period.

    Labeled by ``actor``, admitted through the same cap as
    :func:`record_cron_failure` (schedule rows accept any string at
    creation time, so the label is bounded). Per-schedule attribution
    rides the ``cron missed slots skipped`` warning, the ``cron fired``
    log line and the cron-fire span's ``taskq.cron.skipped_slots``
    attribute, where cardinality is free. The depth companion (how far
    behind, not just that a drop happened) is the
    ``taskq.cron.slots_behind`` gauge.
    Respects ``_otel_enabled``: no-op when False.
    """
    if not _otel_enabled:
        return
    label = _bounded_cron_actor(actor)
    _lazy_counter(
        "taskq.cron.skipped_slots",
        description=(
            "Cron schedule occurrences a fire attempt DROPPED because the "
            "schedule's next_fire_at fell behind the catch-up window "
            "(server_now - TASKQ_CRON_CATCH_UP_WINDOW): fires the system "
            "could not even attempt, counted in fire units (a */5 schedule "
            "reported as 3 is three dropped fires). One increment per fire "
            "attempt, carrying that attempt's full drop count; a non-zero "
            "rate is the leader losing the race -- the cron period, the "
            "tick cadence or the catch-up window no longer fits the "
            "schedule's real delivery time. Delayed-not-lost does not "
            "apply: skipped slots are never replayed (the recompute lands "
            "next_fire_at in the future), the count IS the record of what "
            "was dropped -- except when the count walk's tick-budget slice "
            "expired mid-backlog, which the cron missed slots skipped "
            "warning flags as skipped_slots_partial: the count is then a "
            "floor (a backlog that deep is past any runaway predicate "
            "anyway). Read beside taskq.cron.slots_behind (the "
            "per-attempt depth) and taskq.cron.budget_deferrals (a "
            "different, budget-shaped lag). The actor label is capped like "
            "taskq.cron.consecutive_failures (first 100 distinct names, "
            "overflow collapses to '_other_'); per-schedule attribution is "
            "on the cron missed slots skipped / cron fired log lines and "
            "the cron-fire span."
        ),
    ).add(count, {"actor": label})


def record_cron_fired_to_paused_queue(actor: str) -> None:
    """Count one cron fire whose jobs landed on a PAUSED queue.

    Pause stops claims, never producers: a schedule keeps firing and
    advancing onto a paused queue, so the backlog behind a pause keeps
    growing on purpose. That is the intended semantics, and it is also
    exactly the shape that looks like a runaway producer on every
    fire-volume panel. A non-zero rate here is the operator's signal to
    choose deliberately: resume the queue, or disable the schedule.

    Emitted from the tick's commit-gated emission (``cron_loop._emit``),
    so a rolled-back tick -- whose fires were never durable -- reports
    nothing. Labeled by ``actor``, admitted through the same cap as
    :func:`record_cron_failure`; per-schedule attribution and the queue
    name ride the ``cron fired to paused queue`` log line.
    Respects ``_otel_enabled``: no-op when False.
    """
    if not _otel_enabled:
        return
    label = _bounded_cron_actor(actor)
    _lazy_counter(
        "taskq.cron.fired_to_paused_queue",
        description=(
            "Cron fires whose enqueued jobs landed on a PAUSED queue. Pause "
            "stops new claims only, so a paused queue's cron-fed backlog "
            "grows by design; a sustained rate means a production loop is "
            "running into a deliberate hold. Pair with taskq.queue.paused "
            "and taskq.queue.paused_age_seconds (the hold) and "
            "taskq.queue.depth (the accumulating backlog) when deciding to "
            "resume the queue or disable the schedule. The actor label is "
            "capped like taskq.cron.consecutive_failures (first 100 "
            "distinct names, overflow collapses to '_other_'); the queue "
            "rides the cron fired to paused queue log line."
        ),
    ).add(1, {"actor": label})


type ScheduleBulkDrainOperation = Literal[
    "disable_schedules_for_actors",
    "prune_orphan_schedules",
    "recover_auto_disabled_schedules",
]
"""Closed ``operation`` label set for ``taskq.schedule.bulk_drain_timeouts``."""


def record_schedule_bulk_drain_timeout(operation: ScheduleBulkDrainOperation) -> None:
    """Count a foreground schedule bulk-drain batch aborted by a timeout.

    Called from ``taskq.backend._schedules._drain_schedule_batch`` when a batch
    hits a client, statement, or transaction deadline (``TimeoutError``,
    PostgreSQL ``QueryCanceledError`` / ``57014``, or transaction timeout).
    Caller task cancellation (``asyncio.CancelledError``) is deliberately
    excluded from this counter. Kept distinct from
    ``taskq.maintenance_leader.sweep_timeouts`` so retryable foreground client
    drains never fire the maintenance-leader ``TaskQSweepTimeouts`` alert with
    undocumented ``sweep_name`` labels.
    Respects ``_otel_enabled``: no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.schedule.bulk_drain_timeouts",
        description=(
            "Foreground schedule bulk-drain batches aborted by a deadline or "
            "server-side statement/transaction timeout. Attributes: operation "
            "('disable_schedules_for_actors' | 'prune_orphan_schedules' | "
            "'recover_auto_disabled_schedules'). "
            "Kept separate from taskq.maintenance_leader.sweep_timeouts so "
            "retryable foreground client calls do not trigger leader-sweep alerts."
        ),
    ).add(1, {"operation": operation})


def record_cron_failure(actor: str, delta: int) -> None:
    """Record a cron failure delta on the UpDownCounter.

    On failure, callers add ``+1`` per failure. On success, callers add
    ``-current_count`` for that schedule to reset the counter to zero ,
    a simple ``add(-1)`` would leave a non-zero cumulative value if
    there were multiple consecutive failures.

    Labeled by ``actor``, admitted through the same cap as ``queue``:
    the failure path emits the raw ``cron_schedules.actor`` string and
    schedule rows accept any string at creation time, so the first
    ``_MAX_ACTOR_LABEL_VALUES`` distinct names keep their series and
    later names collapse onto ``_other_`` (see the cardinality note
    above ``_bounded_cron_actor``).  Schedules on one actor share a
    series, and the per-schedule attribution the caller already holds
    rides on the ``cron fired`` / ``cron fire failed`` log lines and the
    cron-fire span instead, ``schedule_id`` is a per-row,
    runtime-minted UUID and identity-like (see the cardinality note
    above ``_lock_expires_in_seconds``).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    label = _bounded_cron_actor(actor)
    _cron_consecutive_failures.add(delta, {"actor": label})
    level = _cron_failure_level()
    level[label] = level.get(label, 0) + delta


_cron_failure_levels: "WeakKeyDictionary[object, dict[str, int]]" = WeakKeyDictionary()
"""Per-instrument record of the value put on each actor's failure series.

An UpDownCounter only accepts deltas, so reconciling it against the
database's own count needs the level the deltas have reached, see
:func:`reconcile_cron_failures`.  Keyed by the instrument because the
level describes THAT instrument's series: a fresh instrument starts from
zero and must not inherit a level accumulated on another one.
"""


def _cron_failure_level() -> dict[str, int]:
    """The level ledger for the failure counter currently installed."""
    level = _cron_failure_levels.get(_cron_consecutive_failures)
    if level is None:
        level = {}
        _cron_failure_levels[_cron_consecutive_failures] = level
    return level


def reconcile_cron_failures(totals: Mapping[str, int]) -> None:
    """Move each actor's failure series onto *totals*, the database's own
    summed ``cron_schedules.consecutive_failures`` per actor.

    The series answers "is any schedule failing right now", and only the
    database knows.  Schedules are enabled, disabled and deleted by
    clients, by the CLI and by the admin UI, every one of them outside
    the process that emits this metric, and each of those actions clears
    or removes a count some worker counted up.  A worker cannot emit
    another process's delta, so a balance built from this process's
    deltas alone can only drift upward: an actor whose last failing
    schedule was deleted a month ago would report a failure level
    forever, and an alert on the series becomes unreadable exactly when
    an operator needs it.  Reconciling against the database each tick
    makes every out-of-process change self-correct on the next tick with
    due work.

    *totals* must be the complete per-actor truth, every actor with a
    failing schedule anywhere in the table (see ``_cron_table_telemetry``),
    not the slice one tick's batch happened to touch.  A batch covers only
    DUE schedules, so an actor whose failing schedule was deleted or
    disabled with nothing left due never appears in a batch again; under a
    batch-scoped *totals* its level would strand at its last value.  An
    actor ABSENT from *totals* therefore reads as a true zero, the
    database holds no failing schedule for it, and its series is returned
    to zero here.

    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    wanted: dict[str, int] = {}
    for actor, total in totals.items():
        label = _bounded_cron_actor(actor)
        # Distinct actors can share the overflow label, so their totals
        # sum onto the one series they share.
        wanted[label] = wanted.get(label, 0) + total
    level = _cron_failure_level()
    for label, target in wanted.items():
        delta = target - level.get(label, 0)
        if delta:
            _cron_consecutive_failures.add(delta, {"actor": label})
        level[label] = target
    # *totals* is the complete truth, so a label the database no longer
    # reports is a schedule set that stopped failing somewhere else ,
    # return it to zero rather than stranding its last level.
    for label in list(level):
        if label not in wanted:
            stranded = level.pop(label)
            if stranded:
                _cron_consecutive_failures.add(-stranded, {"actor": label})


_disabled_schedules_count: int | None = None
_failure_disabled_schedules_count: int | None = None


def disabled_schedules_count() -> int | None:
    """Return the current cached total disabled-schedules gauge level (``None`` when absent)."""
    return _disabled_schedules_count


def failure_disabled_schedules_count() -> int | None:
    """Return the current cached failure-disabled schedules gauge level (``None`` when absent)."""
    return _failure_disabled_schedules_count


def update_disabled_schedules_count(count: int | None) -> None:
    """Update the module-level total disabled-schedules count (``None`` clears to absent).

    Refreshed on the leader's periodic metrics cadence (``_queue_depth_loop``)
    and immediately on auto-disabling cron ticks from the database's
    ``enabled = false`` count, so the gauge settles on what every process has
    left behind (failure-count auto-disables, bulk
    ``disable_schedules_for_actors`` teardowns, operator pauses,
    disabled-at-birth rows, and recoveries) and clears to absent (``None``) on
    leader demotion.
    """
    global _disabled_schedules_count
    _disabled_schedules_count = count


def update_failure_disabled_schedules_count(count: int | None) -> None:
    """Update the module-level failure-disabled schedules count (``None`` clears to absent).

    Counts rows disabled specifically by cron failure strikes
    (``enabled = false AND disabled_by = 'auto' AND last_fire_error IS NOT NULL``),
    excluding intentional operator pauses (``disabled_by = 'operator'``) and
    bulk lane teardowns via ``disable_schedules_for_actors`` (which clear
    ``last_fire_error = NULL``). Backs the ``TaskQCronScheduleDisabled`` alert
    and clears to absent (``None``) on leader demotion.
    """
    global _failure_disabled_schedules_count
    _failure_disabled_schedules_count = count


def clear_disabled_schedules_count() -> None:
    """Clear both leader-only cron disabled-schedule gauges to absent (``None``).

    Called on leader demotion and sampler read failure so a demoted pod stops
    exporting stale cron table counts instead of asserting ``0`` over a table
    it no longer samples.
    """
    global _disabled_schedules_count, _failure_disabled_schedules_count
    _disabled_schedules_count = None
    _failure_disabled_schedules_count = None


def _observe_disabled_schedules(options: CallbackOptions) -> Iterable[Observation]:
    if _disabled_schedules_count is not None:
        yield Observation(_disabled_schedules_count)


def _observe_failure_disabled_schedules(options: CallbackOptions) -> Iterable[Observation]:
    if _failure_disabled_schedules_count is not None:
        yield Observation(_failure_disabled_schedules_count)


_disabled_schedules_gauge = _module_observable_gauge(
    "taskq.cron.disabled_schedules",
    attr="_disabled_schedules_gauge",
    description=(
        "Currently disabled cron schedules (enabled = false), including "
        "failure-count auto-disables, bulk disable_schedules_for_actors "
        "teardowns, operator pauses, and disabled-at-birth rows. Sampled by "
        "the leader periodically and on auto-disabling cron ticks; absent "
        "when not leading."
    ),
    unit="1",
    callbacks=[_observe_disabled_schedules],
)

_failure_disabled_schedules_gauge = _module_observable_gauge(
    "taskq.cron.failure_disabled_schedules",
    attr="_failure_disabled_schedules_gauge",
    description=(
        "Cron schedules auto-disabled by consecutive fire failures "
        "(enabled = false AND disabled_by = 'auto' AND last_fire_error IS NOT NULL). "
        "Excludes deliberate operator pauses and bulk disable_schedules_for_actors "
        "teardowns. Sampled by the leader periodically and on auto-disabling "
        "cron ticks; absent when not leading."
    ),
    unit="1",
    callbacks=[_observe_failure_disabled_schedules],
)


# ── cron slots-behind: the runaway fan-out's depth signal ───────────────
#
# ``taskq.cron.skipped_slots`` counts that a fire attempt dropped slots;
# this gauge carries how far behind the schedule was when it did, per
# actor, in the same fire units. The value is the leader's own
# observation, not a database aggregate: the cron tick is the only place
# the drop is computed (the catch-up skip branch), so the gauge is
# published from the tick's commit-gated emission -- the leader-observable
# pattern, the same shape as ``taskq.cron.disabled_schedules`` (a
# leader-computed level re-stamped on every cron tick). A worker that is
# not the leader runs no cron tick and publishes nothing; its Prometheus
# series is simply absent, which is the honest reading for a
# cron-plane signal.

#: Per-actor, the most recent committed observation of the actor's skip
#: depth: how many fire units the actor's worst schedule in that tick was
#: behind when it skipped. Copy-on-write: the OTel reader thread iterates
#: this dict from the gauge callback while the leader's tick thread
#: rebinds it (see the publication-discipline note above the sweep caches).
_cron_slots_behind_cache: dict[str, int] = {}


def clear_cron_slots_behind_cache() -> None:
    """Clear the leader-observable skip-depth series on demotion."""
    global _cron_slots_behind_cache
    _cron_slots_behind_cache = {}


def update_cron_slots_behind(data: Mapping[str, int]) -> None:
    """Merge one cron tick's observed per-actor skip depths into the gauge.

    Called from the tick's commit-gated emission with every actor that had
    a committed fire or suppression that tick -- clean fires publish 0, so
    an actor that caught up decays its series on its next observation.
    MERGE, not replace: the tick observes only DUE schedules (a sample,
    never the whole table), so unobserved actors keep their last known
    depth rather than flapping in and out of the series set. The actor
    key is admitted through the same bounded label as the skip counter
    (schedule rows accept any string at creation time).
    """
    global _cron_slots_behind_cache
    merged = {**_cron_slots_behind_cache}
    for actor, depth in data.items():
        merged[_bounded_cron_actor(actor)] = depth
    _cron_slots_behind_cache = merged


def _observe_cron_slots_behind(options: CallbackOptions) -> Iterable[Observation]:
    for actor, depth in _cron_slots_behind_cache.items():
        yield Observation(depth, {"actor": actor})


_cron_slots_behind_gauge = _module_observable_gauge(
    "taskq.cron.slots_behind",
    attr="_cron_slots_behind_gauge",
    description=(
        "How far behind its schedule a cron actor's fire was when it "
        "skipped, in FIRE UNITS (a */5 schedule reported as 3 was three "
        "dropped fires deep): the depth companion of "
        "taskq.cron.skipped_slots. Per actor, the most recent committed "
        "cron tick's worst schedule depth; a clean fire re-observes the "
        "actor at 0. Published by the leader's cron tick only, so a "
        "non-leader process carries no series. The actor label is capped "
        "like taskq.cron.consecutive_failures (first 100 distinct names, "
        "overflow collapses to '_other_')."
    ),
    unit="1",
    callbacks=[_observe_cron_slots_behind],
)


# ── Maintenance-sweep health ───────────────────────────────────────────
#
# A sweep whose instrumentation lives only on the success path is invisible
# exactly when it fails: the timeout that aborts the sweep also aborts the
# code that would have recorded it, so a livelocking sweep emits no samples
# at all, not zero, nothing. The emitters below are called from `finally`
# blocks and failure branches so a timing-out sweep is recorded as such.
#
# Publication discipline: the three cache dicts below are read on two
# threads. The event-loop thread publishes stamps via the record_* / update_*
# functions, and the OTel SDK reader thread iterates them from the
# observable-gauge callbacks (``_observe_sweep_success`` et al.), the
# identical cross-thread shape the ``_active_leaders_lock`` in leader.py
# guards against ("Unsynchronized iteration raises RuntimeError"). So every
# writer rebinds a fresh dict (copy-on-write, like ``_queue_depth_cache``
# and ``_jobs_by_status_cache`` below) rather than mutating in place: an
# in-place insert that lands while a reader's iterator is open raises
# ``RuntimeError: dictionary changed size during iteration``, and the first
# success after startup and every post-demotion repopulation are exactly
# such inserts. A rebind is atomic and leaves the reader's already-open
# iterator over a frozen object.


def record_sweep_duration(sweep_name: str, duration_ms: float) -> None:
    """Record one maintenance call's wall-clock duration on every exit path."""
    _sweep_duration_ms.record(duration_ms, {"sweep_name": sweep_name})


_sweep_duration_ms = _module_histogram(
    "taskq.maintenance_leader.sweep_duration_ms",
    attr="_sweep_duration_ms",
    description="Per-sweep-tick wall-clock duration in milliseconds.",
    unit="ms",
    boundaries=(
        0.0,
        5.0,
        10.0,
        25.0,
        50.0,
        75.0,
        100.0,
        250.0,
        500.0,
        750.0,
        1000.0,
        2500.0,
        5000.0,
        7500.0,
        10000.0,
    ),
)


def record_sweep_rows(sweep_name: str, rows: int) -> None:
    """Record rows committed by a maintenance call, including partial drains."""
    _sweep_rows.add(rows, {"sweep_name": sweep_name})


_sweep_rows = _module_counter(
    "taskq.maintenance_leader.sweep_rows",
    attr="_sweep_rows",
    description="Rows affected per sweep tick, with sweep_name label.",
)


def record_sweep_timeout(sweep_name: str) -> None:
    """Count a sweep or sampler read that did not complete.

    Called on the failure path, never the success path. A sweep reports the
    deadline family (``TimeoutError`` / ``QueryCanceledError``), where the
    distinction between aborted and merely slow is the actionable one; a
    gauge sampler reports every failure, because its gauge keeps serving its
    last value either way and the read not happening is the whole fault.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _sweep_timeouts.add(1, {"sweep_name": sweep_name})


_sweep_timeouts = _module_counter(
    "taskq.maintenance_leader.sweep_timeouts",
    attr="_sweep_timeouts",
    description=(
        "Sweep calls aborted by a deadline or server-side statement cancel, "
        "and gauge-sampler reads that did not complete for ANY reason (the "
        "sampler sweep_names are queue_depth / backlog_detection / "
        "actor_backlog / reservation_slots / queue_partitions / wf_progress "
        "/ chain_barriers / terminal_hooks / cancel_pending / retry_ladder "
        "/ ratelimit_buckets / queue_paused / dead_letter / cron_disabled), "
        "labeled by sweep_name. The deadline names include the dedicated "
        "bounded batch loops (such as prune / batch_prune / archive_expiry "
        "/ cron / stranded_jobs / scheduled_to_pending / queue_caps), the "
        "periodic sweep-tick phases (such as expired_locks / "
        "deadline_exceeded / leaked_slots / expired_results / "
        "job_events_retention / keyed_row_reclaim / dlq_prune / "
        "stale_workers / stale_batches, and the wf_* workflow sweeps), the "
        "whole-tick fallback leader.sweep (a timeout that landed between "
        "named sweep phases), and process_local_cleanup (the sweep tick's "
        "process-local eviction tail, which can time out on a follower "
        "too). A non-zero rate means work is being aborted or going "
        "unobserved, not completing slowly."
    ),
    unit="1",
)


def record_sweep_unexpected_error(sweep_name: str) -> None:
    """Count a sweep batch that failed with an error OUTSIDE the deadline
    family.

    Called on the failure path, never the success path, from the prune
    family's batch machinery: a batch aborted by an archive
    UniqueViolation-class error (or any other transient fault the deadline
    family does not name) never reaches ``record_sweep_timeout``, and the
    sweep's own row counters and success stamps only move on success, so
    without this counter a stopped drain reads healthy on every metric
    plane. Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _sweep_unexpected_errors.add(1, {"sweep_name": sweep_name})


_sweep_unexpected_errors = _module_counter(
    "taskq.maintenance_leader.sweep_unexpected_errors",
    attr="_sweep_unexpected_errors",
    description=(
        "Sweep batch statements that failed with an error outside the "
        "deadline family (a constraint violation, a connection reset, any "
        "transient fault that is not a statement cancel), labeled by "
        "sweep_name. The deadline family is counted on sweep_timeouts; "
        "everything else that aborts a batch lands here, so a sweep that "
        "keeps failing on an unexpected error is countable even though "
        "every success-path metric it has reads healthy."
    ),
    unit="1",
)


_sweep_success_cache: dict[str, float] = {}

#: The monotonic twin of ``_sweep_success_cache``, stamped at the same
#: instant and read by ``maintenance_health``'s stalled-sweep view. Two
#: ledgers, deliberately: the exported gauge's contract is an absolute
#: Unix timestamp (``time() - value`` is staleness, an operator's
#: Promql subtraction), while the in-process staleness comparison is an
#: elapsed-time question and elapsed time belongs to the monotonic
#: domain. Anchoring the health view on the wall stamp is a bound a
#: backward clock step defeats: an ntp correction, a vm live-migration,
#: a hypervisor pause-replay moves ``time.time()`` back an hour, and
#: ``time() - last_success`` goes negative for exactly as long as the
#: real stall continues, a sweep that stopped completing an hour ago
#: reads fresh on /ready for the whole catch-up. The wall ledger keeps
#: feeding the gauge (its consumers re-derive staleness themselves and
#: can see the step in their own data); the health view reads this
#: ledger, which cannot step backwards.
_sweep_success_monotonic_cache: dict[str, float] = {}

#: The cadence-gated sweeps' own repeat interval (seconds, by sweep name):
#: the arms whose setting names how OFTEN they run rather than a row age.
#: ``maintenance_health``'s stall bound is three cadences, so an hourly arm
#: is not reported stalled ninety seconds after its last pass — a permanent
#: false degradation would hide a real stall. An arm absent here is bound by
#: the leader's ``sweep_interval``.
_sweep_cadence_cache: dict[str, float] = {}


def record_sweep_success(sweep_name: str, *, cadence_s: float | None = None) -> None:
    """Stamp a sweep call's success in both clock domains.

    Feeds the staleness gauge below (the wall ledger, an absolute Unix
    timestamp) and ``maintenance_health``'s stalled view (the monotonic
    ledger, an elapsed-time anchor, see
    ``_sweep_success_monotonic_cache`` for why the health view must not
    read the wall ledger): ``time() - last_success`` answers "is this
    sweep still making progress?" independently of row counts, so a
    sweep that finds zero eligible rows every tick (healthy) is
    distinguishable from one that never completes (stalled). The
    row-count counter and the duration histogram have a broader sample
    population than this success stamp: a timed-out sweep records duration
    and a timeout but no success stamp. Its row counter reports only
    committed work, so a failure before the first commit emits no row
    sample while a partial drain reports its committed prefix. The
    sweep_timeouts counter reconciles these different populations.

    *cadence_s* registers the sweep's own repeat interval when its setting
    names one (a cadence-gated arm); ``None`` leaves the leader's
    ``sweep_interval`` as the stall bound's cadence.

    Rebind, never write in place: the caches are iterated on the OTel
    reader thread while this runs on the event-loop thread (see the
    section comment above).
    """
    global _sweep_success_cache, _sweep_success_monotonic_cache, _sweep_cadence_cache
    _sweep_success_cache = {**_sweep_success_cache, sweep_name: time.time()}
    _sweep_success_monotonic_cache = {
        **_sweep_success_monotonic_cache,
        sweep_name: time.monotonic(),
    }
    if cadence_s is not None:
        _sweep_cadence_cache = {**_sweep_cadence_cache, sweep_name: cadence_s}


def _observe_sweep_success(options: CallbackOptions) -> Iterable[Observation]:
    for sweep_name, stamp in _sweep_success_cache.items():
        yield Observation(stamp, {"sweep_name": sweep_name})


_module_observable_gauge(
    "taskq.maintenance_leader.sweep_last_success_seconds",
    description=(
        "Unix timestamp of each sweep's last successful call. "
        "time() - this value is sweep staleness; a value that never moves "
        "while the process runs is a stalled sweep."
    ),
    unit="s",
    callbacks=[_observe_sweep_success],
)


def record_sweep_batch_size(sweep_name: str, batch_size: int) -> None:
    """Record the batch size a sweep call actually used.

    The maintenance sweeps degrade to a reduced batch after repeated
    cancellations; a worker reporting the reduced tier is reporting an
    unhealthy database and must not be silent about it. Feeds both the
    batch-size gauge below and ``maintenance_health``'s reduced-tier view
    (health.py reads the cache directly), so it is deliberately not gated
    on ``_otel_enabled``: the health body must keep reporting a latched
    reduced tier when an operator has exported telemetry off, because that
    body is the Prometheus-free surface the degraded signal exists for.
    """
    update_sweep_batch_size_cache(sweep_name, batch_size)


_sweep_batch_size_cache: dict[str, int] = {}


def update_sweep_batch_size_cache(sweep_name: str, batch_size: int) -> None:
    """Replace the recorded batch size for *sweep_name* (cache-push gauge).

    Rebind, never write in place, same cross-thread reader discipline as
    :func:`record_sweep_success`.
    """
    global _sweep_batch_size_cache
    _sweep_batch_size_cache = {**_sweep_batch_size_cache, sweep_name: batch_size}


def _observe_sweep_batch_size(options: CallbackOptions) -> Iterable[Observation]:
    for sweep_name, size in _sweep_batch_size_cache.items():
        yield Observation(size, {"sweep_name": sweep_name})


_module_observable_gauge(
    "taskq.maintenance_leader.sweep_batch_size",
    description="Rows per committed batch each sweep is currently using.",
    unit="1",
    callbacks=[_observe_sweep_batch_size],
)


_sweep_batch_size_configured_cache: dict[str, int] = {}


def record_sweep_batch_size_configured(sweep_name: str, configured_size: int) -> None:
    """Record the full-tier batch size *sweep_name* is configured to use.

    Per sweep arm: the backend sweeps configure themselves from
    ``event_writer_batch_size`` while the prune family and the retention
    sweep carry their own sizer defaults, so the configured tier is a
    per-``sweep_name`` value, not one global setting. Emitted at the
    same call site as :func:`record_sweep_batch_size` so the two gauges
    carry the same ``sweep_name`` label set and a gauge-to-gauge
    comparison is always label-matched. The alert pair (used vs
    configured) is what makes the sweep-degraded signal track each
    sweep's own configuration: a literal threshold is blind on every
    deployment whose configured size is not the default.

    Not gated on ``_otel_enabled``: ``maintenance_health`` reads this
    cache directly as the reduced-tier threshold for each sweep, so the
    health body needs it exactly when :func:`record_sweep_batch_size`
    does, OTel export on or off.

    Rebind, never write in place, same cross-thread reader discipline as
    :func:`record_sweep_success`.
    """
    global _sweep_batch_size_configured_cache
    _sweep_batch_size_configured_cache = {
        **_sweep_batch_size_configured_cache,
        sweep_name: configured_size,
    }


def _observe_sweep_batch_size_configured(options: CallbackOptions) -> Iterable[Observation]:
    for sweep_name, size in _sweep_batch_size_configured_cache.items():
        yield Observation(size, {"sweep_name": sweep_name})


_module_observable_gauge(
    "taskq.maintenance_leader.sweep_batch_size_configured",
    description=(
        "Rows per committed batch each sweep is configured to use at the "
        "full tier; compare against "
        "taskq_maintenance_leader_sweep_batch_size to detect the reduced tier."
    ),
    unit="1",
    callbacks=[_observe_sweep_batch_size_configured],
)


def clear_sweep_health_caches() -> None:
    """Drop this process's sweep-success, cadence, and batch-size stamps.

    Called on leadership demotion (the same authority-release point that
    clears the queue-depth sampler caches): the stamps are this process's
    report of the sweeps its LEADER loops ran, and a demoted process
    exporting frozen stamps reports a degraded maintenance view forever
    after an ordinary failover, while its frozen
    ``sweep_last_success_seconds`` series fires the promotion-stalled
    alert forever even as the new leader promotes fine. Rebound to the
    empty informational state ("no sweep has completed yet") rather than
    zeroed: an empty gauge yields no data point, so the series goes stale
    and the new leader's is the one answering. If the election re-wins
    during the same demotion suspension, the sweep loops repopulate the
    caches on their next tick.
    """
    global _sweep_success_cache, _sweep_batch_size_cache
    global _sweep_success_monotonic_cache, _sweep_cadence_cache
    global _sweep_batch_size_configured_cache
    _sweep_success_cache = {}
    _sweep_success_monotonic_cache = {}
    _sweep_cadence_cache = {}
    _sweep_batch_size_cache = {}
    _sweep_batch_size_configured_cache = {}


_leader_lease_expires_in_seconds_cache: float | None = None


def record_leader_lease_expires_in_seconds(worker_id: str, remaining_ttl: float) -> None:
    """Stamp the leader lease's TTL as of this process's last elect/renew.

    The leader-side mirror of :func:`record_lock_expires_in_seconds`
    (heartbeat.py), but a gauge, not a histogram, because the contract
    that matters for the lease is FRESHNESS, not distribution: the series
    is present only on the pod that holds the lease, its value is the
    TTL the server just stamped (``leader_lease`` seconds out), and a
    series that stops moving or vanishes is a leader that stopped
    renewing, the split-brain/no-leader detector's per-pod evidence.
    Called at election win and each successful renewal in
    ``worker/leader.py``; cleared on demotion by
    :func:`clear_leader_lease_expires_in_seconds` so a demoted pod never
    keeps claiming a lease it no longer holds.
    Respects ``_otel_enabled``, no-op when False.

    Rebind, never write in place: the cache is read on the OTel reader
    thread while this runs on the event-loop thread (same discipline as
    :func:`record_sweep_success`).
    """
    if not _otel_enabled:
        return
    del worker_id  # Why: not a dimension -- see the cardinality note above.
    global _leader_lease_expires_in_seconds_cache
    _leader_lease_expires_in_seconds_cache = remaining_ttl


def _observe_leader_lease_expires_in_seconds(options: CallbackOptions) -> Iterable[Observation]:
    # Label-free, like the other single-value process gauges
    # (oldest_due_age, scheduled_count): one series per pod, and only
    # while this pod holds the lease.
    if _leader_lease_expires_in_seconds_cache is not None:
        yield Observation(_leader_lease_expires_in_seconds_cache)


_leader_lease_expires_in_seconds_gauge = _module_observable_gauge(
    "taskq.maintenance_leader.lease_expires_in_seconds",
    attr="_leader_lease_expires_in_seconds_gauge",
    description=(
        "Seconds until the leader lease expires, as stamped by this "
        "process's last successful election or renewal. Present only on "
        "the pod holding the lease; a series that goes stale or vanishes "
        "is a leader that stopped renewing."
    ),
    unit="s",
    callbacks=[_observe_leader_lease_expires_in_seconds],
)


def clear_leader_lease_expires_in_seconds() -> None:
    """Drop this process's lease-TTL stamp.

    Called on leadership demotion with the other leader-only clears: the
    stamp is this process's report of a lease IT holds, and a demoted
    process exporting a frozen one claims authority it no longer has ,
    during a failover, which is exactly when the failover bound is being
    read. Rebound to the empty state rather than zeroed: an empty gauge
    yields no data point, so the series goes stale and the new leader's
    is the only one answering.
    """
    global _leader_lease_expires_in_seconds_cache
    _leader_lease_expires_in_seconds_cache = None


def record_lock_contention(lock_name: str) -> None:
    """Count a maintenance contention event on the losing side.

    Recorded for deduplicated lost leader-lease elections (once per distinct
    observed holder in ``{schema}.maintenance_leader`` or when the lease row
    cannot be read; the courtesy advisory lock is never required or waited on)
    and for advisory-lock acquisitions lost during ``prune`` and
    ``archive_expiry`` sweeps. Cron's contention stays on its own dedicated
    counter (``taskq.cron.lock_contention``).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lock_contention.add(1, {"lock": lock_name})


_lock_contention = _module_counter(
    "taskq.leader.lock_contention",
    attr="_lock_contention",
    description=(
        "Maintenance contention events recorded by the losing side, labeled "
        "by lock name: deduplicated lost leader-lease elections (holder "
        "transitions or unreadable lease rows) and advisory-lock acquisitions "
        "lost during prune or archive-expiry sweeps."
    ),
    unit="1",
)


# ── Backlog detection ─────────────────────────────────────────────────
#
# These gauges are the backlog-stall detectors: a scheduled backlog that
# stops moving is invisible in a merged pending+scheduled count and in
# absolute depth thresholds. They are sampled unconditionally (every
# worker, not leader-gated) on purpose: a detector hosted behind the
# leadership gate emits nothing under exactly the failure (a second
# schema's lock) that mutes every leader-gated sampler.


def update_jobs_by_status_cache(data: dict[str, int]) -> None:
    """Replace the per-status job-count cache with fresh data.

    Called by the backlog sampler. Replaces the merged pending+scheduled
    queue-depth view: a growing `scheduled` count next to a flat `pending`
    count is the promotion-stall signature, which a single summed number
    cannot express.
    """
    global _jobs_by_status_cache
    _jobs_by_status_cache = dict(data)


def _observe_jobs_by_status(options: CallbackOptions) -> Iterable[Observation]:
    for status, count in _jobs_by_status_cache.items():
        yield Observation(count, {"status": status})


_jobs_by_status_cache: dict[str, int] = {}

_module_observable_gauge(
    "taskq.jobs.by_status",
    description=(
        "Jobs per live status, counted exactly and sampled by every "
        "worker; terminal statuses are not sampled."
    ),
    unit="1",
    callbacks=[_observe_jobs_by_status],
)


# ── Per-actor backlog attribution ─────────────────────────────────────
#
# No worker refuses to start because an actor's queue has no consumer: in
# a multi-worker fleet no single supervisor can know what consumes a
# queue. A misrouted actor therefore produces no refusal, no error and no
# failed job, its rows pile up pending while every probe stays green, so
# monitoring is the only place that condition can surface, and only at
# actor granularity. A queue-summed depth cannot separate "one actor on
# this queue is never consumed" from "this queue is busy", and the
# fleet-wide oldest-due-age gauge measures promotion (scheduled →
# pending), reading 0.0 for pending work nobody takes.
#
# Dimensions are exactly (actor, queue): both are bounded by the
# deployment's own registration, and nothing identity-like, job, worker
# or schedule id, may ride along, or the series that exists to be
# alerted on becomes the series that cannot be stored.


def update_actor_backlog_cache(data: dict[tuple[str, str], int]) -> None:
    """Replace the per-(actor, queue) pending-depth cache with fresh data."""
    global _actor_backlog_cache
    _actor_backlog_cache = dict(data)


def _observe_actor_backlog(options: CallbackOptions) -> Iterable[Observation]:
    for (actor, queue), depth in _actor_backlog_cache.items():
        yield Observation(depth, {"actor": actor, "queue": queue})


_actor_backlog_cache: dict[tuple[str, str], int] = {}

_module_observable_gauge(
    "taskq.jobs.actor_backlog",
    description=(
        "Pending jobs per (actor, queue). An actor whose jobs are never "
        "consumed is the series that rises without bound while its "
        "queue-mates stay flat."
    ),
    unit="1",
    callbacks=[_observe_actor_backlog],
)


def update_jobs_running_cache(data: Mapping[str, int]) -> None:
    """Replace the per-actor running-count cache with fresh data.

    Fed by the backlog sampler from one grouped read over the running
    population. Per actor, not per (actor, queue): the running row's
    queue label is not what dispatched it (re-pended rows route by the
    actor's assignment), and the capacity question is per actor ,
    which actors hold the fleet's slots while pending work waits. An
    actor with no running jobs vanishes from the series rather than
    freezing at its last count.
    """
    global _jobs_running_cache
    _jobs_running_cache = dict(data)


def _observe_jobs_running(options: CallbackOptions) -> Iterable[Observation]:
    for actor, count in _jobs_running_cache.items():
        yield Observation(count, {"actor": actor})


_jobs_running_cache: dict[str, int] = {}

_module_observable_gauge(
    "taskq.jobs.running",
    description=(
        "Running jobs per actor, sampled by every worker with taskq.jobs.by_status. "
        "Beside taskq.worker.active_jobs (per process) and "
        "taskq.jobs.oldest_pending_age_seconds, says which actors hold the "
        "fleet's slots while pending work waits. On wf this includes each live "
        "workflow run's root row, which holds no dispatch slot."
    ),
    unit="1",
    callbacks=[_observe_jobs_running],
)


def update_actor_oldest_running_age_cache(data: Mapping[str, float]) -> None:
    """Replace the per-actor oldest-running-age cache with fresh data.

    Fed by the backlog sampler from the same grouped read as
    :func:`update_jobs_running_cache`, so count and age describe one
    moment. An attempt older than the actor's normal runtime while
    ``taskq.jobs.timeouts`` stays flat is an actor with no
    ``start_to_close``: nothing will end the attempt, and no other gauge
    can show it (``running_lease_expired`` reads 0 while the heartbeat
    keeps renewing). An actor with nothing running vanishes from the
    series.
    """
    global _actor_oldest_running_age_cache
    _actor_oldest_running_age_cache = dict(data)


def _observe_actor_oldest_running_age(options: CallbackOptions) -> Iterable[Observation]:
    for actor, age in _actor_oldest_running_age_cache.items():
        yield Observation(age, {"actor": actor})


_actor_oldest_running_age_cache: dict[str, float] = {}

_module_observable_gauge(
    "taskq.jobs.oldest_running_age_seconds",
    description=(
        "Seconds since the oldest running attempt of each actor started, "
        "sampled by every worker with taskq.jobs.running. Past the actor's "
        "usual p99 with taskq.jobs.timeouts flat, it is an actor with no "
        "start_to_close."
    ),
    unit="s",
    callbacks=[_observe_actor_oldest_running_age],
)


def update_actor_oldest_pending_age_cache(data: dict[tuple[str, str], float]) -> None:
    """Replace the per-(actor, queue) oldest-pending-age cache with fresh data."""
    global _actor_oldest_pending_age_cache
    _actor_oldest_pending_age_cache = dict(data)


def _observe_actor_oldest_pending_age(options: CallbackOptions) -> Iterable[Observation]:
    for (actor, queue), age in _actor_oldest_pending_age_cache.items():
        yield Observation(age, {"actor": actor, "queue": queue})


_actor_oldest_pending_age_cache: dict[tuple[str, str], float] = {}

_module_observable_gauge(
    "taskq.jobs.oldest_pending_age_seconds",
    description=(
        "Seconds since the oldest PENDING job became eligible, per (actor, "
        "queue). Depth alone is ambiguous, a deep queue that drains is "
        "healthy throughput, but an actor nobody consumes has a pending "
        "job whose age grows with wall clock."
    ),
    unit="s",
    callbacks=[_observe_actor_oldest_pending_age],
)


def update_oldest_due_age_cache(age_seconds: float) -> None:
    """Record the age of the oldest due-but-still-scheduled job.

    0.0 when nothing is due. Monotonic growth of this gauge is the single
    best promotion-stall detector: it moves under failure regardless of
    queue depth or throughput, where absolute depth thresholds are
    environment-specific guesses.
    """
    global _oldest_due_age_seconds
    _oldest_due_age_seconds = age_seconds


def _observe_oldest_due_age(options: CallbackOptions) -> Iterable[Observation]:
    yield Observation(_oldest_due_age_seconds)


_oldest_due_age_seconds: float = 0.0

_module_observable_gauge(
    "taskq.jobs.oldest_due_age_seconds",
    description=(
        "Seconds since the oldest scheduled job became due for promotion. "
        "Grows monotonically while promotion is stalled."
    ),
    unit="s",
    callbacks=[_observe_oldest_due_age],
)


def update_scheduled_count_cache(count: int) -> None:
    """Record the current count of `scheduled`-status jobs.

    Emitted label-less (unlike `taskq.jobs.by_status`, which carries a
    `status` label for every status) specifically so it joins on identical
    label sets with `taskq.jobs.oldest_due_age_seconds`, also label-less ,
    in `TaskQScheduledBacklogGrowing`. That alert needs both "the oldest
    due job has waited a long time" and "the scheduled count is actually
    rising", not the age of a single straggling job (which climbs
    monotonically toward its own promotion regardless of how healthily
    everything behind it drains). A vector `and`/comparison between two
    `taskq_*` series with mismatched label sets is a silent no-op join ,
    valid PromQL that can never produce a result, so this gauge exists
    to keep the two operands directly comparable without a join modifier.
    """
    global _scheduled_count
    _scheduled_count = count


def _observe_scheduled_count(options: CallbackOptions) -> Iterable[Observation]:
    yield Observation(_scheduled_count)


_scheduled_count: int = 0

_module_observable_gauge(
    "taskq.jobs.scheduled_count",
    description=(
        "Count of jobs currently in `scheduled` status, sampled by the "
        "backlog detection leader. Label-less twin of "
        '`taskq.jobs.by_status{status="scheduled"}`, kept in step with it '
        "so TaskQScheduledBacklogGrowing can compare it against "
        "`taskq.jobs.oldest_due_age_seconds` (also label-less) without a "
        "PromQL join modifier."
    ),
    unit="1",
    callbacks=[_observe_scheduled_count],
)


_scheduled_horizon_seconds: float = 0.0


def update_scheduled_horizon_cache(seconds: float) -> None:
    """Record how far out the furthest scheduled job is armed.

    ``MAX(scheduled_at) - now`` over the scheduled population, sampled by
    the backlog detector's tick beside its label-less siblings. 0.0 when
    nothing is scheduled; NEGATIVE when even the furthest-armed job is
    already overdue, the promotion-stall shape where every scheduled row
    has crossed its wake time. Label-less per the twin convention
    (``taskq.jobs.scheduled_count``): it joins the other label-less
    backlog operands under vector ``and`` without a join modifier.
    """
    global _scheduled_horizon_seconds
    _scheduled_horizon_seconds = seconds


def _observe_scheduled_horizon(options: CallbackOptions) -> Iterable[Observation]:
    yield Observation(_scheduled_horizon_seconds)


_scheduled_horizon_gauge = _module_observable_gauge(
    "taskq.jobs.scheduled_horizon_seconds",
    attr="_scheduled_horizon_gauge",
    description=(
        "Seconds between now and the FURTHEST-out scheduled job's wake "
        "time (MAX(scheduled_at) - now, over status='scheduled'), sampled "
        "by every worker with taskq.jobs.by_status. The wave's depth "
        "signal: how far ahead the future-armed work reaches. 0.0 when "
        "nothing is scheduled; NEGATIVE when even the furthest job is "
        "overdue — every armed row has crossed its wake time and "
        "promotion is not keeping up. Label-less twin of "
        'taskq.jobs.by_status{status="scheduled"}, like '
        "taskq.jobs.scheduled_count, so the three backlog operands join "
        "without a PromQL join modifier."
    ),
    unit="s",
    callbacks=[_observe_scheduled_horizon],
)


_chain_barriers_armed: int | None = None
_oldest_armed_barrier_age_s: float | None = None


def update_chain_barriers_armed_cache(count: int | None, oldest_age_s: float | None) -> None:
    """Record the armed chain-barrier population and its oldest member's age.

    Both operands come from ONE statement in the backlog detector's tick, so
    the count and the age always describe the same instant. ``count`` is exact
    (an index-only ``count(*)`` over ``jobs_wf_chain_barrier_walk_idx``, which
    is partial to the armed shape), never a capped estimate: a capped backlog
    count plateaus during exactly the stall these gauges exist to expose.
    ``oldest_age_s`` is 0.0 for an empty population (no armed barrier has an
    age), matching the twin convention the other backlog operands use.

    ``None`` means the sample could not be read. Both gauges then yield no data
    point, so the series goes stale instead of exporting a healthy-looking
    zero during the incident that broke the read (the same
    empty-not-zero discipline ``taskq.jobs.cancel_pending`` follows).
    """
    global _chain_barriers_armed, _oldest_armed_barrier_age_s
    _chain_barriers_armed = count
    _oldest_armed_barrier_age_s = oldest_age_s


def _observe_chain_barriers_armed(options: CallbackOptions) -> Iterable[Observation]:
    if _chain_barriers_armed is not None:
        yield Observation(_chain_barriers_armed)


def _observe_oldest_armed_barrier_age(options: CallbackOptions) -> Iterable[Observation]:
    if _oldest_armed_barrier_age_s is not None:
        yield Observation(_oldest_armed_barrier_age_s)


_module_observable_gauge(
    "taskq.workflows.chain_barriers_armed",
    description=(
        "Chain barriers currently armed (pending, still owing their reserved "
        "dependency, still carrying the chain_barrier marker), sampled by "
        "every worker with the other backlog operands. An exact count: it "
        "rides the armed-shape partial index, never a capped estimate. Read "
        "it with taskq.workflows.oldest_armed_barrier_age_seconds and the "
        "run's own progress: a healthy streaming import keeps barriers armed "
        "for as long as it runs, with arrivals and completions tracking each "
        "other, so a high but moving count is work in flight. A count that "
        "stops falling while no new runs are being created - the oldest age "
        "climbing and no per-run progress - is the shape whose downstream "
        "work will never start."
    ),
    unit="{barrier}",
    callbacks=[_observe_chain_barriers_armed],
)

_module_observable_gauge(
    "taskq.workflows.oldest_armed_barrier_age_seconds",
    description=(
        "Age of the OLDEST armed chain barrier (now - created_at). Paired "
        "with taskq.workflows.chain_barriers_armed from the same sample, so "
        "a deep-but-moving backlog and a single stuck barrier are "
        "distinguishable: a healthy long-running streaming import also "
        "keeps this climbing while it is armed, so read it against the "
        "armed count and the run's own progress rather than as a fault on "
        "its own. A failed sample yields no data point instead of a zero."
    ),
    unit="s",
    callbacks=[_observe_oldest_armed_barrier_age],
)


_terminal_hooks_pending: dict[str, int] = {}
_oldest_unsettled_hook_age_s: float | None = None


def update_terminal_hooks_backlog_cache(
    by_status: Mapping[str, int] | None, oldest_age_s: float | None
) -> None:
    """Record the run-level terminal hooks still awaiting settlement.

    ``by_status`` is the depth per run TERMINAL verdict, and ``oldest_age_s``
    the age of the oldest unsettled run (``now - finished_at``), both from ONE
    statement in the backlog detector's tick, so depth and age always describe
    the same instant. The population is the durable backlog the isolated
    ``wf_terminal_hook_settle`` arm drains: a terminal root keeps its marker
    (and, with the retention hold-back, its row) until that arm reaches it, so
    a settlement failure, a poisoned plan, or a leaderless window grows this
    series. Success row counts on the sweep counter cannot show the state;
    this is the depth and age an operator needs to size the backlog and tell an
    idle arm from a growing one.

    ``None`` means the sample could not be read: BOTH gauges then yield no data
    point, so the series goes stale instead of exporting a healthy-looking zero
    during the incident that broke the read (the same empty-not-zero discipline
    ``taskq.workflows.chain_barriers_armed`` follows).
    """
    global _terminal_hooks_pending, _oldest_unsettled_hook_age_s
    _terminal_hooks_pending = {} if by_status is None else dict(by_status)
    _oldest_unsettled_hook_age_s = oldest_age_s


def _observe_terminal_hooks_pending(options: CallbackOptions) -> Iterable[Observation]:
    for status, depth in _terminal_hooks_pending.items():
        yield Observation(depth, {"status": status})


def _observe_oldest_unsettled_hook_age(options: CallbackOptions) -> Iterable[Observation]:
    if _oldest_unsettled_hook_age_s is not None:
        yield Observation(_oldest_unsettled_hook_age_s)


_module_observable_gauge(
    "taskq.workflows.terminal_hooks_pending",
    description=(
        "Terminal runs whose on_terminal hook has not yet written its durable "
        "outbox intent, by the run's terminal status. Each status is exact below "
        "1000 and reads 1000 at or above that cap (a lower bound), sampled "
        "through jobs_wf_on_terminal_pending_status_idx so a settlement "
        "outage cannot make every worker scan the whole backlog. The companion "
        "oldest-age gauge remains exact. A steady non-zero depth is a "
        "healthy pipeline (arrivals and settlements tracking each other); a "
        "rising depth, or a capped depth beside rising age, means the settlement "
        "arm is not keeping up - a "
        "failed read, a leaderless window, or a plan that stopped using the "
        "index - and those roots are exactly the rows retention is holding. "
        "Read it beside taskq.workflows.oldest_unsettled_hook_age_seconds, "
        "which comes from the same sample. A failed sample yields no data "
        "point instead of a zero."
    ),
    unit="1",
    callbacks=[_observe_terminal_hooks_pending],
)

_module_observable_gauge(
    "taskq.workflows.oldest_unsettled_hook_age_seconds",
    description=(
        "Age of the OLDEST terminal run whose on_terminal hook has not yet "
        "written its durable outbox intent (now - finished_at), from the same sample as "
        "taskq.workflows.terminal_hooks_pending. A healthy fleet settles at "
        "the next door or the next sweep tick, so this stays near zero; a "
        "climbing age beside a depth that never falls means the settlement "
        "path is not reaching those roots, and the hold-back that keeps "
        "their evidence alive is also keeping the table's terminal rows. "
        "A failed sample yields no data point instead of a zero."
    ),
    unit="s",
    callbacks=[_observe_oldest_unsettled_hook_age],
)


_cancel_pending_count: int | None = None


def update_cancel_pending_cache(count: int | None) -> None:
    """Record the count of non-terminal jobs with a cancel in flight.

    ``cancel_phase > 0`` over the non-terminal population, sampled by the
    leader's queue-depth loop. This is the DURABLE cancel surface a
    scrape can see: a CLI cancel writes cancel_requested_at to the row
    and exits, the issuing process's own counter dies with it, and this
    gauge is what shows the protocol still has work in flight. A value
    pinned above zero across ticks is a cancel the grace ladder is not
    finishing (read it beside taskq.jobs.cancels_actored_total, which
    says the worker saw it).

    ``None`` (the demotion clear) yields no data point: the series goes
    stale and the new leader's is the one answering, the same
    empty-not-zero discipline the leader-lease TTL gauge follows — a
    demoted process exporting 0 would be an active claim that no cancel
    is pending, silencing the gauge exactly at a failover.
    """
    global _cancel_pending_count
    _cancel_pending_count = count


def _observe_cancel_pending(options: CallbackOptions) -> Iterable[Observation]:
    if _cancel_pending_count is not None:
        yield Observation(_cancel_pending_count)


_cancel_pending_gauge = _module_observable_gauge(
    "taskq.jobs.cancel_pending",
    attr="_cancel_pending_gauge",
    description=(
        "Non-terminal jobs with a cancel in flight (cancel_phase > 0), "
        "sampled by the leader with taskq.queue.depth. The durable "
        "cancel surface: a CLI cancel writes the row and exits, so this "
        "gauge is the only scrape-visible trace the protocol owes a "
        "terminal write. Healthy drains to 0 within the cancel grace "
        "ladder plus a tick or two; a sustained non-zero reading is a "
        "cancel not finishing (read beside "
        "taskq.jobs.cancels_actored_total, the worker-side counter that "
        "says the cancel was observed). No dimensions: the fleet total "
        "is the alertable shape, the per-job truth is on the row and "
        "the admin jobs page."
    ),
    unit="1",
    callbacks=[_observe_cancel_pending],
)


_dead_letter_depth: int | None = None
_dead_letter_oldest_age_seconds: float | None = None


def update_dead_letter_cache(depth: int | None, oldest_age_seconds: float | None) -> None:
    """Record the open dead-letter queue's depth and oldest-episode age.

    Both operands come from ONE statement in the leader's queue-depth tick,
    so depth and age always describe the same instant. ``depth`` is a LOWER
    BOUND at saturation: the sampler reads at most
    ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1`` open episodes through
    ``dead_letter_entries_open_entered_idx``, so a storm of a million
    episodes still costs one tick O(cap) and the gauge reads
    ``cap + 1`` at or above that bound. ``oldest_age_seconds`` is exact and
    ``None`` when no episode is open (nothing has an age), the empty-not-fake
    convention ``taskq.jobs.cancel_pending`` follows.

    ``None`` for both operands means the sample did not happen (demotion, a
    failed DLQ read, or an earlier queue-read failure). Both gauges then yield no data point, so the
    series goes stale instead of exporting a healthy-looking zero or a frozen
    age during the incident that broke the read.
    """
    global _dead_letter_depth, _dead_letter_oldest_age_seconds
    _dead_letter_depth = depth
    _dead_letter_oldest_age_seconds = oldest_age_seconds


def _observe_dead_letter_depth(options: CallbackOptions) -> Iterable[Observation]:
    if _dead_letter_depth is not None:
        yield Observation(_dead_letter_depth)


def _observe_dead_letter_oldest_age(options: CallbackOptions) -> Iterable[Observation]:
    if _dead_letter_oldest_age_seconds is not None:
        yield Observation(_dead_letter_oldest_age_seconds)


_dead_letter_depth_gauge = _module_observable_gauge(
    "taskq.jobs.dead_letter_depth",
    attr="_dead_letter_depth_gauge",
    description=(
        "Open dead-letter episodes (state = 'open'), sampled by the leader "
        "with taskq.queue.depth. The episode's history lives on the row and "
        "its source job (jobs, then jobs_archive): this gauge is the "
        "triage backlog's depth. Bounded: the sampler reads at most "
        f"{DEAD_LETTER_DEPTH_SAMPLE_CAP + 1} open episodes through the open "
        "partial index, so the value saturates there and a value of "
        f"{DEAD_LETTER_DEPTH_SAMPLE_CAP + 1} means at least that many - the "
        "closed population is never walked. Absent on demotion, a failed "
        "DLQ read, or an earlier queue-depth read failure (never a stamped "
        "stale level); taskq.maintenance_leader.sweep_timeouts_total counts "
        'those under sweep_name="dead_letter" or "queue_depth". Read it beside '
        "taskq.jobs.dead_letter_oldest_age_seconds: depth says how much "
        "triage is waiting, age says how long the oldest wait has been "
        "running. TaskQDeadLetterDepthHigh reads this series."
    ),
    unit="1",
    callbacks=[_observe_dead_letter_depth],
)

_dead_letter_oldest_age_gauge = _module_observable_gauge(
    "taskq.jobs.dead_letter_oldest_age_seconds",
    attr="_dead_letter_oldest_age_gauge",
    description=(
        "Age of the OLDEST open dead-letter episode "
        "(statement_timestamp() - entered_at), from the same sample as "
        "taskq.jobs.dead_letter_depth. Exact, and computed on the database "
        "clock, so a skewed worker clock cannot fabricate an age. Absent - "
        "no data point at all - when no episode is open (there is no age to "
        "report, the empty-not-zero convention), on demotion, and when the "
        "queue-depth tick cannot sample it. A climbing age beside a depth "
        "that never falls is a triage gap: entries arrive and nobody works "
        "them, and the closed-episode "
        "prune only removes episodes that were worked. "
        "TaskQDeadLetterAgeHigh reads this series."
    ),
    unit="s",
    callbacks=[_observe_dead_letter_oldest_age],
)


_dead_letter_classified = _module_counter(
    "taskq.jobs.dead_letter_classified",
    attr="_dead_letter_classified",
    description=(
        "Legacy dead-letter episodes the closed-episode prune resolved to a "
        "source_in_hot_jobs verdict, by verdict: 'prune_ready' (the source "
        "row has left hot jobs, so the episode is deleted this batch) or "
        "'retained' (the source is still hot, so the episode is parked TRUE "
        "and stays out of both candidate indexes until the source leaves). "
        "Counted only after the prune's transaction commits, so a rolled-"
        "back batch never reports progress. A steady 'retained' rate beside "
        "a taskq.jobs.dead_letter_prune_backlog{state='unverified'} that "
        "never falls is a legacy estate draining at the batch bound; a "
        "'retained' rate with no falling backlog is episodes whose sources "
        "never leave hot jobs. The verdicts are the code-fixed pair "
        "'prune_ready' / 'retained'."
    ),
    unit="1",
)


def record_dead_letter_classified(verdict: Literal["retained", "prune_ready"], count: int) -> None:
    """Count legacy episodes one prune batch resolved, by verdict.

    Unconditional (not gated by ``_otel_enabled``), for the same reason as
    :func:`record_reclaimed_jobs`: classification is a maintenance-loop
    outcome that must be visible even when OTel exporters are off. Recorded
    aggregated per verdict after the prune's transaction, from the batch's
    classified row set.
    """
    try:
        _dead_letter_classified.add(count, {"verdict": verdict})
    except Exception:
        _log.warning(
            "otel-metric-record-failed", instrument_name="taskq.jobs.dead_letter_classified"
        )


# The prune-readiness backlog, sampled by the leader in the same queue-depth
# tick as the open dead-letter pair but on its own statement: 'ready' counts
# aged closed episodes the dlq_prune sweep may delete (discarded /
# source_reopened, or redriven with the source gone), 'unverified' the aged
# legacy rows whose verdict is still NULL. The open-triage pair cannot tell
# an operator the prune is falling behind — depth 0 with a growing ready
# backlog is a prune that has stopped while the queue looks worked — which
# is exactly the silence this pair closes.
_dead_letter_prune_backlog_cache: dict[str, int] = {}
_dead_letter_oldest_prune_eligible_age_seconds: float | None = None


def update_dead_letter_prune_backlog_cache(
    counts: Mapping[str, int] | None, oldest_age_seconds: float | None
) -> None:
    """Replace the closed-episode prune-backlog sample (copy-on-write, like
    the sibling gauge caches: the OTel reader thread iterates them while the
    leader writes them).

    Both operands come from ONE statement in the leader's queue-depth tick,
    so the counts and the age describe the same instant. Each count is a
    LOWER BOUND at saturation: the sampler reads at most
    ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1`` rows per state through that state's
    ``01.00.52_04`` partial index, so a deep backlog still costs one tick
    O(cap) per state and the gauge reads ``cap + 1`` at or above that bound.

    ``None`` for *counts* means the sample did not happen (dlq_prune
    disabled, demotion, a failed read, or an earlier queue-read failure):
    every state's series goes stale rather than exporting a healthy-looking
    zero, the same empty-not-zero discipline the open pair follows. A
    non-None mapping with ``oldest_age_seconds`` ``None`` is the honest
    "nothing is prune-eligible yet" state — there is no age to report.
    """
    global _dead_letter_prune_backlog_cache, _dead_letter_oldest_prune_eligible_age_seconds
    _dead_letter_prune_backlog_cache = {} if counts is None else dict(counts)
    _dead_letter_oldest_prune_eligible_age_seconds = oldest_age_seconds


def _observe_dead_letter_prune_backlog(options: CallbackOptions) -> Iterable[Observation]:
    for state, count in _dead_letter_prune_backlog_cache.items():
        yield Observation(count, {"state": state})


def _observe_dead_letter_oldest_prune_eligible_age(
    options: CallbackOptions,
) -> Iterable[Observation]:
    if _dead_letter_oldest_prune_eligible_age_seconds is not None:
        yield Observation(_dead_letter_oldest_prune_eligible_age_seconds)


_dead_letter_prune_backlog_gauge = _module_observable_gauge(
    "taskq.jobs.dead_letter_prune_backlog",
    attr="_dead_letter_prune_backlog_gauge",
    description=(
        "Aged closed dead-letter episodes the dlq_prune sweep owes a delete, "
        "by state: 'ready' (discarded / source_reopened, or redriven with the "
        "source gone from hot jobs — deletable on the next sweep tick) or "
        "'unverified' (a pre-01.00.52 row whose source_in_hot_jobs verdict is "
        "still NULL, resolved in bounded batches; a classification-only batch "
        "ends that tick's drain). Sampled by "
        "the leader with taskq.queue.depth. Bounded: each state reads at most "
        f"{DEAD_LETTER_DEPTH_SAMPLE_CAP + 1} rows through its own 01.00.52_04 "
        "partial index, so the value saturates there and a value of "
        f"{DEAD_LETTER_DEPTH_SAMPLE_CAP + 1} means at least that many. Absent "
        "when the closed-episode retention is disabled (zero means off), on "
        "demotion, or when the read fails — counted under "
        'sweep_name="dead_letter" beside the open pair. Read beside '
        "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds: a backlog "
        "that never falls beside an age that climbs is a prune that has "
        "stopped, not a queue that is worked."
    ),
    unit="1",
    callbacks=[_observe_dead_letter_prune_backlog],
)

_dead_letter_oldest_prune_eligible_age_gauge = _module_observable_gauge(
    "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds",
    attr="_dead_letter_oldest_prune_eligible_age_gauge",
    description=(
        "Age in seconds of the OLDEST episode the dlq_prune sweep owes work "
        "(statement_timestamp() - the oldest aged closed_at across both "
        "candidate states), from the same sample as "
        "taskq.jobs.dead_letter_prune_backlog. Exact and computed on the "
        "database clock. Absent - no data point - when nothing is yet "
        "prune-eligible (no age to report, the empty-not-zero convention), "
        "when the closed-episode retention is disabled, on demotion, or when "
        "the read fails. A climbing age beside a backlog that never falls is "
        "a prune sweep that is not landing."
    ),
    unit="s",
    callbacks=[_observe_dead_letter_oldest_prune_eligible_age],
)


def update_running_lease_expired_cache(count: int) -> None:
    """Record the count of running jobs whose lock lease is past.

    Fed by the backlog sampler (one statement beside jobs-by-status and
    oldest-due-age). The zombie-running shape, work claimed, lease
    expired, row still 'running', is invisible in jobs.by_status (it
    counts as a healthy running job) and in the miss counters (a dead
    worker emits nothing): this gauge is the direct count. A healthy
    fleet reads 0 (the reclaim sweep drains expired leases within a tick
    or two of expiry), so a SUSTAINED non-zero reading means reclaim is
    not draining. Rows with a cancel in flight (cancel_phase != 0) are
    carved out: the reclaim sweep deliberately waits out the cancel grace
    ladder for them, so their lease expiring mid-cancel is the protocol
    working, not a zombie: a cancel that never completes pages
    elsewhere (TaskQAbandonedJobs when its worker is alive to escalate
    through the phases, TaskQHeartbeatMisses when it died mid-cancel;
    reclaim honors the row to 'cancelled' either way). One benign cause
    reads exactly like a zombie: a caller-owned emit's long-running open
    transaction holds its source row, so the heartbeat cannot renew it and
    the reclaim sweep steps over it while the transaction is open. Once
    that page COMMITS with an expired, unrenewed lease the sweep grants the
    row one lease instead of reclaiming it
    (``taskq.jobs.caller_page_deferrals`` moves for the actor); the
    deferral is therefore evidence of a hold that already ended. Confirm
    the live-hold shape with ``pg_stat_activity`` before hunting a dead
    worker. No dimensions: the fleet total is the alertable shape, and the
    per-job truth (locked_by_worker, lock_expires_at) lives on the row and
    the admin jobs page, not on a label.
    """
    global _running_lease_expired_count
    _running_lease_expired_count = count


def _observe_running_lease_expired(options: CallbackOptions) -> Iterable[Observation]:
    yield Observation(_running_lease_expired_count)


_running_lease_expired_count: int = 0

_running_lease_expired_gauge = _module_observable_gauge(
    "taskq.jobs.running_lease_expired",
    attr="_running_lease_expired_gauge",
    description=(
        "Running jobs whose lock lease is past expiry (the zombie-running "
        "shape), with rows in a cancel phase (cancel_phase != 0) carved out "
        ", the reclaim sweep deliberately waits out the cancel grace ladder "
        "for those, so an expired lease mid-cancel is the protocol working, "
        "not a zombie; a cancel that never completes pages elsewhere "
        "(TaskQAbandonedJobs when its worker is alive to escalate, "
        "TaskQHeartbeatMisses when it died mid-cancel, reclaim honors the "
        "row to 'cancelled' either way). Healthy reads 0, the reclaim "
        "sweep drains expired leases within a tick or two, so a sustained "
        "non-zero reading means reclaim is not draining. Sampled by every "
        "worker with taskq.jobs.by_status."
    ),
    unit="1",
    callbacks=[_observe_running_lease_expired],
)


# ── The retry ladder (the haunt's live visibility) ────────────────────
#
# ``taskq.jobs.attempt_failures{retryable="true"}`` counts that a retry
# happened; nothing showed WHERE a job sat on its retry ladder. A job on
# attempt 6 of 1000 is invisible today: by_status counts it as a healthy
# pending row, the failure counter last moved five attempts ago, and a
# job creeping up a tall ladder toward its ceiling is the slow shape no
# alert operand reads. Two gauges, one grouped read, sampled by the
# backlog detector's tick (every worker, the same unconditional cadence
# as by_status):
#
# * ``taskq.jobs.retrying`` — the population: non-terminal rows with
#   attempt > 0, per actor.
# * ``taskq.jobs.retry_headroom`` — the min of max_attempts - attempt
#   over that same population, per actor: how close the actor's worst
#   live row is to its ceiling. The haunt-detection alert reads this
#   one: headroom 0 means a job is on its last attempt, and a value
#   pinned near 0 across ticks is a retry loop running out of ladder.
#
# Why the min-headroom live read and not the bounded-rung alternative
# (bucketing headroom into fixed bands and counting rows per band): the
# bands would mint one extra series per band per actor (cardinality for
# a precision the alert never reads), while the min needs the same
# single grouped aggregate over the same population the retrying count
# walks — one statement, one scan of the live (non-terminal) population,
# the exactness contract by_status's alert operands already pin. The
# live population is bounded by the fleet's outstanding work, never by
# history (terminal rows are excluded, the growth dimension the
# by-status sampler's design note names), so the read does not inherit
# the O(history) shape that removed terminal statuses from by_status.


def update_jobs_retrying_cache(data: Mapping[str, int]) -> None:
    """Replace the per-actor retrying-count cache with fresh data.

    Fed by the backlog sampler from the same grouped read as
    :func:`update_jobs_retry_headroom_cache`, so count and headroom
    describe one moment. An actor with no non-terminal row past its
    first attempt vanishes from the series rather than freezing.
    """
    global _jobs_retrying_cache
    _jobs_retrying_cache = dict(data)


def _observe_jobs_retrying(options: CallbackOptions) -> Iterable[Observation]:
    for actor, count in _jobs_retrying_cache.items():
        yield Observation(count, {"actor": actor})


_jobs_retrying_cache: dict[str, int] = {}

_jobs_retrying_gauge = _module_observable_gauge(
    "taskq.jobs.retrying",
    attr="_jobs_retrying_gauge",
    description=(
        "Non-terminal jobs (pending/scheduled/running) that are past "
        "their first attempt (attempt > 0), per actor, sampled by every "
        "worker with taskq.jobs.by_status. The retry ladder's live "
        "population: a job sitting at attempt 6 of 1000 is a healthy "
        "pending row everywhere else. Beside taskq.jobs.retry_headroom, "
        "which says how close the actor's worst row is to its ceiling."
    ),
    unit="1",
    callbacks=[_observe_jobs_retrying],
)


def update_jobs_retry_headroom_cache(data: Mapping[str, int]) -> None:
    """Replace the per-actor minimum-retry-headroom cache with fresh data.

    Fed by the backlog sampler from the same grouped read as
    :func:`update_jobs_retrying_cache` (one statement, one moment).
    """
    global _jobs_retry_headroom_cache
    _jobs_retry_headroom_cache = dict(data)


def _observe_jobs_retry_headroom(options: CallbackOptions) -> Iterable[Observation]:
    for actor, headroom in _jobs_retry_headroom_cache.items():
        yield Observation(headroom, {"actor": actor})


_jobs_retry_headroom_cache: dict[str, int] = {}

_jobs_retry_headroom_gauge = _module_observable_gauge(
    "taskq.jobs.retry_headroom",
    attr="_jobs_retry_headroom_gauge",
    description=(
        "The MINIMUM of max_attempts - attempt over an actor's live "
        "non-terminal rows with attempt > 0: how many attempts the "
        "actor's worst in-flight job has left, sampled by every worker "
        "with taskq.jobs.by_status. The haunt-detection operand: "
        "headroom 0 is a job ON its last attempt, and a value pinned "
        "near 0 across ticks is a retry loop running out of ladder. An "
        "actor with no retrying rows vanishes from the series."
    ),
    unit="1",
    callbacks=[_observe_jobs_retry_headroom],
)


_pruned_jobs = _module_counter(
    "taskq.pruned.jobs",
    attr="_pruned_jobs",
    description="Jobs removed by the prune sweep, labeled by actor and status.",
    unit="1",
)


def record_pruned_jobs(actor: str, status: str, count: int = 1) -> None:
    """Bump the pruned.jobs counter.

    Called at the prune sweep call site in leader.py.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _pruned_jobs.add(count, {"actor": actor, "status": status})


_archived_jobs = _module_counter(
    "taskq.archived.jobs",
    attr="_archived_jobs",
    description="Jobs archived (moved to jobs_archive) by the prune sweep, labeled by status.",
    unit="1",
)


def record_archived_jobs(status: str, count: int = 1) -> None:
    """Bump the archived.jobs counter.

    Called alongside record_pruned_jobs at the prune sweep call site in leader.py.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _archived_jobs.add(count, {"status": status})


_expired_archive_jobs = _module_counter(
    "taskq.expired_archive.jobs",
    attr="_expired_archive_jobs",
    description="Archive rows hard-deleted by the archive expiry sweep, labeled by status.",
    unit="1",
)


def record_expired_archive_jobs(status: str, count: int = 1) -> None:
    """Bump the expired_archive.jobs counter.

    Called at the archive expiry sweep call site in leader.py.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _expired_archive_jobs.add(count, {"status": status})


#: One process runs one worker, so this is a scalar, not a per-``worker_id``
#: map: keying it by worker id produced one Observation -- one time series --
#: per id on every scrape. See the cardinality note above.
_heartbeat_consecutive_failures_count: int = 0


def update_heartbeat_consecutive_failures(worker_id: str, count: int) -> None:
    """Update the module-level heartbeat consecutive-failures value.

    Called by the heartbeat loop after each tick so the synchronous
    gauge callback can read the latest value on scrape.
    """
    global _heartbeat_consecutive_failures_count
    del worker_id  # Why: not a dimension -- see the cardinality note above.
    _heartbeat_consecutive_failures_count = count


def _observe_heartbeat_consecutive_failures(
    options: CallbackOptions,
) -> Iterable[Observation]:
    yield Observation(_heartbeat_consecutive_failures_count)


_heartbeat_consecutive_failures_gauge = _module_observable_gauge(
    "taskq.heartbeat.consecutive_failures",
    attr="_heartbeat_consecutive_failures_gauge",
    description="Consecutive heartbeat tick failures for this worker (sample-on-scrape).",
    unit="1",
    callbacks=[_observe_heartbeat_consecutive_failures],
)


_decision_persist_failures = _module_counter(
    "taskq.decision.persist_failures",
    attr="_decision_persist_failures",
    description=(
        "Best-effort decision-record persistence failures, labeled by error_type "
        "(exception class name). A failed decision write never fails the actor."
    ),
    unit="1",
)


def record_decision_persist_failure(error_type: str) -> None:
    """Bump the decision.persist_failures counter.

    Called when the decision sink raises while persisting a record. Bounded
    cardinality: ``error_type`` is the exception class name, never the
    exception message. Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _decision_persist_failures.add(1, {"error_type": error_type})


_error_reporter_failures = _module_counter(
    "taskq.error_reporter.failures",
    attr="_error_reporter_failures",
    description=(
        "ErrorReporter.report() failures, labeled by reporter_type. "
        "A failing reporter never crashes the worker."
    ),
    unit="1",
)


def record_error_reporter_failure(reporter_type: str) -> None:
    """Bump the error_reporter.failures counter.

    Called at the error-reporter catch site when ``report()`` raises.
    ``reporter_type`` is the exception-safe class name of the reporter
    instance (bounded cardinality, one per registered implementation).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _error_reporter_failures.add(1, {"reporter_type": reporter_type})


# ── Admin SSE health ──────────────────────────────────────────────────
#
# The SSE endpoints cap concurrency and fail fast past the cap, but none of
# that reached a scrape: 55 open streams and 5 rejections were invisible in
# metrics (the cap's only trace was a client-side error). The instruments are
# recorded in the admin process (the one that serves the streams), so they are
# exported on the
# admin's own /jobs/health/metrics — a worker scrape never carries them.
#
# Cardinality: ``surface`` is the closed two-value enum {admin, progress}
# (the admin topic stream, the per-job progress stream). ``topic`` is the
# closed eight-value vocabulary below: the admin endpoint validates its
# state-feed topic before the semaphore lookup, and the other endpoint
# families pass fixed constants. No caller-supplied string reaches a label,
# so the series set is bounded at 2 surfaces x (8 topics + overflow).


type SseSurface = Literal["admin", "progress"]
"""Which SSE endpoint family a connection or rejection belongs to.

``admin`` is the admin UI's SSE endpoints (the ``/sse/{topic}`` state feed,
the flow progress stream, the workflow run stream); ``progress`` is the
per-job progress stream. A closed enum, never caller-supplied text.
"""

type SseRejectionReason = Literal["sse_cap", "listen_cap", "pool_saturated"]
"""Why an SSE connection attempt was refused: the endpoint's SSE permit
budget was full (``sse_cap``), the pool's dedicated LISTEN budget was full
(``listen_cap``), or the pool itself had no capacity to spare for a LISTEN
connection (``pool_saturated`` — which is also what a ``max_size=1`` pool
maps to: it cannot spare a dedicated LISTEN connection at all). A closed
enum, never caller-supplied text.
"""

type SseListenDegradationReason = Literal["listen_cap", "pool_saturated", "listener_stopped"]
"""Why a stream degraded to short-lived polling instead of holding a
dedicated LISTEN connection: the same two pool-side causes as the
rejection reasons minus the SSE-cap one (a full SSE cap rejects the
request outright rather than degrading it). A closed enum.
"""

_SSE_TOPICS: frozenset[str] = frozenset(
    {
        "queues",
        "jobs",
        "workers",
        "history",
        "holds",
        "progress-stream",
        "flow-progress-stream",
        "wf-run-stream",
    }
)
"""The closed topic vocabulary: every topic the four SSE endpoint families
pass their permit helpers — the admin state feed's 400-guarded values
(``web/admin/sse.py``'s ``_valid_topics``, holds included), the flow
progress stream and the workflow run stream (the admin router's other two
SSE endpoints), and the per-job progress stream's one family key. Enforced
AT the instrument — a topic string from outside the vocabulary collapses
onto the fixed ``_other_`` value, the ``_bounded_queue`` mechanism — so
the shared admission helpers' topic labels (any string by signature, one
constant per endpoint in production) can never grow the label set."""

_SSE_TOPIC_OVERFLOW: str = "_other_"


def _bounded_sse_topic(topic: str) -> str:
    """Return *topic*, or the fixed overflow label when it is outside
    the closed vocabulary. See the note above ``_SSE_TOPICS``."""
    return topic if topic in _SSE_TOPICS else _SSE_TOPIC_OVERFLOW


def _rebound_level[K](cache: dict[K, int], key: K, delta: int) -> dict[K, int]:
    """Compute the next level for *key*: rebind, never write in place.

    The OTel reader thread iterates the cache from a gauge callback while
    the recorders run on the event-loop thread (the copy-on-write
    discipline every population gauge in this module follows). A level
    that drops to zero leaves the series, not a frozen zero, and a level
    that would drop below zero clamps at zero: a double close is a caller
    bug, never a negative level.
    """
    level = cache.get(key, 0) + delta
    if level < 0:
        # A double close is a caller bug, never a negative level: clamp
        # at 0 so the gauge cannot go negative past an exit race.
        level = 0
    merged = {**cache}
    if level:
        merged[key] = level
    else:
        merged.pop(key, None)
    return merged


def _sse_cache_rebind(
    cache: dict[tuple[str, str], int], surface: str, topic: str, delta: int
) -> dict[tuple[str, str], int]:
    """Compute the next SSE-connection level for *(surface, topic)*.

    Both writers are event-loop coroutines, so the read-modify-write
    cannot interleave (see :func:`_rebound_level` for the shared
    copy-on-write and zero-clamp discipline). The topic is admitted
    through the closed vocabulary before the key is formed.
    """
    return _rebound_level(cache, (surface, _bounded_sse_topic(topic)), delta)


_sse_connections_cache: dict[tuple[str, str], int] = {}


def record_sse_connection_opened(surface: SseSurface, topic: str) -> None:
    """Record one SSE connection taking a slot (the level gauge's +1).

    Called at the acquire site after the slot is held, so the gauge and
    the semaphore budget move together; the close is recorded at the
    same site the slot is released (``record_sse_connection_closed``).
    ``topic`` is the closed vocabulary the endpoints validate before the
    slot lookup (see the section note above).
    """
    global _sse_connections_cache
    _sse_connections_cache = _sse_cache_rebind(_sse_connections_cache, surface, topic, +1)


def record_sse_connection_closed(surface: SseSurface, topic: str) -> None:
    """Record one SSE connection releasing its slot (the level gauge's -1).

    Called from the exact finally/release sites the slot's semaphore is
    released at, so the gauge can never claim a connection whose slot
    was handed back.
    """
    global _sse_connections_cache
    _sse_connections_cache = _sse_cache_rebind(_sse_connections_cache, surface, topic, -1)


def _observe_sse_connections(options: CallbackOptions) -> Iterable[Observation]:
    for (surface, topic), count in _sse_connections_cache.items():
        yield Observation(count, {"topic": topic, "surface": surface})


_sse_connections_gauge = _module_observable_gauge(
    "taskq.admin.sse.connections",
    attr="_sse_connections_gauge",
    description=(
        "SSE streams currently open, per (topic, surface). surface is the "
        "closed enum 'admin' (the admin UI's SSE endpoints) or 'progress' "
        "(the per-job progress stream); topic is the closed vocabulary the "
        "endpoints validate before the slot lookup (queues/jobs/workers/"
        "history/holds for the state feed, flow-progress-stream and "
        "wf-run-stream for the admin router's other SSE endpoints, and the "
        "one constant progress-stream family key for progress). Recorded in "
        "the process that serves the streams, so this series is exported on "
        "the admin's /jobs/health/metrics and never on a worker scrape. "
        "The progress budget belongs to each mounted router, so the progress "
        "series sums across a host's progress mounts; the applicable aggregate "
        "cap is the sum of their configured caps. "
        "A value pinned at the applicable aggregate cap with "
        "taskq.admin.sse.rejections_total rising is SSE saturation."
    ),
    unit="1",
    callbacks=[_observe_sse_connections],
)


def record_sse_rejection(
    surface: SseSurface, topic: str, *, reason: SseRejectionReason = "sse_cap"
) -> None:
    """Count one SSE connection attempt refused at a capacity boundary.

    *reason* separates the three refusal causes operators act on
    differently: ``sse_cap`` is the endpoint's SSE permit budget (shared
    process-wide by the admin families, one per mounted router for the
    progress mount; HTTP 503 with ``Retry-After`` on the admin surface,
    HTTP 429 on the progress surface), ``listen_cap`` is the pool's
    dedicated LISTEN budget, and ``pool_saturated`` is the pool itself
    having no capacity to spare for a LISTEN connection (including a
    ``max_size=1`` pool, which cannot spare one at all). Called from the
    shared ``acquire_sse_permit`` / ``acquire_pool_listen_slot`` helpers.
    Same closed label vocabulary as the connections gauge, so the two join:
    rejections rising beside connections pinned at the applicable aggregate
    cap is saturation; rejections alone with headroom under the cap
    indicates an absorbed burst on ``surface="admin"`` or a single progress
    mount, whereas with multiple progress mounts one saturated mount can
    reject while aggregate connections remain below the aggregate cap.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.admin.sse.rejections",
        description=(
            "SSE connection attempts refused at a capacity boundary, by "
            "cause. Attributes: topic, surface (the same closed enums as "
            "taskq.admin.sse.connections, so the two join), and reason — "
            "sse_cap (the endpoint's SSE permit budget: shared process-wide "
            "by the admin families, one per mounted progress router), "
            "listen_cap (the "
            "pool's dedicated LISTEN budget), or pool_saturated (no pool "
            "capacity for a LISTEN connection). The other half of the "
            "saturation signature: connections pinned at the configured "
            "cap beside a rising rejection rate."
        ),
    ).add(1, {"topic": _bounded_sse_topic(topic), "surface": surface, "reason": reason})


# ── The dedicated LISTEN occupancy gauge and its degradation counter ────
#
# The pool-side twin of the connections gauge: how many dedicated PG LISTEN
# connections the SSE streams currently hold (taskq.admin.sse.listen_
# connections, one attribute — the same closed topic vocabulary) and how
# often streams degraded to short-lived polling instead (taskq.admin.sse.
# listen_degradations, attributes topic and reason). Occupancy at the
# pool's LISTEN budget (max_size // 2) beside a rising listen_cap
# rejection rate is the LISTEN-side saturation signature; a degradation
# count with quiet rejections is a fleet quietly losing its live feeds.

_sse_listen_cache: dict[str, int] = {}


def record_sse_listen_opened(topic: str) -> None:
    """Record one dedicated LISTEN connection taken (the level gauge's +1).

    Called by ``acquire_pool_listen_slot`` after the LISTEN permit is
    held, so the gauge and the permit budget move together; the close is
    recorded at the same site the permit is released
    (``record_sse_listen_closed``).
    """
    global _sse_listen_cache
    _sse_listen_cache = _rebound_level(_sse_listen_cache, _bounded_sse_topic(topic), +1)


def record_sse_listen_closed(topic: str) -> None:
    """Record one dedicated LISTEN connection released (the level gauge's -1)."""
    global _sse_listen_cache
    _sse_listen_cache = _rebound_level(_sse_listen_cache, _bounded_sse_topic(topic), -1)


def _observe_sse_listen_connections(options: CallbackOptions) -> Iterable[Observation]:
    for topic, count in _sse_listen_cache.items():
        yield Observation(count, {"topic": topic})


_sse_listen_gauge = _module_observable_gauge(
    "taskq.admin.sse.listen_connections",
    attr="_sse_listen_gauge",
    description=(
        "Dedicated PostgreSQL LISTEN connections currently held by SSE "
        "streams, per topic (the same closed vocabulary as "
        "taskq.admin.sse.connections). The pool caps dedicated LISTEN "
        "connections at half its size, so a value pinned at max_size // 2 "
        "with taskq.admin.sse.rejections_total{reason='listen_cap'} rising "
        "is LISTEN-side saturation. Recorded in the process that serves "
        "the streams."
    ),
    unit="1",
    callbacks=[_observe_sse_listen_connections],
)


def record_sse_listen_degraded(topic: str, *, reason: SseListenDegradationReason) -> None:
    """Count one stream degrading to short-lived polling instead of holding
    a dedicated LISTEN connection.

    A degradation is not a rejection: the stream still serves, but on
    bounded pool checkouts per tick instead of a LISTEN feed — the
    operator-side signal that live updates are quietly slower, which no
    rejection or 5xx ever surfaces. *reason* is ``listen_cap`` (the pool's
    LISTEN budget was full), ``pool_saturated`` (the pool had no capacity
    to spare), or ``listener_stopped`` (a granted LISTEN listener stopped or
    exhausted its reconnect budget mid-stream and fell back to polling).
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    _lazy_counter(
        "taskq.admin.sse.listen_degradations",
        description=(
            "SSE streams that degraded to short-lived polling instead of "
            "holding a dedicated LISTEN connection, by cause. Attributes: "
            "topic (the closed vocabulary shared with taskq.admin.sse."
            "connections) and reason — listen_cap (the pool's LISTEN "
            "budget was full), pool_saturated (the pool had no capacity "
            "to spare), or listener_stopped (a granted LISTEN listener "
            "stopped mid-stream and released its lease to continue polling). "
            "The stream still serves, so no rejection is counted; this "
            "counter is the only visible trace of live updates quietly "
            "slowing down."
        ),
    ).add(1, {"topic": _bounded_sse_topic(topic), "reason": reason})


# ── The workflow deps factory lifecycle ────────────────────────────────
#
# taskq.workflows.deps_resolved / taskq.workflows.deps_torn_down: the
# worker-scoped deps factory's one instance per (app, worker, event
# loop) and its exactly-once release. The dimensions are the app's
# DECLARED WORKFLOW NAME (bounded by the code the operator ships, the
# same dimension the progress rollup carries) and the factory's
# GENERATION; worker_id is identity and deliberately NOT a dimension
# (the cardinality contract above: a per-worker series mints a time
# series per deploy and autoscale), so per-worker attribution lives on
# the workflow-deps-resolved / workflow-deps-torn-down log lines.


def record_workflow_deps_resolved(workflow: str, generation: int | str) -> None:
    """Count one workflow deps instance resolved on a worker.

    Called once per resolved instance: the first body of the app that
    declares the deps parameter mints it, and every later body (any
    workflow of the app, same worker and loop) reuses it. Attributes:
    workflow (the declared registration name) and generation (the factory
    generation that minted it, as the declaration's generation source
    reports it). Each rotated-in generation adds one resolution; repeated
    bodies of one generation reuse their instance without another increment.
    Zero while bodies execute is a resolution that never reached the seam.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    try:
        _lazy_counter(
            "taskq.workflows.deps_resolved",
            description=(
                "Workflow deps instances resolved lazily on a worker. "
                "Attributes: workflow (the declared registration name), "
                "generation (the factory generation that minted it). One "
                "per resolved instance: the per-worker proof; worker_id "
                "rides the workflow-deps-resolved log line, never a metric "
                "dimension."
            ),
        ).add(1, {"workflow": workflow, "generation": generation})
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.workflows.deps_resolved")


def record_workflow_deps_torn_down(workflow: str, generation: int | str, *, failed: bool) -> None:
    """Count one workflow deps instance torn down on a worker.

    Called by generation rotation and by the worker's shutdown teardown,
    once per resolved instance (the exactly-once release), before the
    corresponding old or shutting-down worker pools close.
    Attributes: workflow, generation, and ``outcome`` (the closed enum
    ``ok`` / ``failed``); the failing half joins the
    workflow-deps-teardown-error / -timeout log lines, which carry the
    cause and the per-worker attribution.
    Respects ``_otel_enabled``, no-op when False.
    """
    if not _otel_enabled:
        return
    try:
        _lazy_counter(
            "taskq.workflows.deps_torn_down",
            description=(
                "Workflow deps instances released by generation rotation or "
                "worker shutdown. Attributes: workflow (the declared registration "
                "name), generation, outcome (ok | failed, the closed enum). "
                "Exactly one per resolved instance; a gap against "
                "taskq.workflows.deps_resolved is a leaked instance."
            ),
        ).add(
            1,
            {
                "workflow": workflow,
                "generation": generation,
                "outcome": "failed" if failed else "ok",
            },
        )
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.workflows.deps_torn_down")


# ── The workflow progress rollup ────────────────────────────────
#
# taskq.wf_progress_nodes_total{workflow, state}: per-workflow node-state
# counts, dimensioned by the USER-DECLARED WORKFLOW REGISTRATION (the
# named-bucket precedent, docs/guides/observability.md's dimension
# doctrine) — runs of a workflow whose name is NOT registered collapse
# onto the `_other_` bucket carrying summed counts. never per-node
# labels: the cardinality doctrine (observability.md) — a per-node series
# is the series that cannot be stored, and the per-node truth is the row
# and the admin's per-run page (the rollup read by run id), never the
# fleet gauge.
#
# The maintenance leader samples it in the worker process (the PG-rollup
# reader — the same process class that samples queue depth) at its existing
# metrics tick, and that process's own TASKQ_METRICS_PORT pull listener serves
# it — the surface every leader-sampled gauge lives on. An admin-only scrape
# never carries it: the admin's /jobs/health/metrics bridge serves only what
# its own process recorded, and no admin process runs a leader.
# One grouped read (the same read the admin's status panel uses — the
# query-count pin), index-driven
# (jobs_wf_flow_nodes_idx, 01.00.26_02 — the uuid-cast expression, the
# workflow-rows-only partial `metadata ? 'flow_id'`). the alert suggestion
# ships with the gauge (a metric nobody alerts on is a decoration):
# TaskQWorkflowBlockedStuck (a run pinned `blocked` past the bound) in both
# rule files, evaluated through the promtool harness; the runbook row in
# docs/guides/runbooks.md.

_wf_progress_cache: dict[tuple[str, str], int] = {}


def update_wf_progress_cache(data: dict[tuple[str, str], int]) -> None:
    """Replace the per-(workflow, state) node-count cache with fresh data.

    Called by the maintenance leader's wf-progress sampler. The KEY is the
    (workflow, state) pair — the typed dict shape IS the cardinality
    contract: the sampler collapses every unregistered workflow onto
    `_other_` and never emits a node-dimensioned series (a node label
    cannot enter a (workflow, state)-keyed cache).
    """
    global _wf_progress_cache
    _wf_progress_cache = dict(data)


def _observe_wf_progress(options: CallbackOptions) -> Iterable[Observation]:
    for (workflow, state), count in _wf_progress_cache.items():
        yield Observation(count, {"workflow": workflow, "state": state})


_wf_progress_gauge = _module_observable_gauge(
    "taskq.wf_progress_nodes_total",
    attr="_wf_progress_gauge",
    description=(
        "Workflow node rows per declared workflow and derived node state, "
        "sampled by the maintenance leader in the worker process and served "
        "on that worker's TASKQ_METRICS_PORT listener. "
        "Unregistered workflows collapse onto the _other_ bucket (summed); "
        "never per-node labels — the per-node truth is the row and the "
        "run's admin page. The alert: TaskQWorkflowBlockedStuck (a run "
        "pinned blocked past the bound, no transition)."
    ),
    unit="1",
    callbacks=[_observe_wf_progress],
)


# ── Process-isolated sync-actor pool ──────────────────────────────────

type IsolateRecycleReason = Literal["max_tasks", "max_memory"]
"""Closed reason vocabulary for ``taskq.isolate.process_recycles_total``."""

_ISOLATE_CRASH_SIGNALS: frozenset[str] = frozenset(
    {
        "SIGKILL",
        "SIGSEGV",
        "SIGABRT",
        "SIGBUS",
        "SIGFPE",
        "SIGTERM",
        "SIGILL",
        "exit_nonzero",
        "protocol_error",
        "other",
    }
)


class _IsolatePoolSlotsSource(Protocol):
    """Structural contract for reporting isolated pool slot counts by state."""

    def slot_state_counts(self) -> Mapping[str, int]: ...


_isolate_pool_source: _IsolatePoolSlotsSource | None = None


def set_isolate_pool_source(source: _IsolatePoolSlotsSource | None) -> None:
    """Point ``taskq.isolate.pool_slots`` at the active isolated process pool."""
    global _isolate_pool_source
    _isolate_pool_source = source


def clear_isolate_pool_source(source: _IsolatePoolSlotsSource) -> None:
    """Clear ``taskq.isolate.pool_slots`` if it still points at *source*."""
    global _isolate_pool_source
    if _isolate_pool_source is source:
        _isolate_pool_source = None


def _observe_isolate_pool_slots(options: CallbackOptions) -> Iterable[Observation]:
    source = _isolate_pool_source
    if source is None:
        return
    try:
        counts = source.slot_state_counts()
    except Exception:
        return
    for state, count in counts.items():
        yield Observation(count, {"state": state})


_isolate_pool_slots_gauge = _module_observable_gauge(
    "taskq.isolate.pool_slots",
    attr="_isolate_pool_slots_gauge",
    description=(
        "Current slot counts in the isolated sync-actor process pool, "
        "labeled by low-cardinality state (idle, busy, starting, recycling, respawning)."
    ),
    unit="{slot}",
    callbacks=[_observe_isolate_pool_slots],
)

_isolate_slot_wait_seconds = _module_histogram(
    "taskq.isolate.slot_wait_seconds",
    attr="_isolate_slot_wait_seconds",
    description=(
        "Seconds a consumer waited to acquire an idle process slot from the "
        "isolated sync-actor pool."
    ),
    unit="s",
    boundaries=(
        0.0005,
        0.001,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
        10.0,
        30.0,
    ),
)

_isolate_process_recycles_total = _module_counter(
    "taskq.isolate.process_recycles_total",
    attr="_isolate_process_recycles_total",
    description=(
        "Isolated sync-actor child processes recycled after task completion, "
        "labeled by reason ('max_tasks' | 'max_memory')."
    ),
    unit="1",
)

_isolate_process_crashes_total = _module_counter(
    "taskq.isolate.process_crashes_total",
    attr="_isolate_process_crashes_total",
    description=(
        "Isolated sync-actor child process crashes or protocol violations, "
        "labeled by normalized signal/failure class."
    ),
    unit="1",
)


def record_isolate_slot_wait(elapsed_seconds: float) -> None:
    """Record how long a dispatch waited for an idle isolated worker slot."""
    if not _otel_enabled:
        return
    try:
        _isolate_slot_wait_seconds.record(max(0.0, elapsed_seconds))
    except Exception:
        _log.warning("otel-metric-record-failed", instrument_name="taskq.isolate.slot_wait_seconds")


def record_isolate_process_recycle(*, reason: IsolateRecycleReason) -> None:
    """Count one isolated child process recycle by bounded reason."""
    if not _otel_enabled:
        return
    try:
        _isolate_process_recycles_total.add(1, {"reason": reason})
    except Exception:
        _log.warning(
            "otel-metric-record-failed", instrument_name="taskq.isolate.process_recycles_total"
        )


def record_isolate_process_crash(*, signal: str) -> None:
    """Count one isolated child process crash by bounded signal/failure class."""
    if not _otel_enabled:
        return
    label = signal if signal in _ISOLATE_CRASH_SIGNALS else "other"
    try:
        _isolate_process_crashes_total.add(1, {"signal": label})
    except Exception:
        _log.warning(
            "otel-metric-record-failed", instrument_name="taskq.isolate.process_crashes_total"
        )
