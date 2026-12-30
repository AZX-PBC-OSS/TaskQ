"""Test-runner helpers for InMemoryBackend.

These functions and types are not part of the Backend protocol, they
exist solely to drive deterministic test execution (``run_until_drained``,
cancel-polling simulation, stub/actor-config registration, archive
simulation, and ``wait_for_batch``).

:class:`InMemoryBackend` keeps thin delegate methods that forward here so
the public call surface (``backend.run_until_drained()`` etc.) is
preserved without test-file changes.
"""

import asyncio
import warnings
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import structlog
from opentelemetry.trace import Span
from pydantic import BaseModel

from taskq._decisions import (
    DecisionAttemptState,
    DecisionCoordinates,
    DecisionReceipt,
    DecisionSink,
)
from taskq._decisions import record_decision as _record_decision
from taskq._json import normalize_jsonb_value, sanitize_nul_str
from taskq._reaper import reap_cancelled_child
from taskq._tags import validate_and_dedup_tags
from taskq.actor_config import UNSET, ActorConfig, Unset, actor_config_from_ref
from taskq.backend._protocol import (
    DEFAULT_QUEUE_MODE,
    ErrorInfo,
    EventRow,
    JobId,
    JobRow,
    QueueMode,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule, shared with the operator seam so the twin cannot accept a name production rejects.
)
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.batch import BatchCompletionStatus, apply_batch_terminal_outcome, decide_batch_status
from taskq.constants import MAX_QUEUE_MAX_CONCURRENT, QUEUE_CONCURRENCY_PREFIX
from taskq.context import (
    ItemOutcomes,
    JobContext,
    _for_each,  # Why: one for_each loop serves production and this stub, so the runner cannot drift from the documented contract.
)
from taskq.exceptions import PayloadValidationError, Snooze
from taskq.obs import bind_job_context, render_exception
from taskq.retry import OnCancel, OnRetryExhausted, OnSuccess, RetryClassifierHook, RetryPolicy
from taskq.testing._reads import _event_read_copy, _read_copy
from taskq.types import ArchiveExpiryResult, PruneResult
from taskq.worker._cancel_delivery import deliver_first_cancel

if TYPE_CHECKING:
    # taskq.actor stays TYPE_CHECKING here: a runtime import would pull
    # asyncpg into the driver-free testing boundary (pinned by
    # test_testing_surface_imports_without_heavy_dependencies). Runtime discrimination uses
    # isinstance(str) instead, see register_stub.
    from taskq.actor import ActorRef
    from taskq.client._enqueuer import SubJobEnqueuer
    from taskq.testing.in_memory import InMemoryBackend

__all__ = [
    "PassthroughPayload",
    "StubFn",
    "StubPayloadTypeWarning",
    "wait_for_batch",
]

logger = structlog.get_logger("taskq.testing.in_memory")

# ── Type aliases ───────────────────────────────────────────────────────

StubFn = Callable[..., object]
"""Type alias for actor stubs registered via :meth:`InMemoryBackend.register_stub`.

Intentionally broad (``Callable[..., object]``) because stubs are test-only
code where strict parameter checking is not required and the actor signature
varies.  Stubs MAY be ``async def`` or plain ``def``; ``run_until_drained``
inspects the return value with ``isinstance(result, Awaitable)`` and awaits
accordingly.
"""


# ── Helper classes ─────────────────────────────────────────────────────


class _StubContext:
    """Minimal context passed to actor stubs by ``run_until_drained``.

    The full ``JobContext`` arrives later; here, stubs receive a duck-typed
    object with the fields they read: ``job_id``, ``attempt``,
    ``snooze_count``, ``payload``, ``parent_id``, ``root_job_id``,
    ``worker_id``, ``cancel_event``, ``span``, and
    ``cancellation_requested``.  Aligned with the production
    ``taskq.context.JobContext`` shape at the duck-typed
    ``cancel_event`` / ``cancellation_requested`` level, at the
    deferral-cycle contract (``snooze_count`` carries the row's count of
    completed non-consuming deferrals at dispatch time, so an actor
    keyed off it behaves identically under the test runner and the PG
    worker), and at the trace-correlation contract (``span`` is the
    documented OTel-disabled ``None``, the in-memory runner is
    uninstrumented, so actors reading ``ctx.span`` observe exactly what
    a production worker without a tracer hands them), and at the
    documented method surface: ``check_cancelled()``,
    ``should_abort()``, ``await ctx.for_each(...)``,
    ``await ctx.progress(...)`` (recorded on
    ``progress_reports``, never published, the runner has no
    Redis/Postgres wiring), and ``await ctx.record_decision(...)``
    (persisted through the runner backend's decision sink) behave as the
    production contract documents, so actors using them are exercisable
    under the runner.

    The sub-job and logging surfaces are wired for real, not stubbed:
    ``jobs`` is a production :class:`~taskq.client._enqueuer.SubJobEnqueuer`
    bound to the runner's own backend (the same shape
    ``consume_one_job`` builds for the in-memory path), so an actor
    calling ``await ctx.jobs.enqueue(...)`` enqueues a real row the
    drain then dispatches, and ``log`` is a structlog logger bound with
    the job-scope fields (``job_id``, ``actor``, ``queue``, ``attempt``)
    the production context binds.
    """

    __slots__ = (
        "_decision_sink",
        "_decision_state",
        "attempt",
        "cancel_event",
        "claim_epoch",
        "job_id",
        "jobs",
        "log",
        "parent_id",
        "payload",
        "progress_reports",
        "root_job_id",
        "snooze_count",
        "span",
        "worker_id",
    )

    def __init__(
        self,
        job_id: JobId,
        attempt: int,
        payload: dict[str, object],
        cancel_event: asyncio.Event | None,
        snooze_count: int = 0,
        *,
        worker_id: UUID,
        parent_id: JobId | None = None,
        root_job_id: JobId | None = None,
        jobs: "SubJobEnqueuer | None" = None,
        log: structlog.stdlib.BoundLogger | None = None,
        claim_epoch: int = 0,
        decision_sink: DecisionSink | None = None,
    ) -> None:
        self.job_id = job_id
        self.attempt = attempt
        self.payload = payload
        self.cancel_event = cancel_event
        self.snooze_count = snooze_count
        self.worker_id = worker_id
        self.parent_id = parent_id
        self.root_job_id = root_job_id
        self.span: Span | None = None
        self.jobs = jobs
        self.log = log
        self.claim_epoch = claim_epoch
        self._decision_sink = decision_sink
        self._decision_state = DecisionAttemptState()
        # One record per progress() call, the harness half of the
        # documented progress contract: the report lands observably
        # (the stub or its test inspects this list), with `seq` strictly
        # monotone per call as production guarantees. The runner has no
        # Redis/Postgres wiring, so nothing is published.
        self.progress_reports: list[dict[str, object]] = []

    @property
    def cancellation_requested(self) -> bool:
        return self.cancel_event is not None and self.cancel_event.is_set()

    def check_cancelled(self) -> None:
        """Raise :class:`asyncio.CancelledError` when cancellation has
        been requested, the production contract, so stubs using the
        raising style are exercisable under the runner."""
        if self.cancellation_requested:
            raise asyncio.CancelledError

    def should_abort(self) -> bool:
        """Synchronous cancellation check for sync actors. Production
        reads the same phase-1 cancellation state through a threading
        event; the runner has one cancellation event, so both checks
        read it."""
        return self.cancellation_requested

    async def for_each[T](
        self,
        items: Iterable[T],
        # Callback result is awaited and discarded; T is preserved in ItemOutcomes[T].
        fn: Callable[[T], Awaitable[object]],
        *,
        on_error: Literal["collect", "raise"] = "collect",
        max_failures: int | None = None,
        abort_on: type[BaseException] | tuple[type[BaseException], ...] = (),
    ) -> ItemOutcomes[T]:
        """Run *fn* over *items* with per-item fault isolation.

        Delegates to the production loop, so a stub's actor body answers
        exactly as the documented
        :meth:`taskq.context.JobContext.for_each` does under the runner."""
        return await _for_each(
            items,
            fn,
            check_cancelled=self.check_cancelled,
            on_error=on_error,
            max_failures=max_failures,
            abort_on=abort_on,
        )

    async def progress(
        self,
        *,
        step: int | None = None,
        percent: float | None = None,
        detail: str | None = None,
        # jsonb boundary: arbitrary optional JSON data; the runtime requires a dict with str keys.
        data: dict[str, object] | None = None,
    ) -> None:
        """Record a progress report on the context (see the
        ``progress_reports`` attribute). Signature and ``seq``
        monotonicity mirror the production
        :meth:`taskq.context.JobContext.progress`; the runner never
        blocks on the network because it never publishes."""
        self.progress_reports.append(
            {
                "seq": len(self.progress_reports) + 1,
                "step": step,
                "percent": percent,
                "detail": detail,
                "data": data,
            }
        )

    async def record_decision(
        self,
        name: str,
        outcome: str,
        *,
        reason: str | None = None,
        alternatives: Sequence[str] | None = None,
        # jsonb/BaseModel boundary: redacted detail normalized to bounded jsonb.
        data: Mapping[str, object] | BaseModel | None = None,
        correlation_key: str | None = None,
    ) -> DecisionReceipt:
        """Record one structured decision, delegating to the shared
        production pipeline (:mod:`taskq._decisions`) against this runner's
        backend sink."""
        return await _record_decision(
            sink=self._decision_sink,
            state=self._decision_state,
            log=self.log if self.log is not None else logger,
            coordinates=DecisionCoordinates(
                job_id=JobId(self.job_id),
                attempt=self.attempt,
                claim_epoch=self.claim_epoch,
            ),
            name=name,
            outcome=outcome,
            reason=reason,
            alternatives=alternatives,
            data=data,
            correlation_key=correlation_key,
        )


class PassthroughPayload(BaseModel):
    """Permissive payload model used by the in-memory test runner.

    Tests register stubs with raw ``dict[str, object]`` payloads; the
    production consumer expects an actor-supplied :class:`pydantic.BaseModel`.
    This model bridges the gap, ``model_config = {"extra": "allow"}``
    means any field shape validates, and ``model_dump()`` round-trips
    through the same JSON adapter as a real payload model. It is the
    deliberate escape hatch: pass ``payload_type=PassthroughPayload`` to
    :meth:`InMemoryBackend.register_stub` to opt into it. When
    ``payload_type`` is omitted the runner first resolves the actor's
    declared model from a passed :class:`~taskq.actor.ActorRef`, and only
    falls back to this permissive default, with a
    :class:`StubPayloadTypeWarning`, when the actor is a bare name the
    runner cannot resolve.
    """

    model_config = {"extra": "allow"}


class StubPayloadTypeWarning(UserWarning):
    """``register_stub`` could not resolve the actor's declared payload model.

    Emitted when a stub is registered by bare actor name with no
    ``payload_type=``: the runner has no declared model to validate
    against, so ``run_until_drained`` validates payloads with
    :class:`PassthroughPayload` (``extra="allow"``), a payload the
    actor's real model would reject passes the in-memory test and fails
    only in production, where the worker validates against the declared
    model on every dispatch.

    Remedies, most faithful first: pass the :class:`~taskq.actor.ActorRef`
    itself (``register_stub(my_actor, ...)``) so the declared model is
    resolved automatically; pass ``payload_type=MyPayload`` explicitly; or
    pass ``payload_type=PassthroughPayload`` to keep the permissive
    behaviour deliberately and silence this warning.
    """


@dataclass(frozen=True, slots=True)
class _InMemoryActorConfig:
    """Minimal frozen dataclass satisfying ActorConfigLike.

    Stored alongside stub functions so ``run_until_drained`` can build
    the ``ActorConfigLike`` the classifier needs without a concrete
    ActorConfig class (which lands with the @actor decorator).
    """

    retry: RetryPolicy
    non_retryable_exceptions: tuple[type[BaseException], ...] = ()
    retry_classifier: RetryClassifierHook | None = None
    on_retry_exhausted: OnRetryExhausted | None = None
    on_retry_exhausted_timeout: float = 3.0
    on_success: OnSuccess | None = None
    on_success_timeout: float = 3.0
    on_cancel: OnCancel | None = None
    on_cancel_timeout: float = 3.0
    result_ttl: timedelta | None = None
    payload_type: type[BaseModel] = PassthroughPayload


# The execution policy a stub runs under when nothing declares one: the
# historical stub defaults. One carrier, so the registration path and the
# drain's no-config fallback cannot drift apart.
_STUB_DEFAULT_POLICY = _InMemoryActorConfig(retry=RetryPolicy(jitter=0.0))


@dataclass(frozen=True, slots=True)
class _ArchivedJobRow:
    """Wrapper around JobRow adding archive-specific columns.

    Mirrors the ``jobs_archive`` table shape: the original ``JobRow`` plus
    ``archived_at`` and ``expire_at`` columns added by the prune CTE.
    """

    row: JobRow
    archived_at: datetime
    expire_at: datetime


def _make_in_memory_enqueuer(backend: "InMemoryBackend") -> "SubJobEnqueuer":
    """The actor-body sub-job enqueuer over *backend*, autonomous by design.

    The in-memory twin has no asyncpg pool, so the enqueuer is built with
    ``worker_pool=None`` and ``allow_autonomous=True``: the autonomous arm
    writes through the backend and never checks out a pool. The fallback
    warning is disabled because autonomy is the harness's design, not a
    deployment misconfiguration.
    """
    # Why a function-level import: taskq.client pulls the wider client
    # package; keeping it out of this module's import graph preserves the
    # driver-free taskq.testing import boundary (pinned by
    # test_testing_surface_imports_without_heavy_dependencies).
    from taskq.client._enqueuer import SubJobEnqueuer

    return SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=backend,
        allow_autonomous=True,
        warn_on_autonomous_fallback=False,
        idempotency_max_bytes=backend._idempotency_max_bytes,  # pyright: ignore[reportPrivateUsage]  # Why: co-located test runner forwards the backend's configured idempotency bound to in-actor enqueues.
    )


def _build_run_actor(
    stub: StubFn,
    cancel_events: dict[JobId, asyncio.Event],
    backend: "InMemoryBackend",
) -> Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]]:
    """Return a ``run_actor`` callback for ``consume_one_job`` that wraps
    *stub* and builds a :class:`_StubContext` from the job row.

    Binding *stub* as a function parameter avoids Ruff B023 (loop-variable
    capture) because the closure captures the already-bound parameter,
    not the loop variable in ``run_until_drained``.

    The sub-job enqueuer and the bound logger are wired to the runner's
    own backend, one enqueuer per attempt (the same shape the production
    consumer builds), so an actor calling ``ctx.jobs.enqueue(...)`` or
    ``ctx.log.info(...)`` under ``run_until_drained`` exercises the real
    surfaces instead of failing with a bare ``AttributeError``.

    The stub context's lineage is the row's own, derived exactly as the
    production consumer derives it, so a stub observes the same
    ``parent_id`` / ``root_job_id`` a worker actor would.
    """
    # Why a function-level import: taskq.client pulls the wider client
    # package; keeping it out of this module's import graph preserves the
    # driver-free taskq.testing import boundary (pinned by
    # test_testing_surface_imports_without_heavy_dependencies).
    from taskq.client._enqueuer import resolve_job_lineage

    sub_job_enqueuer = _make_in_memory_enqueuer(backend)

    async def run_actor(job_row: JobRow, ctx: JobContext[BaseModel]) -> object:
        stub_ctx = _StubContext(
            job_id=job_row.id,
            attempt=job_row.attempt,
            payload=job_row.payload,
            cancel_event=cancel_events.get(job_row.id),
            snooze_count=job_row.snooze_count,
            worker_id=ctx.worker_id,
            parent_id=job_row.parent_id,
            root_job_id=resolve_job_lineage(job_row).root_job_id,
            claim_epoch=job_row.claim_epoch,
            decision_sink=backend,
            jobs=sub_job_enqueuer,
            log=bind_job_context(
                structlog.get_logger("taskq.testing.stub_context"),
                job_id=job_row.id,
                actor=job_row.actor,
                queue=job_row.queue,
                attempt=job_row.attempt,
                identity_key=None,
                trace_id="",
            ),
        )
        result = stub(job_row.payload, stub_ctx)
        if isinstance(result, Awaitable):
            from typing import cast

            result = await cast(Awaitable[object], result)
        return result

    return run_actor


# ── Clock helpers ──────────────────────────────────────────────────────


def advance_clock_to(backend: "InMemoryBackend", when: datetime) -> None:
    """Advance the internal clock to *when* (test-only; requires FakeClock).

    This is the public surface for time-travel in tests, avoiding
    direct access to the private ``_clock`` attribute and the
    ``FakeClock.move_to`` method that is not on the ``Clock`` protocol.
    Raises :class:`TypeError` if the backend's clock is not a
    :class:`FakeClock`.
    """
    from taskq.testing.clock import FakeClock

    if not isinstance(backend._clock, FakeClock):  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        raise TypeError(
            "advance_clock_to requires a FakeClock; "
            "not supported with SystemClock or other clock types"
        )
    backend._clock.move_to(when)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.


# ── Stub registration ──────────────────────────────────────────────────


def _actor_config_with_jsonb_metadata(ref: "ActorRef[Any, Any]") -> ActorConfig:
    """Project *ref* into an ``ActorConfig`` with JSONB-materialized metadata."""
    return replace(
        actor_config_from_ref(ref),
        metadata=normalize_jsonb_value(ref.metadata),
    )


def _inherit[T](explicit: T | Unset, declared: T) -> T:
    """*explicit* when the caller passed one, otherwise the declared value."""
    return declared if isinstance(explicit, Unset) else explicit


def register_stub(
    backend: "InMemoryBackend",
    actor_name: "str | ActorRef[Any, Any]",
    fn: StubFn,
    *,
    retry: RetryPolicy | None = None,
    non_retryable_exceptions: tuple[type[BaseException], ...] | Unset = UNSET,
    retry_classifier: RetryClassifierHook | Unset | None = UNSET,
    on_retry_exhausted: OnRetryExhausted | Unset | None = UNSET,
    on_retry_exhausted_timeout: float | Unset = UNSET,
    on_success: OnSuccess | Unset | None = UNSET,
    on_success_timeout: float | Unset = UNSET,
    on_cancel: OnCancel | Unset | None = UNSET,
    on_cancel_timeout: float | Unset = UNSET,
    result_ttl: timedelta | Unset | None = UNSET,
    payload_type: type[BaseModel] | None = None,
) -> None:
    """Record a stub function for *actor_name*. Re-registration overwrites
    (test ergonomics). Stubs MAY be ``async def`` or plain ``def``;
    ``run_until_drained`` inspects the return value with
    ``isinstance(result, Awaitable)`` and awaits accordingly.

    *actor_name* is the actor's registered name or its
    :class:`~taskq.actor.ActorRef`. Passing the ref is the fidelity-safe
    form: the runner then knows the actor's declared contract, inherits
    its execution policy (below), auto-resolves ``payload_type`` from it,
    and seeds any missing actor-config entry from
    :func:`~taskq.actor_config.actor_config_from_ref` with
    JSONB-materialized metadata (matching
    :meth:`InMemoryBackend.register_actor`).

    The stub receives ``(payload, ctx)`` where *ctx* is a
    :class:`_StubContext` - see its docstring for the duck-typed field
    surface (``job_id``, ``attempt``, ``worker_id``, ``span``, the
    cancellation and progress members, and more) actors read under the
    runner.

    ``payload_type`` is the Pydantic model the consumer validates the
    raw row payload against before invoking the stub, the same
    validation a production worker runs on every dispatch. Resolution
    order when omitted: the ActorRef's declared ``payload_type`` when the
    actor was passed as a ref; otherwise :class:`PassthroughPayload`
    (``extra="allow"``) with a :class:`StubPayloadTypeWarning`, because a
    bare name leaves the runner unable to see the actor's real model and
    the permissive default accepts payload shapes that model would
    reject, a green in-memory test over code a worker would refuse.
    Pass ``payload_type=PassthroughPayload`` explicitly to opt into the
    permissive behaviour deliberately, without the warning.

    The remaining arguments are the actor's execution policy, stored
    alongside the stub and read by ``run_until_drained`` when it calls
    ``decide_after_failure`` and the terminal writes. Each one inherits
    the :class:`~taskq.actor.ActorRef`'s declared value when omitted and
    can be overridden on its own: ``retry``, ``non_retryable_exceptions``
    (``()`` clears them), ``retry_classifier``, ``on_retry_exhausted``,
    ``on_retry_exhausted_timeout``, ``on_success``,
    ``on_success_timeout``, ``on_cancel``, ``on_cancel_timeout``, and
    ``result_ttl`` (``None`` suppresses the worker-side fallback). A hook
    passed as ``None`` disables it, so a test can opt out of policy the
    actor declares. A bare actor name inherits from nothing and keeps the
    historical stub defaults: ``RetryPolicy(jitter=0.0)``, no
    non-retryable exceptions, no hooks, 3-second hook timeouts, and no
    ``result_ttl`` fallback.

    An explicit ``retry`` supplies the curve scalars (``backoff``,
    ``base``, ``cap``, ``jitter``, ``time_budget``) the failure classifier
    uses; it never moves the row's ``max_attempts`` or ``retry_kind``,
    which the enqueuing call stamps and the exhaustion check reads. The
    inherited ``jitter`` is the actor's declared jitter, so pass
    ``retry=RetryPolicy(jitter=0.0, ...)`` for deterministic backoff.

    ``result_ttl`` owns only the worker-side fallback arm of the terminal
    write, the ``@actor(result_ttl=...)`` literal's role in production:
    it applies when the stored ``actor_config`` row declares no TTL, and
    never rewrites that stored row. To change the stored arm, derive a
    variant with ``my_actor.with_options(result_ttl=...)`` or pre-register
    it via :meth:`InMemoryBackend.register_actor_configs`.
    """
    # Why the Any-parameterized ref: ActorRef is invariant in its payload
    # and result type parameters, so no narrower parameterization accepts
    # every concrete ref, the same spell worker/run.py uses for its
    # registry mapping. The discriminant is isinstance(str) (not
    # isinstance(ActorRef)) so this module never imports taskq.actor at
    # runtime, that import would pull asyncpg into the driver-free testing
    # boundary.
    actor_ref: ActorRef[Any, Any] | None = None
    if isinstance(actor_name, str):
        name = actor_name
    else:
        actor_ref = actor_name
        name = actor_ref.name

    # Build any missing actor-config seed before mutating backend registries
    # so JSONB metadata rejection leaves no partial stub state behind.
    seed_config: ActorConfig | None = None
    if name not in backend._actor_configs_meta:  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        seed_config = (
            _actor_config_with_jsonb_metadata(actor_ref)
            if actor_ref is not None
            else ActorConfig(actor=name, max_concurrent=None, queue="default")
        )

    if payload_type is not None:
        # Explicit always wins, including PassthroughPayload, which is
        # then the deliberate, warning-free escape hatch.
        resolved_payload_type = payload_type
    elif actor_ref is not None:
        resolved_payload_type = actor_ref.payload_type
    else:
        resolved_payload_type = PassthroughPayload
        # stacklevel: warn → this function → the InMemoryBackend
        # delegate method → the caller whose line should be reported.
        warnings.warn(
            StubPayloadTypeWarning(
                f"register_stub({name!r}, ...) without payload_type= cannot "
                "resolve the actor's declared payload model from a bare "
                "name; falling back to PassthroughPayload, which accepts "
                "payload shapes the actor's real model would reject (a "
                "green in-memory test over code a production worker would "
                "refuse). Pass the ActorRef, register_stub(my_actor, ...) "
                ", or payload_type=MyPayload to validate against the "
                "declared model, or payload_type=PassthroughPayload to opt "
                "into the permissive default deliberately."
            ),
            stacklevel=3,
        )
        logger.warning(
            "stub-payload-type-unresolved",
            actor=name,
            fallback="PassthroughPayload",
        )

    # Everything below resolves before the first registry write, so a
    # rejected metadata value or a resolution mistake cannot leave a stub
    # registered under half a policy.
    declared: ActorRef[Any, Any] | _InMemoryActorConfig = (
        _STUB_DEFAULT_POLICY if actor_ref is None else actor_ref
    )
    resolved_config = _InMemoryActorConfig(
        # None is this argument's omitted value (it predates the UNSET
        # sentinels), and means the same thing: inherit the declaration.
        retry=declared.retry if retry is None else retry,
        non_retryable_exceptions=_inherit(
            non_retryable_exceptions, declared.non_retryable_exceptions
        ),
        retry_classifier=_inherit(retry_classifier, declared.retry_classifier),
        on_retry_exhausted=_inherit(on_retry_exhausted, declared.on_retry_exhausted),
        on_retry_exhausted_timeout=_inherit(
            on_retry_exhausted_timeout, declared.on_retry_exhausted_timeout
        ),
        on_success=_inherit(on_success, declared.on_success),
        on_success_timeout=_inherit(on_success_timeout, declared.on_success_timeout),
        on_cancel=_inherit(on_cancel, declared.on_cancel),
        on_cancel_timeout=_inherit(on_cancel_timeout, declared.on_cancel_timeout),
        result_ttl=_inherit(result_ttl, declared.result_ttl),
        payload_type=resolved_payload_type,
    )

    backend._actor_stubs[name] = fn  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
    backend._actor_configs[name] = resolved_config  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
    # Ensure the stub-registered actor can dispatch: the dispatch gate
    # requires _actor_configs_meta entries when any actor_config is
    # registered.
    if seed_config is not None:
        backend._actor_configs_meta[name] = seed_config  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.


def register_cancel_event(backend: "InMemoryBackend", job_id: JobId, event: asyncio.Event) -> None:
    """Store a per-job cancel event so ``tick_cancel_polling`` can fire it.

    ``actor_runner`` calls this before executing the actor;
    ``tick_cancel_polling`` looks up the event and calls ``event.set()``
    on first observation of ``cancel_phase == 1``.
    """
    backend._cancel_events[job_id] = event  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.


def register_actor_config(
    backend: "InMemoryBackend",
    *,
    actor: str,
    max_concurrent: int | None = None,
    max_pending: int | None = None,
    queue: str = "default",
    metadata: dict[str, object] | None = None,
    default_priority: int | None = None,
    actor_tags: Sequence[str] | None = None,
) -> None:
    """Register a single actor configuration for dispatch simulation.

    Builds an ``ActorConfig`` from keyword arguments and stores it
    in ``_actor_configs_meta``.  ``max_concurrent`` is read by dispatch;
    ``max_pending`` is read by the client-side capacity cache
    (:meth:`InMemoryBackend.get_actor_max_pending`), registering here is
    the in-memory analog of ``taskq actor-config set``. ``queue`` is the
    actor's stored routing assignment: ``InMemoryBackend`` dispatch reads
    it to route re-pended (``assignment_routed``) rows, to damp their
    queue-cap headroom, and to project ``JobRow.claimed_routing_queue``
    on claims. ``default_priority`` and ``actor_tags`` are validated by
    ``ActorConfig`` (priority domain, tag grammar, order-preserving dedup)
    and returned by :meth:`InMemoryBackend.get_actor_snapshots`.
    """
    backend._actor_configs_meta[actor] = ActorConfig(  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        actor=actor,
        max_concurrent=max_concurrent,
        max_pending=max_pending,
        queue=queue,
        metadata=metadata if metadata is not None else {},
        default_priority=default_priority,
        actor_tags=(
            validate_and_dedup_tags(actor_tags, what=f"actor {actor!r} actor_tags")
            if actor_tags is not None
            else None
        ),
    )


def register_actor_configs(backend: "InMemoryBackend", configs: Iterable[ActorConfig]) -> None:
    """Register multiple ``ActorConfig`` instances at once.

    Equivalence tests use this to mirror PG ``actor_config``
    pre-population without isinstance-branching.
    """
    for cfg in configs:
        backend._actor_configs_meta[cfg.actor] = cfg  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.


def set_queue_mode(backend: "InMemoryBackend", queue_name: str, mode: QueueMode) -> None:
    """Set the dispatch mode for a queue (test-only).

    ``strict_fifo`` (the default) dispatches by priority then
    scheduled_at. ``round_robin`` interleaves fairness_key cohorts
    per actor within the dispatch window.

    Raises :class:`ValueError` when the queue carries a per-partition cap and
    the requested mode is ``strict_fifo``, matching the PostgreSQL operator
    seam: a partition budget only binds under round-robin dispatch, so the cap
    must be cleared first. The cap is never cleared on the caller's behalf.
    """
    if mode == "strict_fifo" and backend._max_concurrent_per_key.get(queue_name) is not None:  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; the per-partition caps are this backend's own store.
        raise ValueError(
            f"queue {queue_name!r} has a max_concurrent_per_key cap set, so it cannot "
            "switch to mode 'strict_fifo' while the cap stands; clear the cap "
            "first (set_queue_max_concurrent_per_key(..., None)) and then set "
            "the mode"
        )
    backend._queues[queue_name] = mode  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
    backend._configured_queues.add(queue_name)  # pyright: ignore[reportPrivateUsage]  # Why: a mode write creates the `queues` row the summary reports.


def set_queue_paused(backend: "InMemoryBackend", queue_name: str, paused: bool) -> None:
    """Pause or resume a queue (test-only): the twin of ``queues.paused_at``.

    Validates the name through the same rule the PostgreSQL operator seam
    applies, so the twin cannot be driven into a state production could not
    reach (a ``:`` name is a reservation-namespace collision there).

    A resume wakes the subscribers that serve the queue, mirroring the
    queue-control notification's wake half on PostgreSQL: a dispatch loop
    parked on its idle wait has no other reason to look at the queue until
    its next scheduled poll.
    """
    _validate_queue_name(queue_name)
    backend._configured_queues.add(queue_name)  # pyright: ignore[reportPrivateUsage]  # Why: a pause write upserts the `queues` row, and a resume leaves it in place.
    if paused:
        backend._paused_queues.add(queue_name)  # pyright: ignore[reportPrivateUsage]  # Why: same co-located access pattern as set_queue_mode above.
    else:
        backend._paused_queues.discard(queue_name)  # pyright: ignore[reportPrivateUsage]  # Why: same co-located access pattern as set_queue_mode above.
        for event, queues in backend._wake_queues.items():  # pyright: ignore[reportPrivateUsage]  # Why: same co-located access pattern; the queue-scoped wake registry.
            if queues is None or queue_name in queues:
                notify_queue = getattr(event, "notify_queue", None)
                if callable(notify_queue):
                    notify_queue(queue_name)
                else:
                    event.set()


def set_queue_retiring(backend: "InMemoryBackend", queue_name: str, retiring: bool) -> None:
    """Mark a queue retiring or clear its retirement (test-only).

    The twin of ``queues.retiring_at`` and the operator
    ``set_queue_retiring`` seam: validates the queue name through the same
    rule PostgreSQL applies, records the queue as configured, and preserves
    the first retiring instant across repeated retirement writes exactly as
    the UPSERT does.
    """
    _validate_queue_name(queue_name)
    backend._configured_queues.add(queue_name)  # pyright: ignore[reportPrivateUsage]  # Why: a retirement write upserts the `queues` row and unretiring leaves it in place.
    if retiring:
        if queue_name not in backend._retiring_queues:  # pyright: ignore[reportPrivateUsage]  # Why: co-located access pattern matching set_queue_paused above.
            backend._retiring_queues[queue_name] = backend._clock.now()  # pyright: ignore[reportPrivateUsage]  # Why: co-located access pattern; the twin's clock mirrors clock_timestamp().
    else:
        backend._retiring_queues.pop(queue_name, None)  # pyright: ignore[reportPrivateUsage]  # Why: co-located access pattern matching set_queue_paused above.


def set_queue_max_concurrent(
    backend: "InMemoryBackend", queue_name: str, max_concurrent: int | None
) -> None:
    """Set (or clear, with ``None``) a queue's concurrency cap (test-only).

    The twin of ``taskq.backend._dispatch.set_queue_max_concurrent``: enforces
    the same queue-name and domain rules, records the configured queue, and
    reconciles the queue's ``_SlotTable`` bucket so admission and
    ``queue_summary`` share one source of truth.
    """
    _validate_queue_name(queue_name)
    if isinstance(max_concurrent, bool) or (
        max_concurrent is not None and not 1 <= max_concurrent <= MAX_QUEUE_MAX_CONCURRENT
    ):
        raise ValueError(
            f"max_concurrent must be between 1 and {MAX_QUEUE_MAX_CONCURRENT} or None, "
            f"got {max_concurrent!r}"
        )
    desired_slots = 0 if max_concurrent is None else max_concurrent
    backend.slot_table.sync_slots(
        f"{QUEUE_CONCURRENCY_PREFIX}{queue_name}",
        desired_slots,
        backend._clock.now(),  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; reconciles held leases against the twin's injected clock.
    )
    backend._configured_queues.add(queue_name)  # pyright: ignore[reportPrivateUsage]  # Why: a cap write upserts the `queues` row, and clearing it leaves the row in place.


def set_queue_max_concurrent_per_key(
    backend: "InMemoryBackend", queue_name: str, max_concurrent_per_key: int | None
) -> None:
    """Set (or clear, with ``None``) a queue's per-partition cap (test-only).

    The twin of ``taskq.worker.queue_ops.set_queue_max_concurrent_per_key``:
    applies the same queue-name and cap-domain rules, requires an existing
    ``round_robin`` queue row for a non-``None`` cap (an absent queue runs
    strict FIFO, where fairness keys are inert), and stores the cap where
    admission reads it. Clearing on a queue with no row is an idempotent no-op
    that stores nothing, exactly as the PostgreSQL seam creates no row for it.

    A per-partition cap owns no slot bucket: the queue's ``max_concurrent``
    bucket is a different budget, and partition buckets are materialised lazily,
    not by this write.
    """
    _validate_queue_name(queue_name)
    if isinstance(max_concurrent_per_key, bool) or (
        max_concurrent_per_key is not None
        and not 1 <= max_concurrent_per_key <= MAX_QUEUE_MAX_CONCURRENT
    ):
        raise ValueError(
            "max_concurrent_per_key must be between 1 and "
            f"{MAX_QUEUE_MAX_CONCURRENT} or None, got {max_concurrent_per_key!r}"
        )
    has_row = queue_name in backend._configured_queues  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; the configured-queue set mirrors the `queues` table rows.
    mode = backend._queues.get(queue_name, DEFAULT_QUEUE_MODE)  # pyright: ignore[reportPrivateUsage]  # Why: same co-located access pattern; the mode map mirrors `queues.mode`.
    if max_concurrent_per_key is None:
        if has_row:
            backend._max_concurrent_per_key.pop(queue_name, None)  # pyright: ignore[reportPrivateUsage]  # Why: same co-located access pattern; the cap map mirrors `queues.max_concurrent_per_key`.
        return
    if not has_row or mode != "round_robin":
        raise ValueError(
            f"queue {queue_name!r} must already have a queues row in mode 'round_robin' "
            "before a per-partition cap can be set; an absent queue defaults to "
            "'strict_fifo', where a partition budget would never bind. Set the "
            f"mode first (set_queue_mode({queue_name!r}, 'round_robin'))"
        )
    backend._max_concurrent_per_key[queue_name] = max_concurrent_per_key  # pyright: ignore[reportPrivateUsage]  # Why: same co-located access pattern; the cap map mirrors `queues.max_concurrent_per_key`.


# ── Event and archive accessors ────────────────────────────────────────


async def get_events(backend: "InMemoryBackend", job_id: JobId) -> list[EventRow]:
    """Return events for *job_id* (test-only accessor).

    Isolated copies, like every other read seam, a mutated read result
    must never reach ``_events`` storage.
    """
    return [_event_read_copy(e) for e in backend._events if e.job_id == job_id]  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.


def archive_terminal_jobs(
    backend: "InMemoryBackend",
    retention: timedelta,
    archive_retention: timedelta,
    *,
    statuses: frozenset[str] | None = None,
) -> PruneResult:
    """Move terminal jobs older than *retention* to the archive.

    Simulates the PG archive-move CTE for unit tests.  Identifies
    terminal jobs where ``finished_at < clock.now() - retention``.
    For each qualifying job: copies to ``_archive`` with
    ``archived_at = clock.now()`` and ``expire_at = clock.now() +
    archive_retention``; copies ``_attempts`` entries to
    ``_archive_attempts``; removes from ``_jobs`` and ``_attempts``.
    The archived jobs' ``_events`` rows are dropped: production's
    ``job_events.job_id`` foreign key is ``ON DELETE CASCADE``, so the
    prune's ``DELETE FROM jobs`` removes them in the same statement
    (there is no ``job_events_archive``), and a ``get_events`` for an
    archived id answers empty on both backends.

    When *statuses* is provided, only jobs in those terminal statuses
    are considered, allowing the caller to simulate per-status
    retention by making separate calls per status group (matching
    the PG ``prune_terminal_jobs`` per-status CTE pattern).

    not on the Backend Protocol, the leader calls this as a
    concrete method.
    """
    now = backend._clock.now()  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
    cutoff = now - retention
    by_actor: dict[str, int] = {}
    by_status: dict[str, int] = {}
    cutoffs: dict[str, datetime] = {}
    archived_count = 0

    to_archive: list[JobId] = []
    for job_id, row in list(backend._jobs.items()):  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if row.status not in TERMINAL_STATUSES:
            continue
        if statuses is not None and row.status not in statuses:
            continue
        if row.finished_at is not None and row.finished_at < cutoff:
            to_archive.append(job_id)

    for job_id in to_archive:
        row = backend._jobs.pop(job_id)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        attempts = backend._attempts.pop(job_id, [])  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        backend._archive[job_id] = _ArchivedJobRow(  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            row=row,
            archived_at=now,
            expire_at=now + archive_retention,
        )
        if attempts:
            backend._archive_attempts[job_id] = attempts  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if row.idempotency_key is not None:
            # The archive mirror of the PG prune's archive-move DELETE: the
            # live row is gone, so the pair is gone from the live unique
            # index and the key is free again (the documented horizon,
            # "dedupes until pruned"). The twin's index must drop the entry
            # with the row, the same guard _withdraw_inserted's rollback pop
            # applies: only when the entry still points at this row. A
            # single enqueue reusing the pair between the pop candidates and
            # here has rewritten the index to its row (PG: the new row holds
            # the pair, the archive never touched it), and its dedup must
            # survive. Without the pop a phantom entry pins the pair forever
            # in the bulk tiers: enqueue_batch_fast refuses the freed key
            # with a DuplicateIdempotencyKeyError Postgres' COPY never
            # raises, and _batch_cap_refusals discounts a real item against
            # a row that does not exist, over-admitting past max_pending.
            pair = (row.idempotency_scope, row.idempotency_key)
            if backend._idempotency_index.get(pair) == job_id:  # pyright: ignore[reportAttributeAccessIssue, reportPrivateUsage]
                backend._idempotency_index.pop(pair)  # pyright: ignore[reportAttributeAccessIssue, reportPrivateUsage]
        by_actor[row.actor] = by_actor.get(row.actor, 0) + 1
        by_status[row.status] = by_status.get(row.status, 0) + 1
        archived_count += 1

    # Production cascades the archived jobs' job_events away with the
    # prune's DELETE FROM jobs (job_events.job_id REFERENCES jobs ON
    # DELETE CASCADE, and no events archive exists): the narration does
    # not outlive the table it narrates. Keeping them would make the
    # twin's get_events answer for an archived id while PG answers empty.
    if to_archive:
        archived_ids = set(to_archive)
        # The watermark arm of the PG prune's event_watermark CTE: the
        # cascade deletes events a trailing-watermark consumer may not
        # have been delivered, so the highest deleted id becomes the
        # bound the consumer's cursor is tested against (migration
        # 01.00.20_02, EventRetentionGapError). greatest semantics: a
        # never-backwards bound.
        max_deleted_event_id = max(
            (e.event_id for e in backend._events if e.job_id in archived_ids),
            default=0,
        )
        if max_deleted_event_id > 0:
            if max_deleted_event_id > backend._events_pruned_through:  # pyright: ignore[reportPrivateUsage]
                backend._events_pruned_through = max_deleted_event_id  # pyright: ignore[reportPrivateUsage]
            backend._events_pruned_through_at = now  # pyright: ignore[reportPrivateUsage]
        backend._events = [  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            e
            for e in backend._events
            if e.job_id not in archived_ids  # pyright: ignore[reportPrivateUsage]
        ]

    for status in by_status:
        cutoffs[status] = cutoff

    return PruneResult(
        total_deleted=archived_count,
        archived=archived_count,
        by_actor=by_actor,
        by_status=by_status,
        cutoffs=cutoffs,
        duration_ms=0,
    )


def expire_archived_jobs(backend: "InMemoryBackend") -> ArchiveExpiryResult:
    """Hard-delete archived rows where ``expire_at < clock.now()``.

    Simulates the PG archive expiry CTE for unit tests.  Removes
    expired rows from ``_archive`` and their corresponding entries
    from ``_archive_attempts``.

    not on the Backend Protocol, the leader calls this as a
    concrete method.
    """
    now = backend._clock.now()  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
    by_status: dict[str, int] = {}
    total = 0

    to_delete: list[JobId] = []
    for job_id, archived in list(backend._archive.items()):  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if archived.expire_at < now:
            to_delete.append(job_id)

    for job_id in to_delete:
        archived = backend._archive.pop(job_id)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        backend._archive_attempts.pop(job_id, None)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        by_status[archived.row.status] = by_status.get(archived.row.status, 0) + 1
        total += 1

    return ArchiveExpiryResult(
        total_deleted=total,
        by_status=by_status,
        expire_before=now,
        duration_ms=0,
    )


async def get_archived(backend: "InMemoryBackend", job_id: JobId) -> _ArchivedJobRow | None:
    """Return the archived job row for *job_id*, or ``None``.

    Supports the admin UI fallback pattern: a job absent from
    ``_jobs`` but present in ``_archive`` is retrievable. The returned
    wrapper carries an isolated copy of the row (every read seam
    severs aliasing), so mutating it cannot corrupt the archive.
    """
    archived = backend._archive.get(job_id)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
    if archived is None:
        return None
    return _ArchivedJobRow(
        row=_read_copy(archived.row),
        archived_at=archived.archived_at,
        expire_at=archived.expire_at,
    )


# ── Cancel polling simulation ──────────────────────────────────────────


async def tick_cancel_polling(backend: "InMemoryBackend") -> None:
    """Simulate the heartbeat's cancel-poll-and-escalate step.

    Iterates jobs where ``cancel_requested_at IS not NULL and
    status == "running"``.  On first observation of ``cancel_phase == 1``,
    records ``_cancel_observed_at[job_id] = clock.now()`` and fires the
    per-job cancel event (registered via ``register_cancel_event``).
    Subsequent calls escalate ``cancel_phase = 2`` if the cancellation
    grace period has elapsed, or mark ``abandoned`` if the cleanup
    grace period has also elapsed, and, when the abandoned job's
    attempt is executing under ``run_until_drained``, cancel that
    attempt's task: the runner's mirror of production phase 2's hard
    cancel of a non-cooperative attempt.

    MUST not sleep or yield to the event loop.
    """
    now = backend._clock.now()  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
    for job_id, row in list(backend._jobs.items()):  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if row.cancel_requested_at is None or row.status != "running":
            continue

        if row.cancel_phase == 1 and job_id not in backend._cancel_observed_at:  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            # First observation: record time and fire cancel event
            backend._cancel_observed_at[job_id] = now  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            cancel_event = backend._cancel_events.get(job_id)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            if cancel_event is not None:
                cancel_event.set()
            logger.debug(
                "cancel_observed",
                kind="state_change",
                from_state="running",
                to_state="running",
                job_id=str(job_id),
                cancel_phase=1,
            )

        elif (
            row.cancel_phase == 1
            and job_id in backend._cancel_observed_at  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            and now - backend._cancel_observed_at[job_id] > backend._cancellation_grace  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        ):
            # Escalate to phase 2, delegate to write_cancel_escalation
            # so the EventRow is written.
            await backend.write_cancel_escalation(job_id, backend.worker_id, 2)

        elif (
            row.cancel_phase == 2
            and job_id in backend._cancel_observed_at  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            and now - backend._cancel_observed_at[job_id]  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            > backend._cancellation_grace + backend._cleanup_grace  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        ):
            # Mark abandoned via the public method so attempt/event rows
            # are written.  mark_abandoned's own
            # cancel_phase==2 guard is satisfied by the condition above.
            abandoned = await backend.mark_abandoned(job_id)
            # Production phase 2 terminates a non-cooperative attempt by
            # delivering the shared first-delivery cancel once the graces
            # elapse (cancel.py's deliver_first_cancel); the cooperative event
            # alone cannot reach an attempt that never reads it, and the
            # runner awaits attempts inline, so without this cancel the
            # drain parks forever beside a row that already says
            # abandoned.  The row is terminal before the cancel: the
            # attempt's mark_cancelled path then no-ops against the
            # abandoned row instead of racing a second terminal write,
            # and the drain task's own cancellation propagates through
            # run_until_drained's caller-cancel arm (Task.cancelling()).
            if abandoned:
                inflight = backend._inflight_attempt  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
                if inflight is not None and inflight[0] == job_id:
                    deliver_first_cancel(inflight[1])

    # Cleanup: remove cancel-tracking state for terminal jobs to prevent
    # unbounded growth of _cancel_events and _cancel_observed_at.
    for job_id in list(backend._cancel_observed_at):  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        row = backend._jobs.get(job_id)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if row is not None and row.status in TERMINAL_STATUSES:
            del backend._cancel_observed_at[job_id]  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            backend._cancel_events.pop(job_id, None)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.


# ── Run until drained ──────────────────────────────────────────────────


def _earliest_scheduled_at(backend: "InMemoryBackend") -> datetime | None:
    """Return the earliest ``scheduled_at`` among scheduled jobs, or
    ``None`` if no scheduled jobs exist.
    """
    scheduled_times = [
        r.scheduled_at
        for r in backend._jobs.values()  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if r.status == "scheduled"
    ]
    return min(scheduled_times) if scheduled_times else None


def _undrainable_jobs(backend: "InMemoryBackend") -> dict[str, list[JobRow]]:
    """Non-terminal jobs whose actor has no registered dispatch capacity.

    Dispatch candidates come FROM the ``_actor_configs_meta`` registry
    (``_dispatch._dispatch_batch``: zero registered actors means zero
    capacity rows means zero candidates), so an actor with no entry can
    never be claimed, the strictly-worse silent twin of the
    dispatched-but-stubless case ``run_until_drained`` already raises on.

    A registered-but-denied job (a saturated rate limit or reservation)
    is never returned here: its denial required a dispatch attempt, and a
    dispatch attempt requires the registry entry, so this predicate
    cannot false-positive on the denial-starvation guard's jobs.
    """
    stranded: dict[str, list[JobRow]] = {}
    for row in backend._jobs.values():  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if row.status in TERMINAL_STATUSES:
            continue
        if row.actor not in backend._actor_configs_meta:  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            stranded.setdefault(row.actor, []).append(row)
    return stranded


def _raise_for_undrainable_work(backend: "InMemoryBackend") -> None:
    """Fail the drain loudly when remaining work can never be dispatched.

    Called at every ``run_until_drained`` exit point: "nothing scheduled"
    (or "every scheduled job starved", or "real clock, cannot advance")
    reads as *drained* only when nothing left behind is undispatchable.
    Otherwise a job whose actor was never registered sits ``pending``
    forever while the drain reports success, and a caller in
    ``handle.wait()`` polls it without a deadline, unable to tell "will
    never run" apart from "ran to completion".
    """
    stranded = _undrainable_jobs(backend)
    if not stranded:
        return
    detail = "; ".join(
        f"{actor}: {len(rows)} job(s) ({', '.join(sorted({r.status for r in rows}))})"
        for actor, rows in sorted(stranded.items())
    )
    # Same "no stub registered for actor" contract as the
    # dispatched-but-stubless raise below, so both missing-registration
    # failures match one pattern.
    raise RuntimeError(
        f"no stub registered for actor: {', '.join(sorted(stranded))}, "
        f"run_until_drained cannot end drained with work nothing can "
        f"dispatch ({detail}). Register the actor with register_stub() or "
        f"register_actor_config() before draining; without a registry "
        f"entry dispatch grants the actor zero capacity and these jobs "
        f"can never run."
    )


def _every_scheduled_job_starved(backend: "InMemoryBackend", starved: "set[JobId]") -> bool:
    """True when every scheduled job was denied again at or after the
    reschedule point its own previous denial set.

    A first denial only proves "no capacity right now", the reschedule
    point it produces is the limiter's own Retry-After promise, and a
    limiter that refills by then must get its chance: the drain advances
    the clock to that point and re-claims. A job denied again at or after
    the point has exhausted the promise, admission only ever answers
    "no" for it, so advancing the clock further cannot drain it. This
    separates "waiting for the clock", which draining should advance
    through, from "waiting for capacity this test never grants", which
    it cannot.
    """
    scheduled = [
        r
        for r in backend._jobs.values()  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
        if r.status == "scheduled"
    ]
    return bool(scheduled) and all(r.id in starved for r in scheduled)


async def _cancel_polling_loop(backend: "InMemoryBackend") -> None:
    """Tick cancel polling until cancelled, for drains that opt in.

    Runs as a concurrent task beside the drain: the drain awaits each
    attempt inline, so ticks between iterations alone can never observe a
    cancel request raised against the attempt in flight (only a tick
    running WHILE the attempt executes can fire its cooperative cancel
    event or escalate the phases). The cadence is coarse real time and
    only affects when ticks happen; the escalation timing itself is
    arbitrated by the backend's clock, which the test advances.
    """
    while True:
        await tick_cancel_polling(backend)
        await asyncio.sleep(0.01)


async def run_until_drained(backend: "InMemoryBackend", *, cancel_polling: bool = False) -> None:
    """Execute the dispatch-then-execute loop until drained.

    The loop:
    1. Promotes scheduled→pending.
    2. Dispatches the next highest-priority job (via ``dispatch_batch``
       with ``limit=1``).
    3. If no job dispatchable: checks termination conditions.  If a
       future-scheduled job exists, advances the FakeClock and
       continues; otherwise returns.
    4. Delegates per-job execution to ``consume_one_job``,
       which handles ``Snooze``, ``RetryAfter``,
       ``ReservationUnavailable``, generic exceptions, cancellation,
       and success.
    5. Terminates when: no pending, no running, no scheduled-due jobs ,
       or when every remaining scheduled job is starved (denied again at
       or after the reschedule point its own previous denial set; see the
       ``starved`` bookkeeping below). Termination is checked for
       undispatchable work first: a non-terminal job whose actor has no
       registered stub/config can never be claimed (dispatch candidates
       come from the actor registry), so ending "drained" beside one
       would report success over a job that will never run, the loop
       raises ``RuntimeError`` instead, the same contract as a
       dispatched job with no stub.

    Clock advancement: if the backend's clock is a ``FakeClock`` with
    ``move_to``, the loop advances to the earliest ``scheduled_at`` when
    nothing is dispatchable but future-scheduled jobs exist.  If the
    clock lacks ``move_to`` (production code), the loop returns instead.
    This branch is documented because ``run_until_drained`` is a
    test-only method that should not be called with a real clock.

    Dispatch uses ``dispatch_batch(self.worker_id, queues, limit=1,
    lock_lease=timedelta(seconds=60))`` where *queues* is the set of every
    row's effective routing target (durable override first, then the
    actor's stored assignment, falling back to the placement label), so
    work pinned to a queue no raw placement label names still dispatches.
    This mirrors the single-worker model.

    ``cancel_polling``: opt-in. When set, the drain drives
    ``tick_cancel_polling`` itself, both between iterations and, while an
    attempt is in flight, from a concurrent ticker task; a test can then
    cancel a mid-drain job (``write_cancel_request`` from the test task
    or from another stub) and watch it end ``cancelled`` without calling
    the tick manually. Default off keeps the historical behaviour: the
    drain never ticks, and tests drive cancellation entirely by hand.
    """
    from taskq.worker._consumer import consume_one_job

    # An admission denial reschedules the job indefinitely, that is the
    # 429 contract, and nothing about the job's own state ever ends the
    # loop. The drain would then spin forever against a limiter that is
    # saturated for the whole test, advancing the FakeClock one deferral
    # at a time. Draining means "run what can run", so a job that only
    # ever gets denied is drained as far as it can go, but a single
    # denial cannot prove that: the reschedule point the denial sets is
    # the limiter's own Retry-After promise, and a limiter that refills
    # by then must get its chance. The drain therefore trusts the promise
    # once per job (advance to the point, re-claim) and counts a job as
    # starved only when it is denied again at or after that point; once
    # every remaining scheduled job is starved, no clock advance can be
    # proven to help, and the drain stops.
    denied_reschedule: dict[JobId, datetime] = {}
    starved: set[JobId] = set()

    # The concurrent ticker is what makes a mid-drain cancellation
    # reachable at all: the drain awaits each attempt inline, so a tick
    # squeezed between iterations never runs while an attempt is in
    # flight, and only a tick running beside the attempt can observe a
    # cancel request (fire the cooperative event, escalate the phases).
    # The cadence is coarse real time; escalation timing is arbitrated
    # by the backend's own clock (FakeClock advances from the test).
    poller: asyncio.Task[None] | None = None
    if cancel_polling:
        poller = asyncio.create_task(_cancel_polling_loop(backend))
    try:
        while True:
            if cancel_polling:
                # Between-iteration tick: covers rows left running by a
                # previous attempt, deterministically, without waiting
                # for the ticker's next wake.
                await tick_cancel_polling(backend)

            # Step 1: promote scheduled→pending (the backend's own clock is
            # the arbiter, no caller-supplied now).
            await backend.scheduled_to_pending()

            # Step 2: dispatch one job. The offered set is every row's
            # EFFECTIVE routing target (override first, then the actor's
            # stored assignment), never the raw placement labels: a
            # retargeted override or a re-pended row following a moved
            # actor dispatches from a queue no raw label names, and the
            # drain must offer dispatch the queues work actually routes to.
            queues = sorted(
                {
                    effective_routing_queue(
                        row.queue,
                        row.queue_override,
                        assignment_routed=row.assignment_routed,
                        actor_queue=(
                            cfg.queue
                            if (cfg := backend._actor_configs_meta.get(row.actor)) is not None
                            else None
                        ),
                    )
                    for row in backend._jobs.values()  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
                }
            )
            dispatched = await backend.dispatch_batch(
                backend.worker_id,
                queues,
                limit=1,
                lock_lease=timedelta(seconds=60),
            )

            if not dispatched:
                # Step 3: check termination / clock-advance conditions.
                next_at = _earliest_scheduled_at(backend)
                if next_at is None:
                    # No scheduled jobs at all, fully drained, unless what
                    # remains can never be dispatched (never-registered actor).
                    _raise_for_undrainable_work(backend)
                    return
                if _every_scheduled_job_starved(backend, starved):
                    _raise_for_undrainable_work(backend)
                    return

                # Advance clock if FakeClock, else return.
                move_to = getattr(backend._clock, "move_to", None)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
                if callable(move_to):
                    move_to(next_at)
                    continue
                else:
                    # Production code wouldn't call run_until_drained
                    _raise_for_undrainable_work(backend)
                    return

            # Step 4: delegate per-job execution to consume_one_job
            job = dispatched[0]
            stub = backend._actor_stubs.get(job.actor)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            if stub is None:
                raise RuntimeError(f"no stub registered for actor: {job.actor}")

            actor_cfg = backend._actor_configs.get(job.actor)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            if actor_cfg is None:
                actor_cfg = _STUB_DEFAULT_POLICY

            # The row's retry budget is a bound stamped by the enqueuing
            # call (the client stamps it from the ActorRef): no stub
            # registration may move it, before or after the enqueue. A
            # stub's retry= configures the stub's own retry
            # classification only.

            # PayloadValidationError escapes consume_one_job for two pre-actor
            # reasons, both outside its actor-body try/except: (1) the fallback
            # validate_actor_payload call runs before rate-limit acquisition, so
            # an invalid payload raises before the actor body (and before any
            # token is consumed); (2) acquire_for_actor re-validates the payload
            # against a keyed ref's own payload_type and raises on a cross-model
            # mismatch. The production dispatch_one_job catches such escapes via
            # its outer except-Exception and routes through
            # _handle_generic_exception; the test runner has no such wrapper, so
            # we catch it here and transition the job to failed, matching the
            # non-retryable contract documented on PayloadValidationError.
            # The in-flight attempt registration: tick_cancel_polling's
            # both-graces arm cancels this task to terminate a
            # non-cooperative attempt (the mirror of production's
            # first-delivery cancel, cancel.py's deliver_first_cancel). Keyed
            # by job id so only the abandon of the job actually executing can
            # cancel the drain. The cancel count at registration is this
            # dispatch's baseline: the CancelledError classification below
            # reads every elevation relative to it, the way asyncio.timeout
            # compares against the cancelling() count it captured at
            # __aenter__.
            current_task = asyncio.current_task()
            registration: tuple[JobId, asyncio.Task[object]] | None = None
            baseline_cancelling = 0
            if current_task is not None:
                registration = (job.id, current_task)
                baseline_cancelling = current_task.cancelling()
                backend._inflight_attempt = registration  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            try:
                outcome = await consume_one_job(
                    backend,
                    job,
                    backend.worker_id,
                    run_actor=_build_run_actor(stub, backend._cancel_events, backend),  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
                    actor_config=actor_cfg,
                    payload_type=actor_cfg.payload_type,
                    clock=backend._clock,  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
                    fallback_result_ttl=actor_cfg.result_ttl,
                )
            except PayloadValidationError as exc:
                # Match production's worker/_handlers._handle_generic_exception:
                # render through the one sanitized formatter rather than a raw
                # traceback chain, which would persist pydantic's rejected input
                # into the stored ErrorInfo. The durable columns get the same
                # scrubbed text production stores -- message DETAIL-dropped and
                # credential-masked, traceback credential-masked with DETAIL
                # kept inside the trust boundary, NUL escape after the scrub.
                text = render_exception(exc)
                error_info = ErrorInfo(
                    error_class="PayloadValidationError",
                    error_message=text.message.nul_escaped(),
                    error_traceback=sanitize_nul_str(text.raw_stacktrace),
                )
                await backend.mark_failed_or_retry(
                    job_id=job.id,
                    worker_id=backend.worker_id,
                    error_info=error_info,
                    retry_delay=None,
                    attempt=job.attempt,
                    claim_epoch=job.claim_epoch,
                )
                # Production's generic-exception escape routes this failure
                # through _handle_generic_exception and applies the batch
                # hook with the handler's terminal outcome before returning
                # , a batch completes when any member reaches terminal status
                # , so the mirror sets the failed outcome and falls through
                # to the shared hook call below.
                outcome = "failed"
            except asyncio.CancelledError:
                # Three cancellation origins reach this boundary. Production
                # separates them by construction, its dispatch loop and its
                # per-attempt tasks are distinct, while the runner awaits
                # every attempt inline in the drain task, so the origins must
                # be told apart here by state, not by where the raise surfaced:
                #
                # 1. Actor-originated: the documented check_cancelled() style,
                #    or the actor ending itself with its own
                #    asyncio.CancelledError, the two are indistinguishable
                #    inside consume_one_job, and production treats them
                #    identically (same shielded mark, same re-raise, same
                #    absorption at the worker's task boundary, worker keeps
                #    dispatching). No cancel() was requested on the drain
                #    task, so its cancel count is still at this dispatch's
                #    baseline, absorb and keep draining.
                # 2. Caller-originated: a cancel() requested on the drain task
                #    itself. The count sits above the baseline and the row was
                #    not abandoned by the escalation tick, the caller's stop
                #    always wins and must propagate, exactly as a production
                #    worker stops when its dispatch task is cancelled, even if
                #    the interrupted job also had a cancel requested.
                # 3. Escalation-originated (the phase-2 force-cancel):
                #    tick_cancel_polling's both-graces arm marks the row
                #    abandoned and only then cancels the inflight attempt ,
                #    which the runner registered as the drain task itself, so
                #    the count is above baseline exactly like origin 2. The
                #    abandoned row, written before the cancel is delivered,
                #    is the record that this cancel is the runner's own. The
                #    runner is both the requester and the consumer of this
                #    cancellation, so asyncio's contract has two halves:
                #    absorb the raise (production cancels only the offending
                #    attempt task and its dispatch loop keeps claiming, so the
                #    drain continues), and balance the tick's cancel() with
                #    one uncancel(), the bookkeeping asyncio.timeout and
                #    TaskGroup do for every cancel they inject, so an elevated
                #    cancelling() count does not follow the caller's task past
                #    the drain. If a caller cancel landed on top of the
                #    force-cancel, the count is still above baseline after the
                #    balancing uncancel, the caller's stop wins and the raise
                #    propagates. The outcome is "cancelled", matching
                #    production's CancelledError escape hook; the row is
                #    already terminal abandoned, so this arm issues no second
                #    terminal write and the shared hook call below applies the
                #    outcome (a batch completes on any terminal member).
                row_after = backend._jobs.get(job.id)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
                if (
                    current_task is not None
                    and row_after is not None
                    and row_after.status == "abandoned"
                    and current_task.cancelling() > baseline_cancelling
                    and current_task.uncancel() <= baseline_cancelling
                ):
                    outcome = "cancelled"
                elif current_task is not None and current_task.cancelling() > baseline_cancelling:
                    raise
                else:
                    outcome = "cancelled"
            finally:
                # Identity-guarded: a concurrent run_until_drained on the same
                # backend may have registered its own attempt over ours, only
                # clear what this dispatch registered.
                if registration is not None and backend._inflight_attempt is registration:  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
                    backend._inflight_attempt = None  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.

            # A denial leaves the row's denial counter one higher and nothing
            # else advanced; any other outcome is forward progress and clears
            # the whole map, so one job finally getting admitted re-opens the
            # drain for every job still waiting.
            after = backend._jobs.get(job.id)  # pyright: ignore[reportPrivateUsage]  # Why: test runner helper intentionally accesses private InMemoryBackend state; this module is co-located with the backend and owns this access pattern.
            if after is not None and after.rate_limit_blocked_count > job.rate_limit_blocked_count:
                previous_point = denied_reschedule.get(job.id)
                if previous_point is not None and backend._clock.now() >= previous_point:  # pyright: ignore[reportPrivateUsage]  # Why: same runner-helper access pattern as above, the denial timestamp lives on the backend's clock.
                    # Denied again at/after the reschedule point the previous
                    # denial itself set: the limiter's own Retry-After promise
                    # was honored once and failed, so no further clock advance
                    # is provably useful for this job.
                    starved.add(job.id)
                denied_reschedule[job.id] = after.scheduled_at
            else:
                denied_reschedule.clear()
                starved.clear()

            try:
                await apply_batch_terminal_outcome(backend, job, outcome)
            except Exception:
                logger.exception("batch-policy-hook-failed", job_id=str(job.id))
    finally:
        # Stop the ticker on every exit path before returning or
        # propagating; suppressing the ticker's own CancelledError keeps
        # the drain's in-flight exception (if any) intact.
        if poller is not None:
            poller.cancel()
            await reap_cancelled_child(poller)


# ── In-memory wait_for_batch simulation ─────────────────────────────────

_min_snooze = timedelta(seconds=1)

_wfb_logger = structlog.get_logger("taskq.testing.in_memory")


async def wait_for_batch(
    backend: "InMemoryBackend",
    batch_id: UUID,
    *,
    snooze_interval: timedelta = timedelta(seconds=10),
    snooze_via_exception: bool = True,
    expect_at_least: int | None = None,
    on_empty: Literal["error", "ok"] = "error",
    exclude_job_id: UUID | None = None,
) -> BatchCompletionStatus:
    """In-memory simulation of :func:`taskq.batch.wait_for_batch`.

    Scans ``backend._jobs`` for rows matching ``batch_id`` and computes
    :class:`~taskq.batch.BatchCompletionStatus` using the same
    terminal-status set as the PG path.

    Mirrors both snooze modes of the PG variant:
    ``snooze_via_exception=True`` (the default) raises
    :class:`~taskq.exceptions.Snooze` while members are in flight;
    ``False`` blocks on ``asyncio.sleep(snooze_interval)`` and rescans
    until every member is terminal. The sleep is real event-loop time ,
    the injected clock drives row timestamps, not the loop clock, the
    same division the PG path has (PG's clock_timestamp vs the loop) ,
    so blocking-mode tests advance the batch from a concurrent task.
    """
    if snooze_interval < _min_snooze:
        original = snooze_interval
        snooze_interval = _min_snooze
        _wfb_logger.warning(
            "snooze-interval-clamped",
            original=str(original),
            clamped=str(snooze_interval),
        )

    batch_id_str = str(batch_id)

    while True:
        batch_row = backend._batches.get(batch_id)  # pyright: ignore[reportPrivateUsage]  # Why: co-located helper accessing private batch store

        exclusion_id = exclude_job_id
        if exclusion_id is None and batch_row is not None:
            exclusion_id = batch_row.finalizer_job_id

        matched = [
            r
            for r in backend._jobs.values()  # pyright: ignore[reportPrivateUsage]  # Why: wait_for_batch is a co-located module-level helper that requires access to the private job store; same pattern as list_jobs
            if r.metadata.get("batch_id") == batch_id_str
            and (exclusion_id is None or r.id != exclusion_id)
        ]

        succeeded = sum(1 for r in matched if r.status == "succeeded")
        failed = sum(1 for r in matched if r.status == "failed")
        cancelled = sum(1 for r in matched if r.status == "cancelled")
        crashed = sum(1 for r in matched if r.status == "crashed")
        abandoned = sum(1 for r in matched if r.status == "abandoned")
        pending = sum(1 for r in matched if r.status not in TERMINAL_STATUSES)

        status = BatchCompletionStatus(
            total=len(matched),
            pending=pending,
            succeeded=succeeded,
            failed=failed,
            cancelled=cancelled,
            crashed=crashed,
            abandoned=abandoned,
        )

        status = decide_batch_status(
            batch_id=batch_id,
            batch_row=batch_row,
            status=status,
            snooze_interval=snooze_interval,
            expect_at_least=expect_at_least,
            on_empty=on_empty,
            snooze_via_exception=snooze_via_exception,
        )

        # Members in flight: raise (exception mode, the consumer
        # reschedules the caller) or block and rescan (blocking mode),
        # the two arms of the PG poll loop.
        if status.pending > 0:
            if snooze_via_exception:
                raise Snooze(snooze_interval)
            await asyncio.sleep(snooze_interval.total_seconds())
            continue

        return status
