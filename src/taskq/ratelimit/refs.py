"""Typed references to rate-limit and reservation primitives.

``RateLimitRef`` and ``ReservationRef`` are optional typed helpers for callers
that need structured metadata.  The ``@actor`` decorator stores plain
``list[str]`` name lists; resolution against the registry happens at dispatch
time, not at decoration time.

``KeyedReservationRef`` is the dynamic counterpart: instead of a single
fixed name, it carries a ``key_fn`` that derives a concrete reservation
name per job from the validated payload. This is for session/tenant-scoped
concurrency caps layered on top of a static global cap, e.g. an actor
declares ``reservations=["geocode-global", KeyedReservationRef.typed(MyPayload, base_name="geocode-session", key_fn=lambda p: p.session_id, slots=3, lease=timedelta(minutes=5))]``
to cap total concurrent geocode calls globally *and* per import session,
with each session's cap materializing as its own
:class:`~taskq.ratelimit.reservation.ConcurrencyReservation` on first use.

``KeyedRateLimitRef`` mirrors ``KeyedReservationRef`` for token buckets:
instead of a single fixed rate-limit name, it derives a per-key
:class:`~taskq.ratelimit.token_bucket.TokenBucket` from the payload, e.g.
an actor declares ``rate_limits=[KeyedRateLimitRef.typed(MyPayload, base_name="api-per-tenant", key_fn=lambda p: p.tenant_id, capacity=10, refill_per_second=1.0)]``
to give each tenant its own independent token budget, with each tenant's
bucket materializing on first use.

``QueuePartitionReservationRef`` and ``QueuePartitionPolicy`` are the internal
dual of the keyed refs, built by the worker's own admission path rather than
declared by an actor: the queue's live policy (``mode`` plus stored
``max_concurrent_per_key``) resolves a claimed row into the one
``taskq:global:partition:<queue>:<digest>`` bucket that row's fairness key
belongs to. No payload is involved, and the raw key never leaves the ref.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

from pydantic import BaseModel, ConfigDict, field_validator

from taskq.backend._protocol import QueueMode, RateLimitBackend
from taskq.constants import (
    _KEYED_KEY_RE,  # pyright: ignore[reportPrivateUsage]
    _MAX_KEYED_KEY_LEN,  # pyright: ignore[reportPrivateUsage]
    base_name_collides_with_reserved_prefix,
)
from taskq.exceptions import RateLimitCostError
from taskq.ratelimit._config_validation import (
    require_non_negative_float,
    require_positive_duration,
    require_positive_float,
    require_positive_int,
)

__all__ = [
    "KeyedRateLimitRef",
    "KeyedReservationRef",
    "QueuePartitionPolicy",
    "QueuePartitionReservationRef",
    "RateLimitRef",
    "ReservationRef",
]


def _validate_keyed_base_name(v: str) -> str:
    """Shared ``base_name`` validation for both keyed ref types.

    The two keyed paths resolve concrete names identically
    (``f"{base_name}:{key}"``) and are deliberately kept on the same
    validation strictness, keep any change to one in the other by
    changing it here, once.

    Beyond charset/length, rejects a ``base_name`` whose derived concrete
    names would land inside a reserved internal reservation namespace (queue
    caps or queue partitions): the character
    allowlist includes ``":"``, so such a ``base_name`` would pass the
    charset check, sail through DI validation (which skips keyed refs ,
    their concrete names only exist at acquire time), and then make every
    job on the actor die with ``ValueError`` from the ``register()``
    prefix guard, forever, since registration never succeeds and the
    failing path is retried per job. Failing here instead surfaces the
    misconfiguration at ref construction (startup/import time), like
    every other invalid ref.
    """
    if not v:
        raise ValueError("base_name must not be empty")
    if len(v) > _MAX_KEYED_KEY_LEN:
        raise ValueError(
            f"base_name must be at most {_MAX_KEYED_KEY_LEN} characters, got length {len(v)}"
        )
    if not _KEYED_KEY_RE.match(v):
        raise ValueError(
            f"base_name {v!r} contains characters outside the allowed set [A-Za-z0-9_\\-:.]"
        )
    if base_name_collides_with_reserved_prefix(v):
        raise ValueError(
            f"base_name {v!r} would derive concrete names inside a reserved "
            "internal reservation namespace; choose a base_name outside the "
            "queue-cap and queue-partition prefixes"
        )
    return v


def _validate_concrete_payload_type(v: type[BaseModel]) -> type[BaseModel]:
    """Shared ``payload_type`` validation for both keyed ref types.

    Rejects ``BaseModel`` itself, only concrete subclasses carry the
    fields ``key_fn`` needs to derive a key. Passing ``BaseModel`` would
    pass the type checker but always fail at runtime (``key_fn`` has no
    fields to read).
    """
    if v is BaseModel:
        raise ValueError("payload_type must be a concrete BaseModel subclass, not BaseModel itself")
    return v


class RateLimitRef(BaseModel):
    """Typed reference to a rate-limit primitive by name.

    ``count`` (the token multiplier a caller resolving the primitive
    manually passes to ``acquire()``) must be a finite number ``> 0``:
    booleans, ``nan``/``±inf``, non-numeric values, and integers past the
    float range are rejected at construction with a
    :class:`~pydantic.ValidationError`, matching the fail-fast contract of
    the underlying rate-limit primitives.

    Why strictly ``> 0`` here while a dynamic ``KeyedRateLimitRef.cost_fn``
    and a direct ``TokenBucket.acquire(count=0)`` allow ``0`` as a no-op
    spend: a static zero-token declaration would impose no limit and
    usually hides a configuration mistake, so it fails at construction;
    a dynamic or per-call zero is a legitimate "this particular job costs
    nothing" outcome.
    """

    name: str
    count: float = 1.0

    @field_validator("count", mode="before")
    @classmethod
    def _validate_count(cls, v: object) -> float:
        return require_positive_float(v, field="count")


class ReservationRef(BaseModel):
    """Typed reference to a concurrency reservation primitive by name."""

    name: str


class KeyedReservationRef(BaseModel):
    """Reference to a per-key concurrency reservation, derived from the payload.

    ``base_name`` namespaces the derived reservations (the concrete name
    registered for a given key is ``f"{base_name}:{key}"``) so distinct
    ``KeyedReservationRef`` declarations never collide. ``key_fn`` receives
    the actor's validated payload (as a :class:`~pydantic.BaseModel`
    instance, validated from the job row's raw JSON payload) and
    must return a non-empty string, typically a tenant, session, or
    account identifier already present on the payload.

    ``payload_type`` is the :class:`~pydantic.BaseModel` subclass that the
    payload will be validated against. Use :meth:`typed` for type-safe
    construction that binds ``key_fn`` to the same ``payload_type``:
    ``KeyedReservationRef.typed(MyPayload, base_name="geocode-session",
    key_fn=lambda p: p.session_id, slots=3, lease=timedelta(minutes=5))``.

    ``slots`` and ``lease`` configure every reservation derived from this
    ref identically (all keys share the same per-key cap and lease
    duration); use a separate ``KeyedReservationRef`` if different keys
    need different caps. Both fail fast at construction with a
    :class:`~pydantic.ValidationError`: ``slots`` must be a strictly
    integral ``int >= 1`` (booleans and floats rejected) and ``lease`` a
    positive ``timedelta`` or finite number of seconds, mirroring
    :class:`~taskq.ratelimit.reservation.ConcurrencyReservation`.

    Concrete per-key reservations are registered lazily on first
    acquisition and are not automatically removed, see
    :meth:`~taskq.ratelimit.registry.RateLimitRegistry.evict_idle_keyed_reservations`
    for bounding registry growth under high key cardinality.

    .. note::
        The declared type ``Callable[[BaseModel], str]`` is deliberately
        unsound at the field level, :meth:`typed` stores a
        ``Callable[[P], str]`` (contravariance prevents direct assignment).
        Runtime safety is enforced by the registry's ``isinstance`` check
        against ``payload_type`` before calling ``key_fn``. Direct
        invocation of ``ref.key_fn(model)`` is unchecked, prefer
        :meth:`typed` for compile-time safety.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    base_name: str
    key_fn: Callable[[BaseModel], str]
    payload_type: type[BaseModel]
    slots: int
    lease: timedelta

    @classmethod
    def typed[P: BaseModel](
        cls,
        payload_type: type[P],
        *,
        base_name: str,
        key_fn: Callable[[P], str],
        slots: int,
        lease: timedelta,
    ) -> "KeyedReservationRef":
        """Type-safe constructor that binds ``key_fn`` to ``payload_type``.

        The ``key_fn`` parameter is typed as ``Callable[[P], str]`` where
        ``P`` is the provided ``payload_type``, at static-analysis time
        the caller's lambda or function is checked against the concrete
        model's attributes (e.g. ``lambda p: p.session_id`` is verified
        against ``payload_type.session_id``).

        At runtime the registry passes the validated payload model to
        ``key_fn``, so the callable always receives an instance of
        ``payload_type`` (verified by ``isinstance`` in the registry ,
        same-type payloads pass through directly; different-type or dict
        payloads are re-validated via ``model_validate``).
        """
        return cls(
            base_name=base_name,
            key_fn=key_fn,  # type: ignore[arg-type]  # Why: Callable[[P], str] is not assignable to Callable[[BaseModel], str] due to contravariance, but at runtime the registry only passes the validated model P (verified by isinstance check against ref.payload_type).
            payload_type=payload_type,
            slots=slots,
            lease=lease,
        )

    @field_validator("base_name")
    @classmethod
    def _validate_base_name(cls, v: str) -> str:
        return _validate_keyed_base_name(v)

    @field_validator("slots", mode="before")
    @classmethod
    def _validate_slots(cls, v: object) -> int:
        # Why mode="before": Pydantic would coerce ``True`` to 1 and ``1.5``
        # to 1 before an after-validator could see them; the shared helper
        # rejects bools and non-integral floats pre-coercion, matching
        # ConcurrencyReservation's contract.
        return require_positive_int(v, field="slots")

    @field_validator("lease", mode="before")
    @classmethod
    def _validate_lease(cls, v: object) -> timedelta:
        # Accepts positive timedelta or numeric seconds; rejects bool,
        # non-finite values, overflow ints, and out-of-range magnitudes.
        return require_positive_duration(v, field="lease")

    @field_validator("payload_type")
    @classmethod
    def _validate_payload_type(cls, v: type[BaseModel]) -> type[BaseModel]:
        return _validate_concrete_payload_type(v)


class KeyedRateLimitRef(BaseModel):
    """Reference to a per-key token bucket, derived from the payload.

    Mirrors :class:`KeyedReservationRef` but for rate limits: ``base_name``
    namespaces the derived buckets (concrete name is ``f"{base_name}:{key}"``),
    ``key_fn`` derives the key from the actor's validated payload, and
    ``capacity`` / ``refill_per_second`` configure every bucket derived
    from this ref identically (all keys share the same per-key budget).
    Both fail fast at construction with a
    :class:`~pydantic.ValidationError`: ``capacity`` must be a finite
    number ``> 0`` and ``refill_per_second`` a finite number ``>= 0``
    (booleans, ``nan``/``±inf``, and overflow ints rejected), mirroring
    :class:`~taskq.ratelimit.token_bucket.TokenBucket`.

    ``payload_type`` is the :class:`~pydantic.BaseModel` subclass that the
    payload will be validated against. Use :meth:`typed` for type-safe
    construction that binds ``key_fn`` to the same ``payload_type``:
    ``KeyedRateLimitRef.typed(MyPayload, base_name="api-per-tenant",
    key_fn=lambda p: p.tenant_id, capacity=10, refill_per_second=1.0)``.

    A consumer calling an external API with per-tenant rate limits would
    declare ``rate_limits=[KeyedRateLimitRef.typed(MyPayload,
    base_name="api-per-tenant", key_fn=lambda p: p.tenant_id, capacity=10,
    refill_per_second=1.0)]`` to give each tenant its own independent
    token budget, with each tenant's bucket materializing on first use.

    **Concurrency caps vs. rate limits.** A concurrency limiter (how many
    jobs at once, e.g. :class:`KeyedReservationRef` /
    :class:`~taskq.ratelimit.reservation.ConcurrencyReservation`) and a
    rate limiter (how many per unit time, e.g.
    :class:`~taskq.ratelimit.token_bucket.TokenBucket`) solve different
    problems: N concurrent slots with fast responses can still burst well
    past a per-time-unit budget, so both may be needed together on the
    same actor.

    **Backend selection.** The ``backend`` field (default ``"redis"``)
    controls which storage backend the materialized
    :class:`~taskq.ratelimit.token_bucket.TokenBucket` uses, identical to
    the ``backend`` constructor parameter on a static ``TokenBucket``. In a
    deployment without Redis configured, set ``backend="postgres"`` or
    ``backend="memory"`` to avoid the Redis-required failure mode, a
    keyed bucket with ``backend="redis"`` but no ``redis_client`` raises
    ``RuntimeError`` on acquire (not caught by ``with_pg_fallback``, which
    only handles ``ConnectionError``/``TimeoutError``).

    **PG fallback inheritance.** ``_resolve_rate_limit_name`` constructs a
    plain :class:`~taskq.ratelimit.token_bucket.TokenBucket` (with the
    ``backend`` from this ref, default ``"redis"``) and calls its normal ``.acquire()``.
    The existing ``with_pg_fallback`` path in
    ``token_bucket._acquire_redis_wrapped`` is therefore inherited
    automatically, on Redis ``ConnectionError``/``TimeoutError``, the
    acquire falls back to the PG ``rate_limit_buckets`` table governed by
    ``settings.rate_limit_pg_fallback_enabled``. No second fallback
    mechanism is built or needed.

    **Dual growth bounds.** Per-key Redis memory is self-bounding because
    the token-bucket Lua script sets an ``EXPIRE`` TTL on each bucket's
    Redis hash (computed from ``capacity``/``refill_per_second``). The
    Python-process-local dict/registry growth is bounded separately by
    :meth:`~taskq.ratelimit.registry.RateLimitRegistry.evict_idle_keyed_rate_limits`,
    which evicts idle entries from the in-memory registry. These are two
    independent bounds, Redis TTL bounds Redis memory; registry eviction
    bounds Python memory.

    Concrete per-key :class:`~taskq.ratelimit.token_bucket.TokenBucket`
    instances are registered lazily on first acquisition and are not
    automatically removed, see
    :meth:`~taskq.ratelimit.registry.RateLimitRegistry.evict_idle_keyed_rate_limits`
    for bounding registry growth under high key cardinality.

    **Per-job variable cost.** ``cost_fn`` (optional) derives how many
    tokens one job spends from its validated payload, for workloads whose
    cost varies per job (an LLM call priced in tokens, a batch sized by its
    input). Each acquire at dispatch time calls
    :meth:`cost_for` and charges that many tokens from the key's bucket.
    Omit it for the fixed cost of one token per job. ``cost_fn`` is
    deliberately unsupported on workflow-declared refs: a workflow row is
    admitted by its resolved concrete bucket *name*, and the claim path has
    no payload to re-evaluate the cost against, so the workflow build
    refuses such a declaration rather than silently charging 1.0.

    .. note::
        The declared type ``Callable[[BaseModel], str]`` is deliberately
        unsound at the field level, :meth:`typed` stores a
        ``Callable[[P], str]`` (contravariance prevents direct assignment).
        Runtime safety is enforced by the registry's ``isinstance`` check
        against ``payload_type`` before calling ``key_fn``. Direct
        invocation of ``ref.key_fn(model)`` is unchecked, prefer
        :meth:`typed` for compile-time safety.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    base_name: str
    key_fn: Callable[[BaseModel], str]
    payload_type: type[BaseModel]
    capacity: float
    refill_per_second: float
    backend: RateLimitBackend = "redis"
    cost_fn: Callable[[BaseModel], float] | None = None

    @classmethod
    def typed[P: BaseModel](
        cls,
        payload_type: type[P],
        *,
        base_name: str,
        key_fn: Callable[[P], str],
        capacity: float,
        refill_per_second: float,
        backend: RateLimitBackend = "redis",
        cost_fn: Callable[[P], float] | None = None,
    ) -> "KeyedRateLimitRef":
        """Type-safe constructor that binds ``key_fn`` and ``cost_fn`` to
        ``payload_type``.

        The callables are typed as ``Callable[[P], ...]`` where ``P`` is the
        provided ``payload_type``, at static-analysis time the caller's
        lambda or function is checked against the concrete model's
        attributes (e.g. ``lambda p: p.tenant_id`` is verified against
        ``payload_type.tenant_id``).

        At runtime the registry passes the validated payload model to
        ``key_fn`` and ``cost_fn``, so both always receive an instance of
        ``payload_type`` (verified by ``isinstance`` in the registry ,
        same-type payloads pass through directly; different-type or dict
        payloads are re-validated via ``model_validate``).
        """
        return cls(
            base_name=base_name,
            key_fn=key_fn,  # type: ignore[arg-type]  # Why: Callable[[P], str] is not assignable to Callable[[BaseModel], str] due to contravariance, but at runtime the registry only passes the validated model P (verified by isinstance check against ref.payload_type).
            payload_type=payload_type,
            capacity=capacity,
            refill_per_second=refill_per_second,
            backend=backend,
            cost_fn=cost_fn,  # type: ignore[arg-type]  # Why: same contravariance as key_fn; the registry passes the isinstance-verified validated model P.
        )

    def cost_for(self, payload: BaseModel) -> float:
        """The number of tokens one job spends, derived from *payload*.

        Returns ``1.0`` when no ``cost_fn`` is declared, the fixed-cost
        default. Otherwise calls ``cost_fn(payload)`` and validates its
        return value through the shared configuration validator
        (:func:`taskq.ratelimit._config_validation.require_non_negative_float`,
        the same contract ``TokenBucket.acquire`` enforces on a count): a
        ``bool`` (an ``int`` subclass whose ``True``/``False`` would
        silently become 1/0 tokens), any non-numeric value, a non-finite
        value (``nan``/``inf``), a value past the float range, and a
        negative value are all rejected with
        :class:`~taskq.exceptions.RateLimitCostError`. The error names the
        ref type, ``base_name``, and the returned type only, never a
        payload value or the derived number: it is persisted as the job's
        ``error_message`` and payloads are caller-controlled.
        """
        if self.cost_fn is None:
            return 1.0
        raw = self.cost_fn(payload)
        try:
            return require_non_negative_float(raw, field="cost")
        except ValueError:
            # from None: the shared validator's message names the rejected
            # value, which is exactly the payload-derived number this error
            # must not persist into the job's error_message.
            raise RateLimitCostError(
                f"{type(self).__name__}(base_name={self.base_name!r}).cost_fn "
                f"returned {type(raw).__name__}; expected a finite float >= 0"
            ) from None

    @field_validator("base_name")
    @classmethod
    def _validate_base_name(cls, v: str) -> str:
        return _validate_keyed_base_name(v)

    @field_validator("capacity", mode="before")
    @classmethod
    def _validate_capacity(cls, v: object) -> float:
        # Pre-coercion so ``True``/``False``, ``nan``/``±inf``, and ints past
        # the float range fail with a ValidationError, not a silently coerced
        # 1.0/0.0 or an unbounded bucket, matching TokenBucket's contract.
        return require_positive_float(v, field="capacity")

    @field_validator("refill_per_second", mode="before")
    @classmethod
    def _validate_refill_per_second(cls, v: object) -> float:
        return require_non_negative_float(v, field="refill_per_second")

    @field_validator("payload_type")
    @classmethod
    def _validate_payload_type(cls, v: type[BaseModel]) -> type[BaseModel]:
        return _validate_concrete_payload_type(v)


@dataclass(frozen=True, slots=True, kw_only=True)
class QueuePartitionPolicy:
    """A queue's live per-partition admission policy, as the worker last read it.

    The worker's queue-config refresh keeps one of these per queue it consumes
    (``queues.mode`` / ``queues.max_concurrent_per_key``), so admission enforces
    the stored policy with no query on the hot path. ``mode`` is part of the
    shape rather than implied by the cap because the two silent footguns the
    admission path warns about are both mode questions: a fairness key is not
    an admission unit on a ``strict_fifo`` queue, and a ``round_robin`` queue
    whose rows carry no fairness key funnels every tenant into the single
    ``__null__`` partition. Only a ``round_robin`` queue can carry a cap (the
    schema's ``queues_partition_cap_requires_round_robin`` check says so), so
    ``max_concurrent_per_key`` is ``None`` on every strict-FIFO row.
    """

    mode: QueueMode
    max_concurrent_per_key: int | None


@dataclass(frozen=True, slots=True, kw_only=True)
class QueuePartitionReservationRef:
    """Admission term for one queue partition's fleet-wide slot budget.

    Internal to the admission path: a worker never declares one, it derives
    one per claimed row from the queue's live :class:`QueuePartitionPolicy`,
    and the registry resolves it into a
    ``taskq:global:partition:<queue>:<digest>`` bucket. The resolver computes
    the digest from ``normalized_fairness_key``, so the raw key never appears
    in a bucket name, a log line, or a metric label.

    ``normalized_fairness_key`` is the row's ``fairness_key`` already folded
    through the canonical ``COALESCE(fairness_key, '__null__')``: absent and
    ``'__null__'`` deliberately share one partition (a row with no fairness
    key is its own tenant), and it is the byte-identical normalization the
    dispatch SQL's ``fairness_key`` bucketing uses.

    ``slots`` is the queue's budget as this worker last read it, and ``lease``
    the same lease a queue-wide cap uses, so the heartbeat extends both in
    lockstep with the job's own lock: a dead worker's partition slot expires
    with its job lock and the crash sweep reclaims it.
    """

    queue: str
    normalized_fairness_key: str
    slots: int
    lease: timedelta
