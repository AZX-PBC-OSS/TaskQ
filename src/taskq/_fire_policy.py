"""The enqueue defaults a server-side fire inherits for one actor.

A cron tick and an Admin run-now enqueue on an actor's behalf long after the
``@actor(...)`` declaration was read, and neither holds the
:class:`~taskq.actor.ActorRef` the client enqueue path stamps its
``EnqueueArgs`` from.  This module is the one place those paths turn a stored
``actor_config`` row plus the actor's declared fire defaults into the args the
client path would have built.

Precedence: the stored row is authoritative for the fields the stored-row
protocol owns (the operator's ``queue`` and ``max_pending`` overrides, the
boot-re-synced ``default_priority``, ``actor_tags``, ``max_attempts`` and retry
kind, the capacity-owned ``result_ttl``, and the first-registration retry
curve); the registry policy supplies the fields only the declaration
carries (``singleton``, the ``max_pending`` fallback, ``priority`` and ``tags``
while the stored columns are NULL, ``start_to_close`` and the indefinite
``retry.time_budget`` interval).

It deliberately sits outside :mod:`taskq.worker` so the Admin package can
import it without importing the worker (the boundary
``tests/web_admin/test_factory.py::test_no_worker_import`` pins).
"""

from collections.abc import Mapping
from dataclasses import dataclass, fields
from datetime import datetime, timedelta
from typing import Any, Final, Literal, Protocol, cast

from taskq._ids import new_job_id
from taskq._tags import validate_and_dedup_tags
from taskq.actor import ActorRef
from taskq.backend._protocol import EnqueueArgs, IdentityKey, parse_retry_kind
from taskq.constants import check_priority_domain
from taskq.retry import time_budget_as_interval

# The enqueue defaults for the NULL curve columns (rows predating
# migration 01.00.18). Pinned to EnqueueArgs's own defaults by
# test_cron_retry_curve.py, so a default change there fails that pin
# instead of drifting the server-side fire paths silently.
_DEFAULT_RETRY_BASE: Final = timedelta(seconds=5)
_DEFAULT_RETRY_CAP: Final = timedelta(hours=1)
_DEFAULT_RETRY_BACKOFF: Final = "exponential"
_DEFAULT_RETRY_JITTER: Final = 0.2


@dataclass(frozen=True, slots=True)
class _RetryCurve:
    base: timedelta
    cap: timedelta
    backoff: Literal["exponential", "linear", "fixed"]
    jitter: float


def _fire_default_curve() -> _RetryCurve:
    """The curve the server-side fire paths apply when the stored
    actor_config row predates migration 01.00.18 (NULL columns)."""
    return _RetryCurve(
        base=_DEFAULT_RETRY_BASE,
        cap=_DEFAULT_RETRY_CAP,
        backoff=_DEFAULT_RETRY_BACKOFF,
        jitter=_DEFAULT_RETRY_JITTER,
    )


@dataclass(frozen=True, slots=True)
class ActorFirePolicy:
    """The fire defaults one actor's ``@actor(...)`` declaration carries.

    The client enqueue path stamps these from the
    :class:`~taskq.actor.ActorRef`: the singleton flag, the ``max_pending``
    literal (used only when the stored row has no override), priority, the
    per-attempt timeout, and the indefinite retry budget's interval.

    A cron fire for a singleton actor must carry ``metadata["singleton"]``
    (the ``jobs_singleton_uniq`` partial index keys on exactly that flag) and
    respect ``max_pending`` like any client enqueue; the timeouts and
    priority decide how long the fired job may run and when it dispatches, and
    the tags ride the row the way a client enqueue's do.

    ``priority`` and ``tags`` are what the declaration supplies while the
    stored ``actor_config`` columns are NULL; a stored value is authoritative
    (see :class:`ActorFireConfig`).
    """

    singleton: bool = False
    max_pending: int | None = None
    priority: int = 0
    start_to_close: timedelta | None = None
    schedule_to_close_interval: timedelta | None = None
    tags: tuple[str, ...] = ()


class ActorFirePolicyLike(Protocol):
    """The fire-policy shape every server-side fire path requires.

    Only ``singleton`` and ``max_pending`` are required: those are the fields
    the original public Admin mapping accepted, so existing host objects keep
    working. The builder reads ``priority``, ``tags``, ``start_to_close`` and
    ``schedule_to_close_interval`` with ``getattr`` defaults when present;
    :class:`ActorFirePolicy` is the full projection this package builds.

    Structural typing keeps that host contract honest without demanding the
    concrete class, and the admin package never has to name a
    ``taskq.worker`` type.
    """

    @property
    def singleton(self) -> bool: ...

    @property
    def max_pending(self) -> int | None: ...


def project_actor_fire_policy(ref: ActorRef[Any, Any]) -> ActorFirePolicy:
    """Project a registered actor's declared fire defaults.

    The single canonical projection: ``schedule_to_close_interval`` comes from
    :func:`taskq.retry.time_budget_as_interval`, so the indefinite-only
    ``RetryPolicy.time_budget`` rule lives in one place and a ``transient`` or
    ``non_retryable`` kind (whose budget is meaningless) projects to ``None``.
    """
    return ActorFirePolicy(
        singleton=ref.singleton,
        max_pending=ref.max_pending,
        priority=ref.priority,
        start_to_close=ref.start_to_close,
        schedule_to_close_interval=time_budget_as_interval(ref.retry),
        tags=ref.tags,
    )


def snapshot_actor_fire_policies(
    policies: Mapping[str, ActorFirePolicyLike],
) -> dict[str, ActorFirePolicy]:
    """Validate a supplied per-actor fire-policy map and snapshot it.

    The map crosses a host boundary into worker bootstrap, so it is checked
    once there: a non-mapping value, a non-string or empty actor name, or an
    entry that cannot satisfy the structural :class:`ActorFirePolicyLike`
    contract is refused before pools open rather than surfacing inside a
    later cron tick. Each entry is copied into an immutable
    :class:`ActorFirePolicy`, so mutating the caller's mapping or policy
    objects after boot cannot change what the leader fires.
    """
    if not isinstance(policies, Mapping):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against hosts that bypass the type checker.
        raise TypeError(
            "actor_fire_policies must be a mapping from actor name to a fire "
            f"policy; got {type(policies).__name__}"
        )
    snapshot: dict[str, ActorFirePolicy] = {}
    for actor, policy in policies.items():
        if not isinstance(actor, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against hosts that bypass the type checker.
            raise TypeError(
                "actor_fire_policies keys must be actor name strings; "
                f"got {type(actor).__name__}: {actor!r}"
            )
        if not actor.strip():
            raise ValueError(
                f"actor_fire_policies key must be a non-empty actor name; got {actor!r}"
            )
        snapshot[actor] = _snapshot_actor_fire_policy(actor, policy)
    return snapshot


def _snapshot_actor_fire_policy(actor: str, policy: object) -> ActorFirePolicy:
    """Validate one supplied policy entry and copy it into an immutable policy."""
    missing = [name for name in ("singleton", "max_pending") if not hasattr(policy, name)]
    if missing:
        raise TypeError(
            f"actor_fire_policies[{actor!r}] must provide {', '.join(missing)}; "
            f"got {type(policy).__name__}"
        )
    like = cast("ActorFirePolicyLike", policy)
    singleton = like.singleton
    if not isinstance(singleton, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against hosts that bypass the structural contract.
        raise TypeError(
            f"actor_fire_policies[{actor!r}].singleton must be a bool; got {singleton!r}"
        )
    max_pending = like.max_pending
    if max_pending is not None and (
        isinstance(max_pending, bool)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: bool is an int subclass; True/False must not pass as 1/0.
        or not isinstance(max_pending, int)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against hosts that bypass the structural contract.
        or max_pending < 0
    ):
        raise ValueError(
            f"actor_fire_policies[{actor!r}].max_pending must be None or a "
            f"non-negative integer; got {max_pending!r}"
        )
    priority = _declared_fire_default(like, "priority", 0)
    if isinstance(priority, bool) or not isinstance(priority, int):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against hosts that bypass the structural contract.
        raise TypeError(
            f"actor_fire_policies[{actor!r}].priority must be an int; got {type(priority).__name__}"
        )
    check_priority_domain(priority, what=f"actor_fire_policies[{actor!r}].priority")
    tags = validate_and_dedup_tags(
        _declared_fire_default(like, "tags", ()),
        what=f"actor_fire_policies[{actor!r}].tags",
    )
    start_to_close = _declared_fire_default(like, "start_to_close", cast("object | None", None))
    if start_to_close is not None and not isinstance(start_to_close, timedelta):
        raise TypeError(
            f"actor_fire_policies[{actor!r}].start_to_close must be a "
            f"timedelta or None; got {type(start_to_close).__name__}"
        )
    if start_to_close is not None and start_to_close <= timedelta(0):
        raise ValueError(
            f"actor_fire_policies[{actor!r}].start_to_close must be > 0; got {start_to_close!r}"
        )
    schedule_to_close_interval = _declared_fire_default(
        like, "schedule_to_close_interval", cast("object | None", None)
    )
    if schedule_to_close_interval is not None and not isinstance(
        schedule_to_close_interval, timedelta
    ):
        raise TypeError(
            f"actor_fire_policies[{actor!r}].schedule_to_close_interval must be "
            f"a timedelta or None; got {type(schedule_to_close_interval).__name__}"
        )
    if schedule_to_close_interval is not None and schedule_to_close_interval < timedelta(0):
        raise ValueError(
            f"actor_fire_policies[{actor!r}].schedule_to_close_interval must be "
            f"non-negative; got {schedule_to_close_interval!r}"
        )
    return ActorFirePolicy(
        singleton=singleton,
        max_pending=max_pending,
        priority=priority,
        start_to_close=start_to_close,
        schedule_to_close_interval=schedule_to_close_interval,
        tags=tags,
    )


@dataclass(frozen=True, slots=True)
class ActorFireConfig:
    """The stored ``actor_config`` values a server-side fire inherits.

    Authoritative over the registry policy for the stored-row protocol's own
    fields: the operator-owned ``queue`` and ``max_pending`` cap,
    ``result_ttl`` (operator-owned unless ``capacity_owner="code"``), the
    boot-re-synced attempt ceiling and retry kind, and the first-registration
    retry curve.  NULL curve columns are rows
    predating migration 01.00.18 and keep the enqueue defaults (see
    :func:`_fire_default_curve`); a NULL stored ``max_pending``,
    ``default_priority`` or ``actor_tags`` (a row that predates the defaults
    sync, or a deployment that never declared the actor) leaves the registry
    value standing.

    ``actor_tags`` arrives from asyncpg as a ``list``; the reading call site
    normalises it to the tuple :attr:`~taskq.backend._protocol.EnqueueArgs.tags`
    carries.
    """

    queue: str
    max_attempts: int
    retry_kind: str
    max_pending: int | None = None
    # The actor's declared retry curve, NULL on rows that predate it.
    retry_base: timedelta | None = None
    retry_cap: timedelta | None = None
    retry_backoff: str | None = None
    retry_jitter: float | None = None
    # ``actor_config.result_ttl`` is a column of seconds (the completion write
    # multiplies it by ``interval '1 second'``); EnqueueArgs carries a
    # timedelta, so the builder converts once, here.
    result_ttl_seconds: float | None = None
    # The actor-declared enqueue defaults, synced into ``actor_config`` on
    # boot; NULL on a row that predates that sync.
    default_priority: int | None = None
    actor_tags: tuple[str, ...] | None = None


def resolve_max_pending(stored: int | None, literal: int | None) -> int | None:
    """The capacity resolution rule as one pure function: a non-NULL
    operator-stored ``actor_config.max_pending`` wins over the registry
    literal, tightening or loosening it, while a NULL stored value
    leaves the literal as the cap and neither means no cap.  The same rule
    the client path's ``ActorCapacityCache`` applies to every client
    enqueue, applied here so a fire's admission control answers the same
    question with the same precedence."""
    return stored if stored is not None else literal


def _declared_fire_default[T](policy: ActorFirePolicyLike | None, field_name: str, default: T) -> T:
    """One declared fire default, or *default* when the supplied policy object
    predates the field.

    :class:`ActorFirePolicyLike` requires only ``singleton`` and ``max_pending``
    so a host's existing policy objects keep working; a field they cannot know
    keeps its enqueue default, and :func:`missing_fire_policy_fields` discloses
    that fallback.
    """
    return getattr(policy, field_name, default) if policy is not None else default


def _resolve_fire_defaults(
    config: ActorFireConfig | None, policy: ActorFirePolicyLike | None
) -> tuple[int, tuple[str, ...], frozenset[str]]:
    """The priority and tags one fire stamps, and which of them the stored row
    supplied.

    The stored ``actor_config`` row is authoritative wherever it holds a value,
    exactly as for every other stored column :func:`build_fire_enqueue_args`
    reads: a stored ``0`` priority or ``()`` tag tuple is the operator's
    answer, not an absence.  A NULL column leaves the registry declaration
    standing, and ``0`` / ``()`` when there is no policy at all.

    The returned field names are the same decision the builder acts on, so the
    missing-field report cannot claim a fallback the fire did not take (or
    stay silent about one it did).
    """
    stored_priority = config.default_priority if config is not None else None
    stored_tags = config.actor_tags if config is not None else None
    supplied = frozenset(
        field_name
        for field_name, stored in (("priority", stored_priority), ("tags", stored_tags))
        if stored is not None
    )
    priority = (
        stored_priority
        if stored_priority is not None
        else _declared_fire_default(policy, "priority", 0)
    )
    tags = stored_tags if stored_tags is not None else _declared_fire_default(policy, "tags", ())
    return priority, tags, supplied


def missing_fire_policy_fields(
    policy: ActorFirePolicyLike, *, config: ActorFireConfig | None = None
) -> tuple[str, ...]:
    """The fire-contract attributes *policy* does not carry, by name.

    Derived from :class:`ActorFirePolicy`'s own field list, so a field added
    there cannot drift out of this report.  A full ``ActorFirePolicy``
    reports none whatever its values; the legacy two-field host shape
    (``singleton`` and ``max_pending`` only) reports the names
    :func:`build_fire_enqueue_args` silently left at their enqueue defaults,
    so a caller can disclose that fallback instead of leaving it invisible.

    A field the stored row supplies (*config*) is not left at an enqueue
    default, so it is not reported: a standalone Admin UI deployment warns
    only about the declaration fields the stored ``actor_config`` row cannot
    cover, never about priority or tags it already synced.  ``config=None``
    means no stored row was read, so every field the policy omits is reported.
    """
    _, _, supplied = _resolve_fire_defaults(config, policy)
    return tuple(
        field.name
        for field in fields(ActorFirePolicy)
        if field.name not in supplied and not hasattr(policy, field.name)
    )


def build_fire_enqueue_args(
    *,
    actor: str,
    payload: dict[str, object],
    config: ActorFireConfig,
    policy: ActorFirePolicyLike | None,
    scheduled_at: datetime | None,
    metadata: Mapping[str, object],
    identity_key: IdentityKey | None = None,
) -> EnqueueArgs:
    """Build one fire's :class:`EnqueueArgs` from the stored row and the
    actor's declared fire defaults: the server-side twin of the client path's
    :func:`taskq.client._args.build_enqueue_args`.

    *scheduled_at* ``None`` means immediate (the server stamps the row and
    decides its status); the DST ``allof`` twin passes its own future
    instant, and a caller that pre-schedules a future fire this way must
    extend ``schedule_to_close_interval`` by the lead wait from its own
    server clock first — the enqueue SQL anchors the interval to the
    INSERT clock, so an unextended budget on a far-future twin expires
    before the twin is ever due.  *metadata* is the caller's provenance
    (``cron_schedule_id``) copied, with the policy's singleton flag added,
    so the caller's dict is never aliased into the row.
    """
    defaults = _fire_default_curve()
    stamped_metadata: dict[str, object] = dict(metadata)
    if policy is not None and policy.singleton:
        stamped_metadata["singleton"] = True
    priority, tags, _ = _resolve_fire_defaults(config, policy)
    tags = validate_and_dedup_tags(tags, what=f"actor {actor!r} fire tags")
    return EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=config.queue,
        payload=payload,
        max_attempts=config.max_attempts,
        retry_kind=parse_retry_kind(config.retry_kind),
        # The actor's declared curve, seeded from the @actor literal
        # (migration 01.00.18); NULL rows keep the enqueue defaults.
        retry_base=(config.retry_base if config.retry_base is not None else defaults.base),
        retry_cap=(config.retry_cap if config.retry_cap is not None else defaults.cap),
        retry_backoff=(
            config.retry_backoff
            if config.retry_backoff in ("exponential", "linear", "fixed")
            else defaults.backoff
        ),
        retry_jitter=(config.retry_jitter if config.retry_jitter is not None else defaults.jitter),
        scheduled_at=scheduled_at,
        # The stored row is authoritative for the enqueue defaults it syncs;
        # a NULL column leaves the supplied policy's declaration standing, and
        # the enqueue defaults when the host supplied no policy object at all.
        priority=priority,
        tags=tags,
        max_pending=resolve_max_pending(
            config.max_pending, policy.max_pending if policy is not None else None
        ),
        schedule_to_close_interval=(
            getattr(policy, "schedule_to_close_interval", None) if policy is not None else None
        ),
        start_to_close=getattr(policy, "start_to_close", None) if policy is not None else None,
        result_ttl=(
            timedelta(seconds=config.result_ttl_seconds)
            if config.result_ttl_seconds is not None
            else None
        ),
        identity_key=identity_key,
        metadata=stamped_metadata,
    )
