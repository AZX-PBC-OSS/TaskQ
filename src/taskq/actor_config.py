"""Actor configuration carrier dataclass for worker-startup config sync."""

from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, Literal

from taskq._json import dumps_str
from taskq._tags import validate_and_dedup_tags
from taskq.constants import check_priority_domain

if TYPE_CHECKING:
    from taskq.actor import ActorRef


class Unset:
    """Sentinel distinguishing 'omitted / leave unchanged' from an explicit ``None`` (clear)."""

    def __repr__(self) -> str:
        return "UNSET"


UNSET: Final = Unset()
"""The shared sentinel for an omitted declaration, distinct from an explicit ``None``."""

MAX_ACTOR_RETENTION_DAYS: Final[int] = timedelta.max.days
"""Maximum supported ``actor_config.metadata.retention_days`` value."""
_MAX_ACTOR_RETENTION_DAYS_TEXT = str(MAX_ACTOR_RETENTION_DAYS)

type CapacityOwner = Literal["operator", "code"]
"""Who owns an actor's capacity columns once an ``actor_config`` row exists.

``"operator"`` (the default): the stored row wins on every conflict; the
``@actor(...)`` literal only seeds the row on first creation, and a later
explicit literal change logs ``actor-config-capacity-override`` without
writing. Omitting ``max_concurrent`` or ``max_pending`` (``UNSET``) preserves
the stored value and emits no drift log.

``"code"`` (the opt-in): the declaration of record is the code literal — the
startup upsert's ``DO UPDATE SET`` rewrites ``result_ttl`` on every boot and
rewrites ``max_concurrent`` whenever explicitly declared, and converges
``max_pending`` whenever explicitly declared (numeric ``N`` writes ``N``;
explicit ``None`` clears to SQL ``NULL``), while omitting ``max_concurrent``
or ``max_pending`` (``UNSET``) preserves the stored value without emitting
drift logs. The ``queue`` assignment stays operator-owned under both owners.
"""

CAPACITY_OWNER_OPERATOR: Final[CapacityOwner] = "operator"
"""The default capacity owner: the stored row wins once it exists."""
CAPACITY_OWNER_CODE: Final[CapacityOwner] = "code"
"""The opt-in capacity owner: code declarations converge on every worker boot."""
_CAPACITY_OWNERS: Final[tuple[str, ...]] = (CAPACITY_OWNER_OPERATOR, CAPACITY_OWNER_CODE)
CAPACITY_FIELDS: Final[tuple[str, ...]] = ("max_concurrent", "max_pending", "result_ttl")
"""The actor capacity columns governed by :data:`CapacityOwner`."""

#: The fourteen declared ``actor_config`` columns in statement/bind order,
#: omitting server-stamped ``updated_at`` and dispatch-maintained
#: ``last_claimed_at``. Shared by the worker startup upsert and test seeding
#: so their column and bind lists cannot drift apart.
ACTOR_CONFIG_INSERT_COLUMNS: Final[tuple[str, ...]] = (
    "actor",
    "max_concurrent",
    "max_pending",
    "queue",
    "result_ttl",
    "metadata",
    "retry_base",
    "retry_cap",
    "retry_backoff",
    "retry_jitter",
    "max_attempts",
    "retry_kind",
    "default_priority",
    "actor_tags",
)

#: Shared fourteen-column ``INSERT ... SELECT ... FROM unnest(...)`` statement
#: body, ordered by ``actor COLLATE "C"`` for deadlock-free lock acquisition.
#: Callers append their own ``ON CONFLICT`` clause (worker startup updates
#: metadata, retry contract, actor defaults, and any code-owned capacity
#: columns; test seeding uses ``ON CONFLICT (actor) DO NOTHING``).
#:
#: The tag column travels as JSON text (``$14``), not as a ``text[][]``: a
#: per-actor tag list has its own length, so one bind array of arrays is
#: jagged, which PostgreSQL's array I/O refuses outright. One JSON document
#: per actor carries ``NULL`` (no declared default), ``[]`` (an authoritative
#: empty list) and the exact element order without ever building a
#: multidimensional array.
ACTOR_CONFIG_INSERT_SELECT_SQL: Final[str] = """
INSERT INTO "{schema}".actor_config (
    actor, max_concurrent, max_pending, queue, result_ttl, metadata,
    retry_base, retry_cap, retry_backoff, retry_jitter,
    max_attempts, retry_kind, default_priority, actor_tags
)
SELECT actor, max_concurrent, max_pending, queue, result_ttl, metadata::jsonb,
       retry_base, retry_cap, retry_backoff, retry_jitter,
       max_attempts, retry_kind, default_priority,
       CASE
           WHEN actor_tags_json IS NULL THEN NULL
           ELSE ARRAY(
               SELECT elem
                 FROM jsonb_array_elements_text(actor_tags_json::jsonb)
                      WITH ORDINALITY AS j(elem, ord)
                ORDER BY j.ord
           )
       END
  FROM unnest(
      $1::text[], $2::int[], $3::int[], $4::text[], $5::float8[], $6::text[],
      $7::interval[], $8::interval[], $9::text[], $10::float8[],
      $11::smallint[], $12::text[], $13::smallint[], $14::text[]
  ) AS t(actor, max_concurrent, max_pending, queue, result_ttl, metadata,
         retry_base, retry_cap, retry_backoff, retry_jitter,
         max_attempts, retry_kind, default_priority, actor_tags_json)
 ORDER BY actor COLLATE "C"
""".strip()


def encode_actor_tags_json(tags: tuple[str, ...] | None) -> str | None:
    """The JSON text the shared actor-config upsert binds for one actor's tags.

    The single encoder both the worker boot sync and the test seeding hand to
    the shared statement, so the transit format cannot drift between them.
    ``None`` stays SQL ``NULL`` (no declared default); an empty tuple becomes
    ``[]`` (an authoritative empty list).
    """
    return None if tags is None else dumps_str(list(tags))


def validate_capacity_owner(value: object, what: str) -> None:
    """The declaration-shape door both actor surfaces share: *value* must
    be exactly one of the two owner names — anything else (another
    string, ``None``, a bool, an int) is the refused declaration, raised
    as ``ValueError`` naming the declaration site."""
    if type(value) is not str or value not in _CAPACITY_OWNERS:
        raise ValueError(
            f"{what} capacity_owner must be 'operator' (the default: the "
            f"operator owns the stored capacity once a row exists) or "
            f"'code' (the literal deploys by code on every boot); got "
            f"{value!r}."
        )


def normalize_retention_days(value: object) -> int:
    """Validate and normalize a per-actor retention override."""
    if type(value) is int:
        days = value
    elif type(value) is str and value.isascii() and value.isdigit():
        normalized = value.lstrip("0") or "0"
        if len(normalized) > len(_MAX_ACTOR_RETENTION_DAYS_TEXT) or (
            len(normalized) == len(_MAX_ACTOR_RETENTION_DAYS_TEXT)
            and normalized > _MAX_ACTOR_RETENTION_DAYS_TEXT
        ):
            days = -1
        else:
            days = int(normalized)
    else:
        days = -1

    if not 0 <= days <= MAX_ACTOR_RETENTION_DAYS:
        raise ValueError(
            "metadata.retention_days must be an integer or ASCII digit string "
            f"from 0 through {MAX_ACTOR_RETENTION_DAYS}"
        )
    return days


@dataclass(frozen=True, slots=True)
class ActorConfig:
    """Carrier for a registered actor's persisted configuration row.

    Constructed from ``ActorRef`` fields at worker startup and passed to
    ``sync_actor_config`` for the two-phase upsert into ``{schema}.actor_config``.
    """

    actor: str
    # Tri-state like ``max_pending``: ``UNSET`` (omitted on the declaration)
    # seeds SQL ``NULL`` and, under ``capacity_owner="code"``, preserves
    # whatever the operator tuned; explicit ``None`` declares unbounded and
    # converges the column to SQL ``NULL``; an ``int`` declares the cap.
    # ``max_concurrent`` stays required so the following required ``queue``
    # field needs no default.
    max_concurrent: int | Unset | None
    queue: str
    max_pending: int | Unset | None = UNSET
    result_ttl: float | None = None
    metadata: dict[str, object] = field(default_factory=dict[str, object])
    # The declared retry curve, seeded on the row's first create so the
    # server-side enqueue paths (cron fires, admin run-now) re-pend on the
    # curve the actor declared. None never reaches here (the ref's retry
    # is a full RetryPolicy); the columns are nullable for the rows that
    # predate the migration.
    retry_base: timedelta | None = None
    retry_cap: timedelta | None = None
    retry_backoff: str | None = None
    retry_jitter: float | None = None
    # The declared retry contract. Unlike the curve above these two are
    # code-owned on every boot, not seed-only: the upsert's ON CONFLICT
    # arm rewrites them from the literal, because they decide how many
    # attempts a server-side fire gets and which retry family it belongs
    # to, and a stale first-registration value there silently gives every
    # cron-fired job the wrong retry contract. Defaults mirror the
    # RetryPolicy defaults so a carrier built without them (test doubles,
    # harness seeds) still round-trips; the bootstrap always passes the
    # ref's validated values explicitly.
    max_attempts: int = 3
    retry_kind: str = "transient"
    # Who owns the capacity columns once this row exists. "operator" (the
    # default) leaves stored capacity untouched on conflict; "code" rewrites
    # result_ttl on every boot and max_concurrent whenever explicitly declared,
    # and converges max_pending whenever explicitly declared (numeric or explicit
    # None) while preserving stored capacity when omitted (UNSET). The queue
    # assignment stays operator-owned for both owners. Plain ``str`` (the
    # retry_kind shape): the two owner names are the decorators' static door
    # (``CapacityOwner``) plus their shared runtime validation; the carrier
    # just carries.
    capacity_owner: str = "operator"
    # The actor's declared enqueue defaults. ``None`` is the honest "this
    # carrier has no declaration to record" state that synthetic carriers
    # (workflow sub-jobs, harness seeds) leave in place, so the boot sync's
    # COALESCE never erases a stored default; a real ``ActorRef`` always
    # projects a non-None value (including ``0`` and ``()``).
    default_priority: int | None = None
    actor_tags: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if "retention_days" in self.metadata:
            normalize_retention_days(self.metadata["retention_days"])
        if self.default_priority is not None:
            check_priority_domain(
                self.default_priority, what=f"actor {self.actor!r} default_priority"
            )
        if self.actor_tags is not None:
            # Normalized onto the frozen carrier: the row this projects is the
            # validator's deduplicated, order-preserving tuple, so a stored row
            # and a re-declared one compare equal.
            object.__setattr__(
                self,
                "actor_tags",
                validate_and_dedup_tags(self.actor_tags, what=f"actor {self.actor!r} actor_tags"),
            )


def actor_config_from_ref(ref: "ActorRef[Any, Any]") -> ActorConfig:
    """The ``ActorConfig`` carrier a registered actor's declaration projects.

    The one construction the worker bootstrap syncs and every test that
    drives the real declaration-to-row path reuses, so the carrier's
    field mapping cannot drift between the boot that writes the row and
    anything that asserts on it.
    """
    return ActorConfig(
        actor=ref.name,
        max_concurrent=ref.declared_max_concurrent,
        max_pending=ref.declared_max_pending,
        queue=ref.queue,
        result_ttl=ref.result_ttl.total_seconds() if ref.result_ttl is not None else None,
        metadata=dict(ref.metadata),
        capacity_owner=ref.capacity_owner,
        retry_base=ref.retry.base,
        retry_cap=ref.retry.cap,
        retry_backoff=ref.retry.backoff,
        retry_jitter=ref.retry.jitter,
        max_attempts=ref.retry.max_attempts,
        retry_kind=ref.retry.kind,
        # Unconditional, unlike the capacity fields: a ref always declares both
        # (``priority`` defaults to ``0``, ``tags`` to ``()``), so a code change
        # to either converges every stored row on the next boot.
        default_priority=ref.priority,
        actor_tags=ref.tags,
    )
