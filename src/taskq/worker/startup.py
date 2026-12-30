"""Worker bootstrap utilities: config sync, startup sequencing, and pre-flight checks."""

import itertools
from collections.abc import Sequence
from datetime import timedelta
from typing import Final, cast

import asyncpg
import structlog

from taskq._json import dumps_jsonb_str, jsonb_values_equal, loads, normalize_jsonb_value
from taskq.actor_config import (
    ACTOR_CONFIG_INSERT_SELECT_SQL,
    CAPACITY_FIELDS,
    CAPACITY_OWNER_CODE,
    ActorConfig,
    Unset,
    encode_actor_tags_json,
)
from taskq.backend._fence_probes import (
    committed_retiring_queue,
    snapshot_isolated,
)
from taskq.backend._protocol import ConnLike
from taskq.constants import (
    require_schema,
)
from taskq.exceptions import ActorConfigDriftError, ActorConfigDriftList, QueueRetiringError
from taskq.obs import get_logger
from taskq.queue_retirement import QUEUE_RETIREMENT_LOCKS_SQL

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_SELECT_ACTOR_CONFIG_SQL = """
SELECT actor, max_concurrent, max_pending, queue, result_ttl, metadata,
       max_attempts, retry_kind
  FROM "{schema}".actor_config
 WHERE actor = ANY($1::text[])
""".strip()

# ── The upserts' shared body ────────────────────────────────────────────
# ONE INSERT…SELECT…unnest statement (the 14-position bind list included)
# with a ``{capacity_set}`` slot for the ``DO UPDATE SET`` clause's
# capacity assignments: all rendered statements below share this body,
# so their bind lists cannot drift. The slot is filled by token replacement
# (the house convention, never ``.format``): the body keeps ``{schema}``
# for the caller's ``.format(schema=schema)`` at the boot-time call.
#
# Its RETURNING projects PG 18's pre-update OLD row beside the NEW row it
# wrote. ``OLD.actor IS NULL`` is the authoritative created-vs-updated answer
# when a peer's startup races this one, and the OLD/NEW defaults are the
# authoritative change-warning values when that peer commits after our SELECT.
_ACTOR_CONFIG_UPSERT_BODY_SQL = (
    ACTOR_CONFIG_INSERT_SELECT_SQL
    + """
ON CONFLICT (actor) DO UPDATE SET
    metadata       = EXCLUDED.metadata,
{capacity_set}    default_priority = COALESCE(EXCLUDED.default_priority, actor_config.default_priority),
    actor_tags       = COALESCE(EXCLUDED.actor_tags, actor_config.actor_tags),
    max_attempts   = EXCLUDED.max_attempts,
    retry_kind     = EXCLUDED.retry_kind,
    updated_at     = clock_timestamp()
RETURNING (OLD.actor IS NULL) AS created, NEW.actor AS actor,
       NEW.queue AS queue,
       OLD.default_priority AS stored_default_priority,
       NEW.default_priority AS registered_default_priority,
       OLD.actor_tags AS stored_actor_tags,
       NEW.actor_tags AS registered_actor_tags
"""
)

# For the default ``capacity_owner="operator"`` face
# (``_OPERATOR_CAPACITY_SET`` / ``_UPSERT_ACTOR_CONFIG_SQL``),
# ``max_concurrent``, ``max_pending``, ``result_ttl``, and ``queue`` are
# deliberately absent from the ``DO UPDATE SET`` clause: Postgres leaves an
# unlisted column at its current value on conflict, so an existing row's
# capacity fields and queue assignment survive every subsequent startup
# untouched no matter what the ``@actor(...)`` literal says. Under
# ``capacity_owner="operator"``, capacity columns are only populated via the
# ``INSERT`` list (initial seeding) or ``taskq actor-config set`` (operator
# override). Under ``capacity_owner="code"`` the code-owned faces below
# converge every EXPLICITLY DECLARED capacity field on boot while leaving an
# omitted (``UNSET``) one at its stored value: ``result_ttl`` always converges
# (it is not tri-state), ``max_concurrent`` and ``max_pending`` converge when
# declared (including an explicit ``None``, which clears the column to SQL
# ``NULL``) and are absent from the ``DO UPDATE SET`` clause when omitted. The
# four independent ``(max_concurrent, max_pending)`` declaration states are
# four static statements, so each boot's SQL is a fixed string the smoke guard
# prepares, never a clause assembled from runtime booleans. The queue
# assignment stays operator-owned for both owners (written only via the
# ``INSERT`` list or ``taskq actor-config move-queue``), so a move stays
# durable across a rolling deploy: a worker still carrying the old literal
# boots, logs ``actor-config-queue-override``, and cannot flip the row back.
# ``metadata`` remains structural: it is always re-written from the
# registered value, which is safe because `sync_actor_config` has already
# raised (or the caller passed ``force=True``) for metadata drift before
# this statement runs.
# ``max_attempts`` and ``retry_kind`` are the opposite family: code-owned
# on every boot, always re-written from the ``@actor(...)`` literal. They
# decide how many attempts a server-side fire gets and which retry family
# it belongs to (cron fires and the admin run-now build their EnqueueArgs
# from the stored row), so leaving them at the first-registration value
# hands every later fire a stale retry contract. No operator surface can
# write these columns (`taskq actor-config set` moves capacity, `move-queue`
# moves the queue, neither touches them), so a stored/registered
# disagreement can only be a changed code literal or an out-of-band hand
# edit; the code literal is the declaration of record and must win, and
# ``actor-config-retry-contract-change`` (emitted by `sync_actor_config`
# below) is what makes the win visible instead of silent.
#: The ``{capacity_set}`` slot fills, one per declared capacity combination:
#: the operator face assigns no capacity columns; each code-owned face assigns
#: ``result_ttl`` plus whichever of ``max_concurrent`` / ``max_pending`` the
#: declaration set, so an omitted (``UNSET``) column keeps its stored value (the
#: module's own render inputs — the smoke guard's ``_render_extra`` resolves
#: the slot from here, never a copy).
_OPERATOR_CAPACITY_SET: Final[str] = ""
_CODE_OWNED_RESULT_TTL_SET: Final[str] = "    result_ttl     = EXCLUDED.result_ttl,\n"
_CODE_OWNED_CAPACITY_SET: Final[str] = (
    "    max_concurrent = EXCLUDED.max_concurrent,\n    result_ttl     = EXCLUDED.result_ttl,\n"
)
_CODE_OWNED_MAX_PENDING_SET: Final[str] = (
    "    max_pending    = EXCLUDED.max_pending,\n    result_ttl     = EXCLUDED.result_ttl,\n"
)
_CODE_OWNED_CAPACITY_WITH_MAX_PENDING_SET: Final[str] = (
    "    max_concurrent = EXCLUDED.max_concurrent,\n"
    "    max_pending    = EXCLUDED.max_pending,\n"
    "    result_ttl     = EXCLUDED.result_ttl,\n"
)

_UPSERT_ACTOR_CONFIG_SQL = _ACTOR_CONFIG_UPSERT_BODY_SQL.replace(
    "{capacity_set}", _OPERATOR_CAPACITY_SET
).strip()

_UPSERT_CODE_OWNED_RESULT_TTL_SQL = _ACTOR_CONFIG_UPSERT_BODY_SQL.replace(
    "{capacity_set}", _CODE_OWNED_RESULT_TTL_SET
).strip()

_UPSERT_CODE_OWNED_CAPACITY_SQL = _ACTOR_CONFIG_UPSERT_BODY_SQL.replace(
    "{capacity_set}", _CODE_OWNED_CAPACITY_SET
).strip()

_UPSERT_CODE_OWNED_MAX_PENDING_SQL = _ACTOR_CONFIG_UPSERT_BODY_SQL.replace(
    "{capacity_set}", _CODE_OWNED_MAX_PENDING_SET
).strip()

_UPSERT_CODE_OWNED_CAPACITY_WITH_MAX_PENDING_SQL = _ACTOR_CONFIG_UPSERT_BODY_SQL.replace(
    "{capacity_set}", _CODE_OWNED_CAPACITY_WITH_MAX_PENDING_SET
).strip()

#: The code-owned upsert that matches a declaration's tri-states, keyed by
#: ``(max_concurrent declared, max_pending declared)``. Declared means the
#: literal was an ``int`` or an explicit ``None``; an omitted (``UNSET``)
#: column is absent from the statement's ``DO UPDATE SET`` and keeps its
#: stored value.
_CODE_OWNED_UPSERTS: Final[dict[tuple[bool, bool], str]] = {
    (False, False): _UPSERT_CODE_OWNED_RESULT_TTL_SQL,
    (True, False): _UPSERT_CODE_OWNED_CAPACITY_SQL,
    (False, True): _UPSERT_CODE_OWNED_MAX_PENDING_SQL,
    (True, True): _UPSERT_CODE_OWNED_CAPACITY_WITH_MAX_PENDING_SQL,
}


def _declared_capacity_face(cfg: ActorConfig) -> tuple[bool, bool]:
    """Which of *cfg*'s two tri-state capacity columns are declared."""
    return (
        not isinstance(cfg.max_concurrent, Unset),
        not isinstance(cfg.max_pending, Unset),
    )


def _upsert_sql_for(cfg: ActorConfig) -> str:
    """Select the static upsert statement for *cfg*'s owner and declared face."""
    if cfg.capacity_owner == CAPACITY_OWNER_CODE:
        return _CODE_OWNED_UPSERTS[_declared_capacity_face(cfg)]
    return _UPSERT_ACTOR_CONFIG_SQL


_STRUCTURAL_FIELDS = ("metadata",)


def capacity_field_diverges(registered_value: object, stored_value: object) -> bool:
    """Whether a capacity field's ``@actor(...)`` literal disagrees with its
    stored ``actor_config`` value, the single predicate every capacity
    -divergence surface in the codebase shares (`sync_actor_config`'s
    ``actor-config-capacity-override`` event below, and the boot-time
    ``actor-config-capacity-divergence`` line in ``worker/run.py``).

    An omitted declaration (:class:`~taskq.actor_config.Unset`) never
    diverges: omitting ``max_concurrent`` or ``max_pending`` preserves the
    stored value and emits no drift log. Otherwise plain symmetric inequality
    applies, so explicit ``None`` against a stored numeric cap reports
    divergence identically to the reverse.
    """
    if isinstance(registered_value, Unset):
        return False
    return registered_value != stored_value


async def read_stored_queue_assignments(
    conn: ConnLike,
    actors: Sequence[str],
    *,
    schema: str = "taskq",
) -> dict[str, str]:
    """Return ``{actor: queue}`` for the stored ``actor_config`` rows.

    The stored assignment, not the ``@actor(queue=...)`` literal, is what
    routes a job: the cron leader fires onto it and every re-pend follows
    it, and `taskq actor-config move-queue` rewrites it without touching
    any code. Actors with no row yet are absent from the mapping, their
    literal is what the first sync will seed.

    Never raises on a connection that cannot answer schema questions: the
    boot path's duck-typed pool stubs return no rows, which degrades to
    "no stored assignments known" rather than a boot failure, matching
    the pending-migration guard's own degradation convention.
    """
    require_schema(schema)
    if not actors:
        return {}
    rows = await conn.fetch(_SELECT_ACTOR_CONFIG_SQL.format(schema=schema), list(actors))
    return {row["actor"]: row["queue"] for row in rows}


async def sync_actor_config(
    conn: ConnLike,
    actor_configs: Sequence[ActorConfig],
    *,
    force: bool = False,
    schema: str = "taskq",
) -> None:
    """Populate `{schema}.actor_config` rows at worker startup.

    Two-phase write:
      1. SELECT existing rows for the registered actors.
      2. For each registered actor with a stored row, compare the
         registered value to the stored value field by field:

         - **Capacity fields** (``max_concurrent``, ``max_pending``,
           ``result_ttl``) under the default ``capacity_owner="operator"``
           are operator-owned once a row exists. A differing registered
           literal is logged at ``actor-config-capacity-override`` (info
           level, this is an expected operator override, not a bug) and never
           raises; an omitted ``max_concurrent`` or ``max_pending`` (``UNSET``)
           never diverges and emits no override log. The stored values are left untouched by the
           operator UPSERT below.
         - **The queue assignment** is likewise operator-owned once a row
           exists (moved by `taskq actor-config move-queue`): a differing
           literal is logged at ``actor-config-queue-override`` (warning
           level, cron fires follow the stored queue while producers
           enqueue by their own literal, so the disagreement is real drift
           to surface) and never raises. This is the rolling-deploy window
           of a queue move: old-literal and new-literal workers both boot,
           and the UPSERT below preserves the stored assignment so a stale
           literal cannot undo the move.
         - **Metadata** still raises: one ``ActorConfigDriftError`` per
           differing field, collected into ``ActorConfigDriftList`` and
           raised unless ``force=True``. With ``force=True`` the mismatch
           is logged at ``actor-config-drift-overwrite`` (error level) and
           the UPSERT overwrites the stored value.
         - **The retry contract** (``max_attempts``, ``retry_kind``) is
           code-owned: a differing registered literal is logged at
           ``actor-config-retry-contract-change`` (warning level) and the
           UPSERT below overwrites the stored pair with the registered
           value. These columns decide the retry behaviour of every
           server-side fire (cron fires and the admin run-now build their
           ``EnqueueArgs`` from the stored row), so the declaration of
           record must win on every boot, and no operator surface can
           write them.
         - **The declared enqueue defaults** (``default_priority``,
           ``actor_tags``) are code-owned the same way, independently of
           ``capacity_owner``: the UPSERT writes them from the registered
           value whenever it declares one (``0`` and ``()`` included), so a
           code change converges the stored row on the next boot. A carrier
           that declares neither (``None``, the synthetic workflow sub-job
           shape) leaves the stored value untouched. The write's OLD/NEW
           projection logs ``actor-config-defaults-change`` (warning level)
           when it actually changes a non-NULL stored value; the initial
           backfill of an unsynced (``NULL``) row is silent.
         - **A ``capacity_owner="code"`` actor's** declared capacity joins
           the retry contract's family: ``result_ttl`` always converges on
           boot, and ``max_concurrent`` / ``max_pending`` converge whenever
           explicitly declared (numeric ``N`` writes ``N``; explicit ``None``
           clears the stored column to SQL ``NULL``), while an omitted
           ``max_concurrent`` or ``max_pending`` (``UNSET``) preserves
           whatever value is currently stored without emitting a drift log.
           Each converging mismatch is logged at
           ``actor-config-capacity-code-change`` (warning level). The queue
           assignment stays operator-owned for both owners.
      3. Sort registered rows globally by ``actor`` (codepoint /
         ``COLLATE "C"`` order) and group consecutive runs that share an
         upsert statement inside the same transaction, so concurrent
         single-statement boots acquire ``actor_config`` row locks in one
         total order without deadlocking while homogeneous fleets still run
         a single statement. A mixed-owner boot split into multiple
         statements is the documented lock-order boundary: an earlier
         statement's trigger-level queue locks precede the next statement's
         actor row and assignment locks.

         - **Operator-owned actors** run ``_UPSERT_ACTOR_CONFIG_SQL`` (omits
           ``max_concurrent``, ``max_pending``, ``result_ttl``, and ``queue``
           from ``DO UPDATE SET`` so existing capacity and queue values
           survive untouched; ``UNSET`` binds SQL ``NULL`` on initial
           insert).
         - **Code-owned actors** run the one statement matching their
           declaration's tri-states (``_CODE_OWNED_UPSERTS``): every face
           assigns ``result_ttl``, and ``max_concurrent`` /
           ``max_pending`` are added to ``DO UPDATE SET`` only when explicitly
           declared. So an omitted cap leaves the stored column
           untouched while an explicit ``N`` or ``None`` rewrites it.

         With no code-owned actors, only the operator statement runs.

    The upserts report their own outcome: ``RETURNING (OLD.actor IS
    NULL) AS created`` projects PG 18's pre-update row beside the row it
    wrote, so the ``actor-config-synced`` line carries the exact
    created-vs-updated split (``created_count``, ``updated_count``,
    ``created_actors``) of the boot that produced it — including when
    another worker's startup races this one and the SELECT above saw no
    row that the upsert then updated. The same projection carries
    ``NEW.queue``, so the boot knows exactly which queues its CREATED
    assignments landed on and fences them against retirement after the
    upsert (see the post-upsert check): the sorted upsert acquires the
    ``actor_config`` row locks in one total order — with no subset
    pre-lock, which would invert against a peer boot's sorted upsert —
    and the created queues' shared lifecycle locks follow it, the same
    row-then-advisory order every writer takes.

    Both phases run inside a single ``async with conn.transaction():``
    block so the drift checks and their writes commit or roll back
    together. A peer can still commit between the SELECT and UPSERT;
    ``RETURNING OLD.actor`` is what classifies that outcome correctly.
    The empty-actor-list case is a no-op.
    """
    require_schema(schema)

    count = len(actor_configs)
    logger.info(
        "actor-config-sync-start",
        count=count,
        force=force,
    )

    if count == 0:
        return

    async with conn.transaction():
        actor_names = [cfg.actor for cfg in actor_configs]

        rows = await conn.fetch(
            _SELECT_ACTOR_CONFIG_SQL.format(schema=schema),
            actor_names,
        )

        stored: dict[str, asyncpg.Record] = {}
        for row in rows:
            stored[row["actor"]] = row

        # Serialize assignment with retirement for the assignments this
        # boot CREATES (see the post-upsert check below): a queue already
        # retired refuses the new assignment instead of accepting one after
        # retirement's guard completed. An already-existing actor keeps its
        # stored assignment (the upsert's conflict arm never writes queue),
        # so it is not re-checked: refusing an existing worker's boot would
        # only hinder draining the retiring queue it is still assigned to.
        # The upsert itself establishes the actor_config row-lock order:
        # every boot processes its actors in one global ascending order
        # (COLLATE "C"), so concurrent boots — including one whose actor set
        # mixes new and existing rows — lock the rows in the same order and
        # cannot deadlock. There is deliberately NO pre-upsert
        # SELECT ... FOR UPDATE on the existing subset: a subset pre-lock
        # would hold the EXISTING actors' row locks while the upsert goes
        # on to request the NEW actors' rows, inverting against a peer
        # boot's sorted upsert whenever a peer commits a lower-sorting new
        # actor between the read and the upsert.

        drifts: list[ActorConfigDriftError] = []

        for cfg in actor_configs:
            stored_row = stored.get(cfg.actor)
            if stored_row is None:
                continue

            stored_metadata: dict[str, object] = loads(stored_row["metadata"])
            # Compare the document the declaration persists, not its pre-JSON
            # Python shape: tuples, datetimes and UUIDs normalize on storage.
            registered_metadata: dict[str, object] = normalize_jsonb_value(cfg.metadata)

            # One source of truth: the comparison loop walks ``CAPACITY_FIELDS``
            # and reads the stored side from the same field name, so a field
            # added to the tuple cannot silently miss its stored value (the
            # SELECT's projection is the one remaining, deliberate,
            # dependency).
            for field in CAPACITY_FIELDS:
                registered_value = getattr(cfg, field)
                stored_value = stored_row[field]
                if capacity_field_diverges(registered_value, stored_value):
                    if cfg.capacity_owner == CAPACITY_OWNER_CODE:
                        # A diverging capacity field of a code-owned actor is
                        # one the upsert's SET clause is about to rewrite:
                        # ``result_ttl`` always converges, and a tri-state field
                        # only diverges when it was explicitly declared (an
                        # omitted one never gets here). Warning, never silent:
                        # the stored capacity is about to change by code, the
                        # same visibility the retry contract's own change event
                        # carries.
                        logger.warning(
                            "actor-config-capacity-code-change",
                            actor=cfg.actor,
                            field=field,
                            registered=registered_value,
                            stored=stored_value,
                        )
                    else:
                        logger.info(
                            "actor-config-capacity-override",
                            actor=cfg.actor,
                            field=field,
                            registered=registered_value,
                            stored=stored_value,
                        )

            if cfg.queue != stored_row["queue"]:
                # Warning, never an error: this is either the rolling-deploy
                # window of `taskq actor-config move-queue` (stored row
                # moved, this process's literal not yet redeployed, or the
                # reverse) or a literal that has not followed the fleet's
                # assignment. The stored queue routes the cron leader's
                # fires; producers enqueue by their own literal, so the
                # disagreement is real drift to surface, but refusing boot
                # here is exactly what made a queue move need lockstep
                # coordination. The newest assignment (the stored row)
                # wins, and the upsert below preserves it.
                logger.warning(
                    "actor-config-queue-override",
                    actor=cfg.actor,
                    registered=cfg.queue,
                    stored=stored_row["queue"],
                )

            retry_contract_values: dict[str, object] = {
                "max_attempts": stored_row["max_attempts"],
                "retry_kind": stored_row["retry_kind"],
            }
            registered_retry_contract: dict[str, object] = {
                "max_attempts": cfg.max_attempts,
                "retry_kind": cfg.retry_kind,
            }
            if retry_contract_values != registered_retry_contract:
                # Warning, never an error: max_attempts/retry_kind are
                # code-owned and the upsert below overwrites the stored
                # pair with the registered literal on every boot. No
                # operator surface can write these columns, so the stored
                # value differing means either the code literal changed
                # since the last registration or the row was edited
                # out-of-band; either way the stored retry contract is
                # about to change, and server-side fires (cron, admin
                # run-now) read this row, so the change is worth a line
                # in the log even though it is not drift to refuse.
                logger.warning(
                    "actor-config-retry-contract-change",
                    actor=cfg.actor,
                    registered=registered_retry_contract,
                    stored=retry_contract_values,
                )

            registered_structural_values: dict[str, dict[str, object]] = {
                "metadata": registered_metadata,
            }
            structural_values: dict[str, dict[str, object]] = {
                "metadata": stored_metadata,
            }
            for field in _STRUCTURAL_FIELDS:
                registered_value = registered_structural_values[field]
                stored_value = structural_values[field]
                if not jsonb_values_equal(registered_value, stored_value):
                    drift = ActorConfigDriftError(
                        actor=cfg.actor,
                        field=field,  # type: ignore[arg-type]  # Why: field iterates over _STRUCTURAL_FIELDS, a subset of ActorConfigDriftError's Literal; pyright cannot narrow str -> Literal across the loop variable.
                        registered=registered_value,
                        stored=stored_value,
                    )
                    drifts.append(drift)
                    if force:
                        logger.error(
                            "actor-config-drift-overwrite",
                            actor=cfg.actor,
                            field=field,
                            registered=registered_value,
                            stored=stored_value,
                        )

        if drifts and not force:
            raise ActorConfigDriftList(tuple(drifts))

        created_actors: list[str] = []
        updated_actors: list[str] = []
        created_queues: set[str] = set()

        async def _upsert(statements: list[tuple[str, list[ActorConfig]]]) -> None:
            """Execute consecutive same-statement runs in global ascending
            ``actor`` (``COLLATE "C"``) order so concurrent boots acquire
            ``actor_config`` row locks in one consistent order and cannot
            deadlock across mixed-version rolling deploys.

            Each statement reports every row it wrote, and ``created`` is
            the statement's own verdict on that row (see the shared body's
            ``RETURNING``), so the created/updated split stays exact when
            another worker's startup races this one. ``NEW.queue`` rides
            the same projection so the created rows name the queue whose
            lifecycle the post-upsert check below must fence.
            """
            for sql, configs in statements:
                if not configs:
                    continue
                # UNSET never reaches asyncpg: it becomes SQL NULL on initial
                # INSERT, and on conflict a statement whose SET clause omits
                # the column leaves the stored value untouched.
                mc_array: list[int | None] = [
                    None if isinstance(cfg.max_concurrent, Unset) else cfg.max_concurrent
                    for cfg in configs
                ]
                mp_array: list[int | None] = [
                    None if isinstance(cfg.max_pending, Unset) else cfg.max_pending
                    for cfg in configs
                ]
                queue_array: list[str] = [cfg.queue for cfg in configs]
                result_ttl_array: list[float | None] = [cfg.result_ttl for cfg in configs]
                metadata_array: list[str] = [dumps_jsonb_str(cfg.metadata) for cfg in configs]
                # The declared retry curve: seeded on first create, so
                # cron fires and the admin run-now re-pend on the curve
                # the actor declared instead of the EnqueueArgs defaults.
                base_array: list[timedelta | None] = [cfg.retry_base for cfg in configs]
                cap_array: list[timedelta | None] = [cfg.retry_cap for cfg in configs]
                backoff_array: list[str | None] = [cfg.retry_backoff for cfg in configs]
                jitter_array: list[float | None] = [cfg.retry_jitter for cfg in configs]
                # The declared retry contract: code-owned, rewritten on
                # every boot (see the upsert SQL comment for why this
                # family differs from capacity under the default owner).
                attempts_array: list[int] = [cfg.max_attempts for cfg in configs]
                kind_array: list[str] = [cfg.retry_kind for cfg in configs]
                # The declared enqueue defaults: rewritten on every boot
                # (COALESCE keeps a stored value when the carrier declares
                # none), tags through the shared JSON transit encoder.
                priority_array: list[int | None] = [cfg.default_priority for cfg in configs]
                tags_array: list[str | None] = [
                    encode_actor_tags_json(cfg.actor_tags) for cfg in configs
                ]
                names_array: list[str] = [cfg.actor for cfg in configs]
                run_arrays: tuple[object, ...] = (
                    names_array,
                    mc_array,
                    mp_array,
                    queue_array,
                    result_ttl_array,
                    metadata_array,
                    base_array,
                    cap_array,
                    backoff_array,
                    jitter_array,
                    attempts_array,
                    kind_array,
                    priority_array,
                    tags_array,
                )
                rows = await conn.fetch(sql.format(schema=schema), *run_arrays)
                declared_default_actors = {
                    cfg.actor
                    for cfg in configs
                    if cfg.default_priority is not None or cfg.actor_tags is not None
                }
                for row in rows:
                    if row["created"]:
                        created_actors.append(row["actor"])
                        created_queues.add(cast("str", row["queue"]))
                    else:
                        updated_actors.append(row["actor"])
                    if row["actor"] not in declared_default_actors:
                        continue
                    # The SELECT above can be stale when another boot commits
                    # between it and this UPSERT. OLD/NEW describe the row this
                    # statement actually replaced and wrote, so a concurrent
                    # backfill warns only for the later non-NULL change and a
                    # boot that converges behind its peer does not warn twice.
                    registered_tags = (
                        None
                        if row["registered_actor_tags"] is None
                        else tuple(row["registered_actor_tags"])
                    )
                    stored_tags = (
                        None
                        if row["stored_actor_tags"] is None
                        else tuple(row["stored_actor_tags"])
                    )
                    actual_defaults: tuple[tuple[str, object, object], ...] = (
                        (
                            "default_priority",
                            row["registered_default_priority"],
                            row["stored_default_priority"],
                        ),
                        ("actor_tags", registered_tags, stored_tags),
                    )
                    for field, registered_value, stored_value in actual_defaults:
                        if (
                            registered_value is not None
                            and stored_value is not None
                            and registered_value != stored_value
                        ):
                            logger.warning(
                                "actor-config-defaults-change",
                                actor=row["actor"],
                                field=field,
                                registered=registered_value,
                                stored=stored_value,
                            )

        # Sort globally by actor name (UTF-8 codepoint order = PG COLLATE "C")
        # and batch only consecutive runs with the same upsert statement so
        # concurrent rolling deploys lock actor_config rows in one total order.
        ordered_configs = sorted(actor_configs, key=lambda cfg: cfg.actor)
        statements: list[tuple[str, list[ActorConfig]]] = [
            (sql, list(group))
            for sql, group in itertools.groupby(ordered_configs, key=_upsert_sql_for)
        ]
        await _upsert(statements)

        if created_queues:
            # The created assignments' queues, fenced at the placement level:
            # the SHARED lifecycle locks (one batched statement, the global
            # hashtextextended order) are a zero-wait re-entrant no-op on a
            # 61_13+ schema — the upsert's INSERT statement trigger already
            # holds exactly these keys in exactly this order — and the real
            # pre-acquisition on a pre-61_13 schema, where no trigger fences
            # the placement. A retiring queue refuses the new assignment and
            # rolls the whole sync back; a retirement that started earlier
            # waits on the held shared locks and is read here committed.
            await conn.execute(QUEUE_RETIREMENT_LOCKS_SQL, schema, [], sorted(created_queues))
            created_list = sorted(created_queues)
            try:
                async with conn.transaction():
                    retiring_rows = await conn.fetch(
                        f'SELECT name, retiring_at FROM "{schema}".queues WHERE name = ANY($1)',  # noqa: S608  # Why: schema is require_schema-validated and double-quoted; the queue names are $1-bound.
                        created_list,
                    )
            except asyncpg.UndefinedColumnError:
                # A pre-01.00.61_02 schema has no retirement concept, so
                # every assignment is admissible.
                retiring_rows = []
            if await snapshot_isolated(conn):
                # The boot transaction's fixed snapshot can hide a retirement
                # that committed after it began and can equally show one a
                # committed unretire already cleared, so the committed-marker
                # probe decides instead, the fence trigger's own split.
                try:
                    retiring = await committed_retiring_queue(conn, created_list, schema=schema)
                except asyncpg.UndefinedTableError:
                    # Pre-01.00.61_03 schema: no marker to probe; the read
                    # above is the best fence that schema can offer.
                    retiring = next(
                        (row["name"] for row in retiring_rows if row["retiring_at"] is not None),
                        None,
                    )
                if retiring is not None:
                    raise QueueRetiringError(retiring)
            else:
                # READ COMMITTED: the read above is a fresh statement read
                # taken while holding each created queue's shared lifecycle
                # lock, so a retirement visible here is already committed.
                for row in retiring_rows:
                    if row["retiring_at"] is not None:
                        raise QueueRetiringError(row["name"])

    logger.info(
        "actor-config-synced",
        total_count=count,
        created_count=len(created_actors),
        updated_count=len(updated_actors),
        created_actors=sorted(created_actors),
    )
