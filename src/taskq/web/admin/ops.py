"""Schedules, rate-limits, and reservations admin pages."""

import asyncio
from collections.abc import Mapping, Sequence
from datetime import datetime
from functools import lru_cache
from typing import Any
from urllib.parse import quote_plus
from uuid import UUID

import asyncpg
import structlog
from asyncpg.exceptions import UndefinedColumnError, UndefinedTableError
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from jinja2 import Environment

from taskq._fire_policy import (
    ActorFireConfig,
    ActorFirePolicyLike,
    build_fire_enqueue_args,
    missing_fire_policy_fields,
)
from taskq.backend._protocol import JobId
from taskq.backend.clock import SystemClock
from taskq.constants import QUEUE_PARTITION_CONCURRENCY_PREFIX
from taskq.cron import (
    DST_STRATEGIES,
    DstStrategy,
    compute_next_fire_after,
    resolve_payload,
)
from taskq.exceptions import (
    BackpressureError,
    SingletonCollisionError,
    WorkflowRetryRequiredError,
)
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.web._pool import BoundedPool
from taskq.web.admin._audit import (
    ACTION_JOB_RETRY,
    ACTION_RATE_LIMIT_RESET,
    ACTION_SCHEDULE_DISABLE,
    ACTION_SCHEDULE_ENABLE,
    ACTION_SCHEDULE_RUN,
    ACTION_SCHEDULE_SKIP,
    TARGET_TYPE_JOB,
    TARGET_TYPE_RATE_LIMIT_BUCKET,
    TARGET_TYPE_SCHEDULE,
    record_admin_action,
    record_admin_action_safe,
)
from taskq.web.admin._constants import (
    _TERMINAL_STATUSES,  # pyright: ignore[reportPrivateUsage]  # Why: shared constants published by the admin constants module; private prefix scopes them within the admin package.
    parse_text_filter,
)
from taskq.web.admin._factory import (
    get_actor_fire_policies,
    get_admin_pool,
    get_backend,
    get_base_path,
    get_csrf_token,
    get_principal,
    get_realtime_ctx,
    get_redis_client,
    get_rl_registry,
    get_schema,
    get_settings,
    get_templates,
    require_actions_enabled,
    validate_csrf,
)
from taskq.web.admin._pool_backend import AdminMutationBackend
from taskq.web.admin._state import get_or_create_admin_runtime_state

logger = structlog.get_logger("taskq.web.admin.ops")

_last_schedule_run: dict[UUID, float] = {}
_SCHEDULE_RUN_COOLDOWN_SECONDS = 10.0

# Read-only pages with no filters cap their renders like the batches page
# and say so when the cap bites: a 50k-row table population must paginate
# the render, never drag every row of it out per page view.
_SCHEDULES_PAGE_SIZE = 200
_RATE_LIMITS_PAGE_SIZE = 200
_RESERVATIONS_PAGE_SIZE = 200
_HELD_SLOTS_PAGE_SIZE = 200

_SCHEDULES_SQL = (
    "SELECT id, actor, cron_expr, timezone, enabled, next_fire_at, "
    "last_fired_at, last_fire_error, consecutive_failures, metadata, "
    "overlap_policy "
    'FROM "{schema}".cron_schedules ORDER BY next_fire_at '
    f"LIMIT {_SCHEDULES_PAGE_SIZE}"
)

_SCHEDULE_ENABLE_SQL = (
    'UPDATE "{schema}".cron_schedules '
    "SET enabled = true, consecutive_failures = 0, last_fire_error = NULL, "
    "disabled_by = NULL "
    "WHERE id = $1"
)

# A disable from the admin UI is operator intent: the ownership marker is
# what keeps the worker's startup registration pass from ever reverting it.
_SCHEDULE_DISABLE_SQL = (
    "UPDATE \"{schema}\".cron_schedules SET enabled = false, disabled_by = 'operator' WHERE id = $1"
)

# Lock the row in the skip transaction so a concurrent update_schedule or
# converge_schedule timing change cannot commit between read and write.
_SCHEDULE_FETCH_FOR_SKIP_SQL = (
    "SELECT cron_expr, timezone, dst_strategy, next_fire_at, clock_timestamp() AS db_now "
    'FROM "{schema}".cron_schedules WHERE id = $1 FOR UPDATE'
)

_SCHEDULE_SKIP_SQL = 'UPDATE "{schema}".cron_schedules SET next_fire_at = $2 WHERE id = $1'

_SCHEDULE_FETCH_FOR_RUN_SQL = (
    'SELECT actor, payload_factory, enabled, metadata FROM "{schema}".cron_schedules WHERE id = $1'
)

_ACTOR_CONFIG_SQL = (
    "SELECT queue, max_attempts, retry_kind, max_pending, retry_base, retry_cap, "
    "retry_backoff, retry_jitter, result_ttl, default_priority, actor_tags "
    'FROM "{schema}".actor_config WHERE actor = $1'
)

_RATE_LIMITS_SQL = (
    "SELECT bucket_name, kind, state, updated_at "
    'FROM "{schema}".rate_limit_buckets ORDER BY bucket_name '
    f"LIMIT {_RATE_LIMITS_PAGE_SIZE}"
)


def _not_a_partition_bucket(alias: str) -> str:
    """Predicate keeping the dynamic per-partition tenant buckets off a page.

    Admission materialises one bucket per admitted fairness key and reconciles
    them on its own lazy path, so the namespace is high-cardinality and grows
    with tenants, not with configuration. This legacy page lists configured and
    operator-declared reservations only; the partitions have their own bounded
    listing on the queue pages. The prefix and its length come from the owning
    constant, so the predicate cannot drift from the namespace it excludes.

    The same predicate is reservation_slots_non_partition_idx's partial
    predicate: spelling it here is what lets both reservations statements seek
    the declared rows instead of walking (and discarding) the partition rows,
    so a change to this predicate belongs with that migration.
    """
    return (
        f"left({alias}.bucket_name, {len(QUEUE_PARTITION_CONCURRENCY_PREFIX)}) "
        f"<> '{QUEUE_PARTITION_CONCURRENCY_PREFIX}'"
    )


_RESERVATIONS_SQL = (
    "SELECT bucket_name, "
    # Match ConcurrencyReservation.peek()'s drain accounting: a free draining
    # row is retired capacity, so it counts as held rather than acquirable free.
    "count(*) FILTER (WHERE job_id IS NOT NULL OR draining) AS held_count, "
    "count(*) FILTER (WHERE job_id IS NULL AND NOT draining) AS free_count, "
    "count(*) AS total_slots "
    'FROM "{schema}".reservation_slots '
    # The per-partition tenant buckets are excluded here: they are dynamic and
    # high-cardinality, and listing them would crowd the queue caps and
    # user-declared reservations this page exists for off its bounded page.
    f"WHERE {_not_a_partition_bucket('reservation_slots')} "
    "GROUP BY bucket_name ORDER BY bucket_name "
    f"LIMIT {_RESERVATIONS_PAGE_SIZE}"
)

_HELD_SLOTS_SQL = (
    # A run-coupled hold (``job_id`` = the run's root, no worker, no lease) is a
    # whole workflow run's exclusion, so the page names WHAT it holds: the run's
    # workflow and root status come off the root row, and ``acquired_at`` is the
    # hold's own lifecycle stamp. The LEFT JOIN's ``held_by_worker_id IS NULL``
    # is what keeps the ordinary worker-leased rows rendering as they always did
    # (a worker-held slot belongs to a job lease; its ``job_id`` is no run).
    "SELECT rs.bucket_name, rs.slot_index, rs.job_id, rs.held_by_worker_id, "
    "rs.lease_expires_at, rs.acquired_at, "
    "r.metadata->>'workflow' AS workflow, r.status::text AS root_status "
    'FROM "{schema}".reservation_slots rs '
    'LEFT JOIN "{schema}".jobs r '
    "ON r.id = rs.job_id AND rs.held_by_worker_id IS NULL AND rs.lease_expires_at IS NULL "
    "WHERE rs.job_id IS NOT NULL "
    # The same partition-namespace exclusion as the bucket summary above: a
    # held slot of a tenant partition belongs to the queue pages, not here.
    f"AND {_not_a_partition_bucket('rs')} "
    "ORDER BY rs.bucket_name, rs.slot_index "
    f"LIMIT {_HELD_SLOTS_PAGE_SIZE}"
)

# Log-frame escapes for caller-controlled text. A raw control character in a
# structlog event value forges a whole subsequent line under any
# line-oriented renderer (console/KV), corrupting log parsing and alerting ,
# so a URL-controlled field is escaped before it reaches an event, never
# passed through verbatim. \n/\r/\t keep their letter escapes for
# readability; every other C0 control and del renders as its hex escape.
_LOG_CONTROL_ESCAPES: dict[int, str] = {
    **{c: f"\\x{c:02x}" for c in range(0x20)},
    0x7F: "\\x7f",
    ord("\n"): "\\n",
    ord("\r"): "\\r",
    ord("\t"): "\\t",
}


def _log_safe_text(value: str) -> str:
    """Escape control characters so a caller-controlled value cannot forge log lines."""
    return value.translate(_LOG_CONTROL_ESCAPES)


@lru_cache(maxsize=8)
def _rl_settings_for_schema(schema: str) -> WorkerSettings:
    """The rate-limit store delegates' settings view, built once per schema.

    ``RateLimitRegistry.peek_all`` / ``reset`` only read ``schema_name`` from
    *settings* (their backend round trips are bounded by ``admin_acquire_timeout``
    passed via ``timeout=``). Caching on *schema* avoids per-request settings
    validation and dotenv cascade disk reads.
    """
    return WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": schema})


async def _fetch_redis_rl_state(
    redis_client: Any,
    schema: str,
    names: Sequence[tuple[str, str]],
    *,
    read_timeout: float,
) -> dict[str, dict[str, str]] | None:
    """Fetch live Redis state for registered rate-limit primitives.

    *names* is a list of ``(bucket_name, kind)`` tuples where kind is
    ``"token_bucket"``, ``"sliding_window_log"``, or ``"sliding_window_gcra"``.
    Redis keys follow the conventions:

    * Token bucket:     ``taskq:{schema}:rl:tb:{name}``   (HGETALL)
    * Sliding window log: ``taskq:{schema}:sw:{name}``    (ZCARD for count)
    * Sliding window GCRA: ``taskq:{schema}:sw_gcra:{name}`` (GET for TAT)

    All reads run in one Redis pipeline, a single round trip for every
    bucket. The name set is unbounded by construction (the page unions the
    in-process registry with every ``rate_limit_buckets`` PG row, and keyed
    buckets accumulate there forever), so one awaited call per name made
    the request handler take O(names) sequential round trips on a page the
    admin UI re-polls, the per-row-round-trip shape.

    The one round trip is bounded by *read_timeout* (``TASKQ_ADMIN_ACQUIRE_TIMEOUT``):
    a black-holed broker degrades the page after that long instead of
    hanging the request. Returns ``None`` on any Redis failure - the
    timeout included - so the caller can degrade visibly (the failure is
    logged here as ``redis-rl-fetch-failed`` with its ``error_type``, and
    the page reports the degradation). An unknown *kind* raises
    :class:`ValueError` instead: that
    is a caller bug (the registry only emits the three kinds), and the
    degrade-to-None path exists for the transport being down, swallowing
    the validation failure would convert a loud programming error into a
    silent whole-page degrade.
    """
    if redis_client is None:
        return None
    if not names:
        return {}
    # The kind check runs while the pipeline is built, outside the
    # degrade-to-None guard: queuing the commands is client-side (the
    # first Redis call is pipe.execute() inside the guard), so an unknown
    # kind fails loudly before any round trip.
    pipe = redis_client.pipeline()
    for name, kind in names:
        if kind == "token_bucket":
            pipe.hgetall(f"taskq:{schema}:rl:tb:{{{name}}}")
        elif kind == "sliding_window_gcra":
            pipe.get(f"taskq:{schema}:sw_gcra:{{{name}}}")
        elif kind == "sliding_window_log":
            pipe.zcard(f"taskq:{schema}:sw:{{{name}}}")
        else:
            raise ValueError(f"unknown rate-limit kind: {kind!r}")
    try:
        raw_results: list[Any] = await asyncio.wait_for(pipe.execute(), timeout=read_timeout)

        result: dict[str, dict[str, str]] = {}
        for (name, kind), raw in zip(names, raw_results, strict=True):
            if kind == "token_bucket" and raw:
                decoded: dict[str, str] = {}
                for k, v in raw.items() if isinstance(raw, dict) else raw:  # pyright: ignore[reportUnknownVariableType]  # Why: redis-py hgetall return type is untyped in the stub; isinstance narrowing at runtime ensures correct types.
                    kk = k.decode() if isinstance(k, bytes) else str(k)  # pyright: ignore[reportUnknownArgumentType]  # Why: redis-py key type is untyped in the stub; isinstance narrowing ensures correct str conversion.
                    vv = v.decode() if isinstance(v, bytes) else str(v)  # pyright: ignore[reportUnknownArgumentType]  # Why: redis-py value type is untyped in the stub; isinstance narrowing at runtime ensures correct str conversion.
                    decoded[kk] = vv
                if decoded:
                    result[name] = decoded
            elif kind == "sliding_window_gcra" and raw is not None:
                tat_str = raw.decode() if isinstance(raw, bytes) else str(raw)
                result[name] = {"tat": tat_str}
            elif kind == "sliding_window_log" and raw is not None and raw > 0:
                result[name] = {"count": str(raw)}
        return result
    except Exception as exc:
        logger.warning(
            "redis-rl-fetch-failed",
            error_type=type(exc).__name__,
            error=str(exc),
            buckets=len(names),
            read_timeout=read_timeout,
        )
        return None


def register(router: APIRouter) -> None:
    """Attach schedules, rate-limits, and reservations routes to *router*."""

    @router.get("/schedules", response_class=HTMLResponse)
    async def schedules_page(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        error: str | None = None,
        csrf_token: str = Depends(get_csrf_token),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        backend: AdminMutationBackend | None = Depends(get_backend),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        schedules_sql = _SCHEDULES_SQL.format(schema=schema)

        cron_installed = True
        rows: list[asyncpg.Record] = []
        async with pool.acquire() as conn:
            try:
                rows = await conn.fetch(schedules_sql)
            except (UndefinedTableError, UndefinedColumnError):
                logger.debug("cron-schedules-table-missing")
                cron_installed = False

        schedules = [dict(r) for r in rows]
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("schedules.html").render(
            schedules=schedules,
            cron_installed=cron_installed,
            notice_text="cron scheduling not installed, run taskq migrate up to enable",
            error=error,
            truncated=len(rows) == _SCHEDULES_PAGE_SIZE,
            page_size=_SCHEDULES_PAGE_SIZE,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
            csrf_token=csrf_token,
            admin_actions_enabled=settings.admin_actions_enabled,
            backend_configured=backend is not None,
        )
        return HTMLResponse(content=html)

    @router.post("/schedules/{schedule_id}/enable")
    async def schedule_enable(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        schedule_id: UUID,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        enable_sql = _SCHEDULE_ENABLE_SQL.format(schema=schema)

        async with pool.acquire() as conn:
            try:
                # one transaction for the mutation and its audit row: a
                # schedule that flips enabled while its audit insert fails
                # (or the reverse) is exactly the unattributable-state
                # defect the audit trail exists to prevent. The 404 raises
                # inside the block, so "UPDATE 0" writes neither row.
                async with conn.transaction():
                    result = await conn.execute(enable_sql, schedule_id)
                    if result == "UPDATE 0":
                        raise HTTPException(status_code=404, detail="Schedule not found")
                    await record_admin_action(
                        conn,
                        schema=schema,
                        principal=principal,
                        action=ACTION_SCHEDULE_ENABLE,
                        target_type=TARGET_TYPE_SCHEDULE,
                        target_id=str(schedule_id),
                    )
            except UndefinedTableError:
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=cron+scheduling+not+installed",
                    status_code=303,
                )

        return RedirectResponse(url=f"{base_path}/schedules", status_code=303)

    @router.post("/schedules/{schedule_id}/disable")
    async def schedule_disable(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        schedule_id: UUID,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        disable_sql = _SCHEDULE_DISABLE_SQL.format(schema=schema)

        async with pool.acquire() as conn:
            try:
                # Same-transaction audit, same 404-raises-inside shape as
                # schedule_enable above.
                async with conn.transaction():
                    result = await conn.execute(disable_sql, schedule_id)
                    if result == "UPDATE 0":
                        raise HTTPException(status_code=404, detail="Schedule not found")
                    await record_admin_action(
                        conn,
                        schema=schema,
                        principal=principal,
                        action=ACTION_SCHEDULE_DISABLE,
                        target_type=TARGET_TYPE_SCHEDULE,
                        target_id=str(schedule_id),
                    )
            except UndefinedTableError:
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=cron+scheduling+not+installed",
                    status_code=303,
                )

        return RedirectResponse(url=f"{base_path}/schedules", status_code=303)

    @router.post("/schedules/{schedule_id}/skip")
    async def schedule_skip(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        schedule_id: UUID,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        fetch_sql = _SCHEDULE_FETCH_FOR_SKIP_SQL.format(schema=schema)
        skip_sql = _SCHEDULE_SKIP_SQL.format(schema=schema)

        async with pool.acquire() as conn:
            # one transaction around the read-modify-write and its audit
            # row: the skip is two statements against the same row, and
            # both plus the audit row commit together.
            try:
                async with conn.transaction():
                    row = await conn.fetchrow(fetch_sql, schedule_id)
                    if row is None:
                        raise HTTPException(status_code=404, detail="Schedule not found")

                    cron_expr: str = row["cron_expr"]
                    tz_name: str = row["timezone"]
                    current_next: datetime = row["next_fire_at"]
                    # Subscript, not .get(default): the fetch is contracted to
                    # provide this column, and a defaulting read is exactly what
                    # made the cron loop silently skip for 'allof' schedules
                    # whatever they stored (7d7e01c). The coercion mirrors
                    # cron_loop's: the column is check-constrained to the three
                    # strategies, this only guards a hand-edited row.
                    dst_strategy_raw: str = row["dst_strategy"]
                    dst_strategy: DstStrategy = (
                        dst_strategy_raw if dst_strategy_raw in DST_STRATEGIES else "skip"
                    )

                    # The advance-until-future test must run in the same clock
                    # domain that later decides the schedule is due: the cron loop
                    # fires on `next_fire_at <= clock_timestamp()` server-side, so
                    # comparing against this process's clock would let a skewed app
                    # clock write a `next_fire_at` that PG already considers past --
                    # firing immediately, which is the one outcome "skip" exists to
                    # prevent. Read from the same row fetch, so it costs no round
                    # trip.
                    db_now: datetime = row["db_now"]
                    new_next = compute_next_fire_after(
                        cron_expr, tz_name, current_next, dst_strategy=dst_strategy
                    )[0]
                    for _ in range(1000):
                        if new_next > db_now:
                            break
                        new_next = compute_next_fire_after(
                            cron_expr, tz_name, new_next, dst_strategy=dst_strategy
                        )[0]
                    else:
                        raise HTTPException(
                            status_code=400, detail="cron expression produces no future fire time"
                        )

                    await conn.execute(skip_sql, schedule_id, new_next)
                    await record_admin_action(
                        conn,
                        schema=schema,
                        principal=principal,
                        action=ACTION_SCHEDULE_SKIP,
                        target_type=TARGET_TYPE_SCHEDULE,
                        target_id=str(schedule_id),
                        detail={"next_fire_at": new_next.isoformat()},
                    )
            except UndefinedTableError:
                # The schedule fetch (or the audit INSERT) hit a schema the
                # migration has not reached: nothing commits, the operator
                # gets the same not-installed redirect as before.
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=cron+scheduling+not+installed",
                    status_code=303,
                )

        return RedirectResponse(url=f"{base_path}/schedules", status_code=303)

    @router.post("/schedules/{schedule_id}/run")
    async def schedule_run_now(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        schedule_id: UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        backend: AdminMutationBackend | None = Depends(get_backend),
        principal: Any = Depends(get_principal),
        settings: TaskQSettings = Depends(get_settings),
        fire_policies: Mapping[str, ActorFirePolicyLike] | None = Depends(get_actor_fire_policies),
    ) -> RedirectResponse:
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )

        now_ts = asyncio.get_running_loop().time()
        # Evict entries whose cooldown window has fully elapsed before the
        # check below. This map exists solely to enforce the per-schedule
        # cooldown, so an entry older than the window can never influence
        # any later decision: pruning it cannot lose a live entry (every
        # entry still inside its window is kept), while schedule rows are
        # created and deleted through this very UI and each row's run-now
        # click would otherwise leave a permanent UUID-keyed residue in
        # this process-lifetime dict (the slow-leak shape under schedule
        # churn). The eviction sweep rides the write path, the only path
        # that grows the map, so the steady-state size is bounded by the
        # number of distinct schedules clicked within one cooldown window.
        for sid, stamp in list(_last_schedule_run.items()):
            if now_ts - stamp >= _SCHEDULE_RUN_COOLDOWN_SECONDS:
                del _last_schedule_run[sid]
        last_run = _last_schedule_run.get(schedule_id)
        if last_run is not None and (now_ts - last_run) < _SCHEDULE_RUN_COOLDOWN_SECONDS:
            return RedirectResponse(
                url=f"{base_path}/schedules?error=schedule+run+on+cooldown",
                status_code=303,
            )
        _last_schedule_run[schedule_id] = now_ts

        fetch_sql = _SCHEDULE_FETCH_FOR_RUN_SQL.format(schema=schema)
        actor_config_sql = _ACTOR_CONFIG_SQL.format(schema=schema)

        async with pool.acquire() as conn:
            try:
                row = await conn.fetchrow(fetch_sql, schedule_id)
            except UndefinedTableError:
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=cron+scheduling+not+installed",
                    status_code=303,
                )
            if row is None:
                raise HTTPException(status_code=404, detail="Schedule not found")

            enabled: bool = row["enabled"]
            if not enabled:
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=schedule+is+disabled",
                    status_code=303,
                )

            actor: str = row["actor"]
            payload_factory: str | None = row["payload_factory"]
            raw_metadata: object = row["metadata"]

            payload: dict[str, object]
            try:
                payload = await resolve_payload(
                    payload_factory,
                    raw_metadata,
                    timeout_s=settings.cron_payload_factory_timeout,
                )
            except TypeError:
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=factory+returned+unexpected+type",
                    status_code=303,
                )
            except Exception:
                logger.warning("schedule-run-payload-error", exc_info=True)
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=payload+factory+error",
                    status_code=303,
                )

            ac_row = await conn.fetchrow(actor_config_sql, actor)
            if ac_row is None:
                return RedirectResponse(
                    url=f"{base_path}/schedules?error=actor+{quote_plus(actor)}+not+configured",
                    status_code=303,
                )

            # The neutral builder the cron tick uses: same stored-row
            # precedence, same declared fire defaults, so the two
            # server-side fire paths cannot drift. Without the policy
            # mapping the fire uses the stored row alone. A normal
            # setup_admin_state call publishes the namespaced None and the
            # factory's startup warning owns that disclosure. Legacy manual
            # wiring has no namespaced key and can supply its Backend only
            # through app.state.backend, which the factory cannot see; its
            # first fire for the actor must disclose the gap here instead.
            config = ActorFireConfig(
                queue=ac_row["queue"],
                max_attempts=ac_row["max_attempts"],
                retry_kind=ac_row["retry_kind"],
                max_pending=ac_row["max_pending"],
                retry_base=ac_row["retry_base"],
                retry_cap=ac_row["retry_cap"],
                retry_backoff=ac_row["retry_backoff"],
                retry_jitter=ac_row["retry_jitter"],
                result_ttl_seconds=ac_row["result_ttl"],
                default_priority=ac_row["default_priority"],
                # asyncpg hands a text[] back as a list; the fire contract
                # carries an immutable tuple, and a NULL column stays NULL.
                actor_tags=(
                    tuple(ac_row["actor_tags"]) if ac_row["actor_tags"] is not None else None
                ),
            )
            policy = fire_policies.get(actor) if fire_policies is not None else None
            # Per-app run-now fire-policy disclosures: each (kind, actor) pair
            # warns once for the app serving this request, never per request,
            # so an operator re-triggering a schedule never re-logs the same
            # gap. The latch lives on the app's runtime state rather than this
            # router's closure, so apps sharing one compiled router keep
            # independent disclosures. Bounded by construction -- both entries
            # for a given actor require an actor_config row the handler
            # already fetched.
            fire_policy_gaps_warned = get_or_create_admin_runtime_state(
                request.app.state
            ).fire_policy_gaps_warned
            if policy is None:
                mapping_otherwise_unannounced = fire_policies is not None or not hasattr(
                    request.app.state, "taskq_actor_fire_policies"
                )
                if (
                    mapping_otherwise_unannounced
                    and ("missing-policy", actor) not in fire_policy_gaps_warned
                ):
                    fire_policy_gaps_warned.add(("missing-policy", actor))
                    logger.warning(
                        "schedule-run-missing-fire-policy",
                        actor=_log_safe_text(actor),
                        detail=(
                            "no fire policy is available for this actor (the "
                            "router's actor_fire_policies mapping is absent "
                            "or omits it), so the run-now fire uses the "
                            "stored actor_config row alone: no declared "
                            "singleton stamp or timeouts (stored priority and "
                            "tags still apply when the row carries them)"
                        ),
                        remedy=(
                            "project the actor's declaration into the "
                            "mapping: create_router(actor_fire_policies=...) "
                            "or AdminBlueprint.bind(actor_fire_policies=...)"
                        ),
                    )
            else:
                defaulted_fields = missing_fire_policy_fields(policy, config=config)
                if defaulted_fields and ("legacy-policy", actor) not in fire_policy_gaps_warned:
                    fire_policy_gaps_warned.add(("legacy-policy", actor))
                    logger.warning(
                        "schedule-run-legacy-fire-policy",
                        actor=_log_safe_text(actor),
                        defaulted_fields=list(defaulted_fields),
                        detail=(
                            "the supplied policy object omits these "
                            "fields; the fire keeps the enqueue "
                            "defaults for them"
                        ),
                        remedy=(
                            "project a full policy for the actor "
                            "(project_actor_fire_policy) so every "
                            "declared field reaches the fire"
                        ),
                    )
            args = build_fire_enqueue_args(
                actor=actor,
                payload=payload,
                config=config,
                policy=policy,
                # Why: "run now" is immediate, the server stamps and
                # decides, immune to app<->DB clock skew.
                scheduled_at=None,
                # Provenance parity with every other fire of a schedule (the
                # tick stamps the same key in _plan_fire): per-schedule
                # attribution and the allof twin-coverage walk scope jobs by
                # this key. The builder adds the actor's singleton flag.
                metadata={"cron_schedule_id": str(schedule_id)},
            )

        try:
            await backend.enqueue(args)
        except SingletonCollisionError:
            # before the BackpressureError arm: SingletonCollisionError is
            # its subclass, so the catch-all answered a live singleton job
            # with "actor X at max_pending cap" -- a factually wrong reason
            # shown to the operator deciding what to do next. The fire
            # refused nothing was written; name the real reason.
            return RedirectResponse(
                url=f"{base_path}/schedules?error=actor+{quote_plus(actor)}+has+an+active+singleton+job",
                status_code=303,
            )
        except BackpressureError:
            # The stored max_pending cap refused the fire: redirect with
            # the reason like the other preflight refusals above. The
            # operator pressed run-now during their own drain.
            return RedirectResponse(
                url=f"{base_path}/schedules?error=actor+{quote_plus(actor)}+at+max_pending+cap",
                status_code=303,
            )

        # Backend-mediated mutation: the enqueue has its own committed
        # transaction, so the audit row rides a separate checkout
        # (record_admin_action_safe degrades loudly if it cannot land).
        # The enqueued job id is the useful detail: the audit row is how
        # an orphan job on a queue is traced back to the operator who
        # pressed run-now.
        await record_admin_action_safe(
            pool,
            schema=schema,
            principal=principal,
            action=ACTION_SCHEDULE_RUN,
            target_type=TARGET_TYPE_SCHEDULE,
            target_id=str(schedule_id),
            detail={"enqueued_job_id": str(args.id)},
        )

        return RedirectResponse(url=f"{base_path}/schedules", status_code=303)

    @router.post("/jobs/{job_id}/retry")
    async def job_retry(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: UUID,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        backend: AdminMutationBackend | None = Depends(get_backend),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )

        # A job is retryable from every state ``Backend.retry_job`` accepts
        # as a source: every terminal status (see its docstring, an
        # operator re-run is "run this again", and that includes
        # 'succeeded' and 'abandoned', not just the failure statuses).
        # ``_TERMINAL_STATUSES`` (admin/_constants.py) is that same set ,
        # the list/detail pages already use it to mean "this job is done" ,
        # so this gate derives from it rather than hand-maintaining a
        # second, narrower copy that silently falls behind the backend's
        # actual contract.
        job = await backend.get(JobId(job_id))
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        if job.status not in _TERMINAL_STATUSES:
            raise HTTPException(status_code=409, detail="Job is not in a retryable state")

        # The read above is only a pre-check: the write's own guard is the
        # arbiter. A False means the row left a retryable state between the
        # two (a concurrent claim or transition won the race), the spent
        # attempt sits at the smallint ceiling, or the source already has a
        # redriven dead-letter episode (the redrive clone is the re-run), so
        # the write applied to nothing and the operator must hear conflict,
        # not success. A workflow graph node or `__flow__` root is a refusal
        # with an owner: the backend names the run and the retry door, and the
        # route reports it as the same conflict rather than a generic busy-row
        # 409.
        try:
            retried = await backend.retry_job(JobId(job_id))
        except WorkflowRetryRequiredError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None
        if not retried:
            raise HTTPException(status_code=409, detail="Job is not in a retryable state")

        # Backend-mediated mutation: retry_job committed its own
        # transaction, so the audit row rides a separate checkout
        # (record_admin_action_safe degrades loudly if it cannot land).
        await record_admin_action_safe(
            pool,
            schema=schema,
            principal=principal,
            action=ACTION_JOB_RETRY,
            target_type=TARGET_TYPE_JOB,
            target_id=str(job_id),
        )

        return RedirectResponse(url=f"{base_path}/jobs/{job_id}", status_code=303)

    @router.get("/rate-limits", response_class=HTMLResponse)
    async def rate_limits_page(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        redis_client: Any | None = Depends(get_redis_client),
        settings: Any = Depends(get_settings),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        csrf_token: str = Depends(get_csrf_token),
        rl_registry: RateLimitRegistry = Depends(get_rl_registry),
    ) -> HTMLResponse:
        from taskq.ratelimit.token_bucket import TokenBucket

        allow_reset = getattr(settings, "admin_ui_allow_rate_limit_reset", False)

        configured: list[dict[str, object]] = []
        redis_names: list[tuple[str, str]] = []

        for name, prim in sorted(rl_registry.rate_limits.items()):
            if isinstance(prim, TokenBucket):
                kind = "token_bucket"
                config_summary = f"capacity={prim.capacity}, refill={prim.refill_per_second}/s"
            elif hasattr(prim, "style") and hasattr(prim, "limit") and hasattr(prim, "window"):
                # Duck-type: SlidingWindow and any future rate-limit primitive
                # that exposes style/limit/window attributes.
                kind = f"sliding_window_{prim.style}"
                config_summary = f"limit={prim.limit}, window={prim.window}, style={prim.style}"
            else:
                kind = "unknown"
                config_summary = ""
            backend = prim.backend
            configured.append(
                {
                    "bucket_name": name,
                    "kind": kind,
                    "backend": backend,
                    "config_summary": config_summary,
                    # The reset route can only serve primitives this
                    # process's registry knows; a rendered Reset for a
                    # registry-absent bucket is a dead button (it 404s).
                    "in_registry": True,
                }
            )
            if backend in ("redis", "postgres"):
                redis_names.append((name, kind))

        rate_limits_sql = _RATE_LIMITS_SQL.format(schema=schema)

        ratelimit_installed = True
        rows: list[asyncpg.Record] = []
        async with pool.acquire() as conn:
            try:
                rows = await conn.fetch(rate_limits_sql)
            except UndefinedTableError:
                logger.debug("rate-limit-buckets-table-missing")
                ratelimit_installed = False

        pg_state: dict[str, dict[str, object]] = {}
        if ratelimit_installed:
            for r in rows:
                d = dict(r)
                pg_state[str(d["bucket_name"])] = d

        # Keyed buckets materialized after worker startup are published to
        # PG by the acquisition path; in a standalone admin process they
        # exist only as pg_state rows (the in-process registry never
        # dispatches jobs). Include them in the live-Redis fetch so their
        # per-key state (tokens / gcra tat) is visible too.
        redis_known = {name for name, _kind in redis_names}
        for pg_name, pg_row in pg_state.items():
            if pg_name in redis_known:
                continue
            pg_kind = pg_row["kind"]
            if pg_kind == "token_bucket":
                redis_names.append((pg_name, "token_bucket"))
            elif pg_kind == "gcra":
                redis_names.append((pg_name, "sliding_window_gcra"))

        # Attempt live peek for non-memory backends if dependencies are available.
        live_states: dict[str, object] = {}
        live_peek_error: str | None = None
        try:
            rl_settings = _rl_settings_for_schema(schema)
            clock = SystemClock()
            live_states_raw = await rl_registry.peek_all(
                redis_client=redis_client,
                pg_pool=pool.pool,
                clock=clock,
                settings=rl_settings,
                # The same bound every other backend wait on this page takes
                # (admin_acquire_timeout): each bucket's peek is a separate
                # broker round trip and the registry can hold
                # max_keyed_rate_limits keyed buckets, so an unbounded pass
                # parks the request on a black-holed broker. The TimeoutError
                # degrades the page exactly like any other peek failure.
                timeout=settings.admin_acquire_timeout,
            )
            for name, state in live_states_raw.items():
                d: dict[str, object] = {
                    "is_exhausted": state.is_exhausted,
                    "tokens_remaining": state.tokens_remaining,
                    "remaining": state.remaining,
                }
                if state.retry_after is not None:
                    d["retry_after_seconds"] = state.retry_after.total_seconds()
                if state.capacity is not None:
                    d["capacity"] = state.capacity
                if state.limit is not None:
                    d["limit"] = state.limit
                if state.window is not None:
                    d["window_seconds"] = state.window.total_seconds()
                if state.style is not None:
                    d["style"] = state.style
                if state.refill_per_second is not None:
                    d["refill_per_second"] = state.refill_per_second
                live_states[name] = d
        except Exception as exc:
            # The page still renders on PG state alone, but a bucket with no
            # live state must not read as a bucket with nothing in flight:
            # the failure is reported and the page says it is degraded.
            live_peek_error = type(exc).__name__
            logger.warning(
                "ratelimit-peek-all-failed",
                error_type=live_peek_error,
                error=str(exc),
                buckets=len(configured),
            )

        redis_available = False
        redis_configured = redis_client is not None
        redis_state: dict[str, dict[str, str]] | None = None

        if redis_configured:
            redis_available = True
            redis_state = await _fetch_redis_rl_state(
                redis_client, schema, redis_names, read_timeout=settings.admin_acquire_timeout
            )
            if redis_state is None:
                redis_available = False

        buckets: list[dict[str, object]] = []
        for entry in configured:
            name = str(entry["bucket_name"])
            merged: dict[str, object] = dict(entry)
            if name in pg_state:
                merged["pg_state"] = pg_state[name].get("state", "")
                merged["updated_at"] = pg_state[name].get("updated_at", "")
            if name in live_states:
                merged["live_state"] = live_states[name]
            buckets.append(merged)

        for name, pg_row in pg_state.items():
            if not any(str(b["bucket_name"]) == name for b in buckets):
                buckets.append(
                    {
                        "bucket_name": name,
                        "kind": pg_row["kind"],
                        "backend": "postgres",
                        "config_summary": "",
                        # Worker-published state only - the registry
                        # in this process has no primitive to reset.
                        "in_registry": False,
                        "pg_state": pg_row["state"],
                        "updated_at": pg_row["updated_at"],
                    }
                )

        has_memory_buckets = any(str(b["backend"]) == "memory" for b in buckets)
        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("rate_limits.html").render(
            allow_reset=allow_reset,
            buckets=buckets,
            csrf_token=csrf_token,
            ratelimit_installed=ratelimit_installed,
            notice_text="rate limiting not installed, run taskq migrate up to enable",
            live_states=live_states,
            redis_state=redis_state,
            redis_available=redis_available,
            redis_configured=redis_configured,
            live_peek_error=live_peek_error,
            has_memory_buckets=has_memory_buckets,
            truncated=ratelimit_installed and len(rows) == _RATE_LIMITS_PAGE_SIZE,
            page_size=_RATE_LIMITS_PAGE_SIZE,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)

    @router.post("/rate-limits/{bucket_name}/reset")
    async def rate_limit_reset(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        bucket_name: str,
        _csrf: None = Depends(validate_csrf),
        pool: BoundedPool = Depends(get_admin_pool),
        redis_client: Any | None = Depends(get_redis_client),
        schema: str = Depends(get_schema),
        settings: Any = Depends(get_settings),
        base_path: str = Depends(get_base_path),
        rl_registry: RateLimitRegistry = Depends(get_rl_registry),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        allow_reset = getattr(settings, "admin_ui_allow_rate_limit_reset", False)
        if not allow_reset:
            raise HTTPException(status_code=403, detail="Rate limit reset is disabled")

        # The bucket name reaches the audit row's target_id (a text bind)
        # besides the store itself: the same NUL guard every other audited
        # text applies, so a %00 is a clean 400 rather than an opaque
        # driver error swallowed into a trail-less mutation.
        parse_text_filter(bucket_name, "bucket_name")

        rl_settings = _rl_settings_for_schema(schema)

        # The redis outage family the redis-outage fallback family pins exactly, mirrored
        # here because the reset path has no PG fallback to absorb them
        # (deliberately: the PG rows for a redis-backed bucket are a
        # worker-published read model, so a PG-side "reset" cannot reset
        # the admission state and would lie to the operator). redis is an
        # optional dependency and a None client (memory/PG-backed bucket)
        # cannot raise any of these, so the family resolves lazily and
        # stays empty when redis is absent. Note redis.exceptions.
        # TimeoutError inherits RedisError, not the builtin, so the
        # TimeoutError arm above would never have caught it.
        reset_outage_family: tuple[type[BaseException], ...] = ()
        if redis_client is not None:
            try:
                import redis as _redis_mod
                from redis.exceptions import OutOfMemoryError as _RedisOOMError
                from redis.exceptions import ReadOnlyError as _RedisReadOnlyError
            except ImportError:  # pragma: no cover - redis absent means redis_client is None
                pass
            else:
                reset_outage_family = (
                    _redis_mod.ConnectionError,
                    _redis_mod.TimeoutError,
                    _RedisOOMError,
                    _RedisReadOnlyError,
                )

        try:
            await rl_registry.reset(
                bucket_name,
                redis_client=redis_client,
                pg_pool=pool.pool,
                clock=SystemClock(),
                settings=rl_settings,
                # The same bound every other backend wait on the admin UI
                # takes (admin_acquire_timeout): the reset's round trip must
                # time out into a 503, not park the request on a dead store.
                timeout=settings.admin_acquire_timeout,
            )
        except TimeoutError:
            # The reset is a best-effort state change, not a read the page
            # needs to render: answer with the same 503/Retry-After shape
            # the pool checkout uses, naming the bound.
            logger.warning(
                "rate-limit-reset-timed-out",
                bucket_name=_log_safe_text(bucket_name),
                timeout=settings.admin_acquire_timeout,
            )
            raise HTTPException(
                status_code=503,
                detail=(
                    f"Rate limit reset did not complete within "
                    f"{settings.admin_acquire_timeout}s; whether the store "
                    "applied it is unknowable from here - re-check the page "
                    "before retrying."
                ),
                headers={"Retry-After": "2"},
            ) from None
        except reset_outage_family as exc:
            # The store cannot serve the reset (a replica promoted
            # mid-flight answers readonly, a maxmemory breach answers OOM,
            # plus the connection-loss/timeout shapes the same fallback
            # absorbs on the acquire path). No fallback
            # exists here (see the family's comment above), so the honest
            # answer is the same 503/Retry-After the timeout arm gives:
            # the reset's round trip must reach the operator as a clean
            # refusal, never as a raw 500 -- and a refused mutation writes
            # no audit row (the audit write below is not reached).
            logger.warning(
                "rate-limit-reset-store-outage",
                bucket_name=_log_safe_text(bucket_name),
                error_type=type(exc).__name__,
            )
            raise HTTPException(
                status_code=503,
                detail=(
                    f"Rate limit reset could not reach the store "
                    f"({type(exc).__name__}); whether the store applied it "
                    "is unknowable from here - re-check the page before "
                    "retrying."
                ),
                headers={"Retry-After": "2"},
            ) from None
        except KeyError as exc:
            # A keyed bucket a worker published to PG exists only as a PG
            # row in a standalone admin process, the registry has no
            # primitive for it, so a reset is impossible here. The page
            # still renders the reset button for such rows; answer it with
            # an explanatory 404 instead of surfacing the KeyError as a 500.
            logger.warning(
                "rate-limit-reset-bucket-not-registered",
                bucket_name=_log_safe_text(bucket_name),
            )
            raise HTTPException(
                status_code=404,
                detail=(
                    f"Rate limit bucket {bucket_name!r} is not registered in this admin "
                    "process (worker-published PG state only); reset it from a process "
                    "that configures the bucket"
                ),
            ) from exc

        # This is an admin-UI operator mutation (it reopens a throttled
        # bucket, which is a state change a throttle-dependent system
        # feels immediately), so it gets an audit row like every other
        # mutation route. The reset's store write has its own committed
        # transaction inside the registry (backend-mediated shape): the
        # row rides a separate checkout and degrades loudly
        # (record_admin_action_safe) rather than failing a reset that
        # already applied.
        await record_admin_action_safe(
            pool,
            schema=schema,
            principal=principal,
            action=ACTION_RATE_LIMIT_RESET,
            target_type=TARGET_TYPE_RATE_LIMIT_BUCKET,
            target_id=bucket_name,
        )

        return RedirectResponse(url=f"{base_path}/rate-limits", status_code=303)

    @router.get("/reservations", response_class=HTMLResponse)
    async def reservations_page(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        rl_registry: RateLimitRegistry = Depends(get_rl_registry),
        settings: Any = Depends(get_settings),
    ) -> HTMLResponse:
        from taskq.ratelimit.registry import QUEUE_CONCURRENCY_PREFIX
        from taskq.ratelimit.reservation import sync_slots

        _queue_cap_prefix = QUEUE_CONCURRENCY_PREFIX

        configured_reservations: list[dict[str, object]] = []
        # Filter by the admin's own schema before displaying or syncing ,
        # the process-global registry may carry reservations declared for
        # other schemas (same reason worker/_bootstrap.py filters): syncing
        # a foreign-schema reservation here would insert/delete rows in the
        # local schema's reservation_slots table for a name it does not own.
        #
        # Keyed reservations are read-only here for the same class of reason:
        # their slot rows belong to the KEYED lifecycle (a fleet sweep
        # reclaims them once the owning process goes idle, and the acquire
        # path re-materialises them on the next use). Re-ensuring one from a
        # page view would resurrect rows the sweep just reclaimed, which is
        # exactly the write this read-only page must not perform.
        reservation_primitives = [
            res
            for res in rl_registry.reservations.values()
            if res.schema == schema
            and not res.keyed
            and not res.name.startswith(QUEUE_PARTITION_CONCURRENCY_PREFIX)
        ]

        for name, prim in sorted(rl_registry.reservations.items()):
            # Admission publishes live partition reservations into this same
            # registry. They are dynamic occupancy, not configured reservations.
            if prim.schema != schema or name.startswith(QUEUE_PARTITION_CONCURRENCY_PREFIX):
                continue
            configured_reservations.append(
                {
                    "bucket_name": name,
                    "configured_slots": prim.slots,
                    "lease": str(prim.lease),
                    "is_queue_cap": name.startswith(_queue_cap_prefix),
                }
            )

        reservations_sql = _RESERVATIONS_SQL.format(schema=schema)
        held_slots_sql = _HELD_SLOTS_SQL.format(schema=schema)

        reservations_installed = True
        rows: list[asyncpg.Record] = []
        held_slot_rows: list[asyncpg.Record] = []
        async with pool.acquire() as conn:
            try:
                rows = await conn.fetch(reservations_sql)
                held_slot_rows = await conn.fetch(held_slots_sql)
            except UndefinedTableError:
                logger.debug("reservation-slots-table-missing")
                reservations_installed = False

        sync_error: str | None = None
        if reservations_installed and reservation_primitives:
            try:
                await sync_slots(
                    reservation_primitives,
                    pool.pool,
                    schema=schema,
                    # The same bound every other backend wait on the admin
                    # UI takes (admin_acquire_timeout): the sync costs one
                    # connection acquire plus one statement per reservation,
                    # so a wedged store must time out into the degraded page,
                    # not park the request.
                    timeout=settings.admin_acquire_timeout,
                )
                async with pool.acquire() as conn:
                    rows = await conn.fetch(reservations_sql)
                    held_slot_rows = await conn.fetch(held_slots_sql)
            except Exception as exc:
                # The rows read before the sync still render, but a table
                # that silently predates a failed sync is a stale table the
                # operator cannot tell from a fresh one: report it and say
                # so on the page.
                sync_error = type(exc).__name__
                logger.warning(
                    "reservation-sync-failed",
                    error_type=sync_error,
                    error=str(exc),
                    primitives=len(reservation_primitives),
                )

        pg_state: dict[str, dict[str, object]] = {}
        for r in rows:
            d = dict(r)
            pg_state[str(d["bucket_name"])] = d

        reservations: list[dict[str, object]] = []
        for entry in configured_reservations:
            name = str(entry["bucket_name"])
            merged: dict[str, object] = dict(entry)
            if name in pg_state:
                merged["held_count"] = pg_state[name]["held_count"]
                merged["free_count"] = pg_state[name]["free_count"]
                merged["total_slots"] = pg_state[name]["total_slots"]
            else:
                merged["held_count"] = 0
                merged["free_count"] = entry["configured_slots"]
                merged["total_slots"] = entry["configured_slots"]
            reservations.append(merged)

        for name, pg_row in pg_state.items():
            if not any(str(r["bucket_name"]) == name for r in reservations):
                reservations.append(
                    {
                        "bucket_name": name,
                        "configured_slots": pg_row["total_slots"],
                        "lease": ",",
                        "held_count": pg_row["held_count"],
                        "free_count": pg_row["free_count"],
                        "total_slots": pg_row["total_slots"],
                        "is_queue_cap": name.startswith(_queue_cap_prefix),
                    }
                )

        realtime_mode, mode_label = realtime_ctx
        # The durable run-hold shape (no worker lease) is the discriminant the
        # template renders on: one spelling here rather than a Jinja condition
        # repeated per cell.
        held_slots: list[dict[str, object]] = [
            {
                **dict(r),
                "root_coupled": (r["held_by_worker_id"] is None and r["lease_expires_at"] is None),
            }
            for r in held_slot_rows
        ]
        html = tmpl.get_template("reservations.html").render(
            reservations=reservations,
            reservations_installed=reservations_installed,
            sync_error=sync_error,
            notice_text="reservations not installed, run taskq migrate up to enable",
            held_slots=held_slots,
            truncated=reservations_installed and len(rows) == _RESERVATIONS_PAGE_SIZE,
            page_size=_RESERVATIONS_PAGE_SIZE,
            held_truncated=reservations_installed and len(held_slot_rows) == _HELD_SLOTS_PAGE_SIZE,
            held_page_size=_HELD_SLOTS_PAGE_SIZE,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
        )
        return HTMLResponse(content=html)
