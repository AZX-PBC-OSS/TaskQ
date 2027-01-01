"""Two-tier bounded advisory-lock acquire and bounded session-lock release,
zero-dependency leaf module.

Shared by the single-enqueue serialization sites (max_pending admission and
unique_for single-flight in ``taskq.backend._enqueue``) for transaction-scoped
advisory locks, by ``taskq.actor_config_ops`` for actor-move serialization on
both transaction and session scopes, and by ``taskq.migrate`` plus
``taskq.worker._leader_sweeps`` for verdict-reading, bounded session-level
advisory-lock release. Kept at a neutral top-level path (the ``_json``/
``_scope`` convention) so callers import one implementation instead of
carrying copies of the contention or unlock machinery.

Session-scoped migration lock acquisition lives in ``taskq.migrate`` (polling
non-blocking ``pg_try_advisory_lock`` so idle contenders hold no open
transaction or snapshot that would deadlock ``CREATE INDEX CONCURRENTLY``),
whereas :func:`acquire_advisory_xact_lock_bounded` and
:func:`acquire_session_advisory_lock_bounded` below own the bounded two-tier
acquires for transaction-scoped (``pg_advisory_xact_lock``) and session-scoped
(``pg_advisory_lock``) locks. Both release session locks through
:func:`release_session_advisory_lock_bounded`.

The acquire is two-tier because the two failure regimes need different
owners for the wait bound:

- Uncontended (the overwhelmingly common case): one
  ``pg_try_advisory_xact_lock`` statement. Round-trip count on the happy
  path is exactly one, identical to the pre-bounded era, so the bound
  costs the common case nothing.
- Contended: a server-side bounded blocking acquire ,
  ``pg_advisory_xact_lock`` queued by Postgres' own lock scheduler, which
  hands the lock to the next waiter in ~ms as each holder's transaction
  ends. MEASURED (N same-key racers, ~1.5 ms holder critical section, PG
  18): the server-side queue drains 128 racers in ~0.4 s with zero
  timeouts, while a client-side try-lock poll loop (5 ms->100 ms
  exponential, no jitter) took ~5.1 s with 17-59% of racers exhausting
  their budget, failed pollers sleep while the lock sits idle between
  poll waves, draining ~1-2 racers per 100 ms against the queue's ~1 per
  few ms. A poll only wins when the holder is black-holed, and the
  client-side backstop below covers that regime more cheaply.
"""

import asyncio
import contextlib
from dataclasses import dataclass
from typing import Final, Literal, TypeAlias

from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq._shield import shield_until_complete
from taskq.backend._protocol import ConnLike
from taskq.obs import get_logger, safe_exception_message

logger = get_logger(__name__)

__all__ = [
    "ADVISORY_UNLOCK_SQL",
    "ADVISORY_XACT_LOCK_SHARED_SQL",
    "ADVISORY_XACT_LOCK_SQL",
    "DEADLINE_ERRORS",
    "DEFAULT_ADVISORY_LOCK_CLIENT_BACKSTOP_SLACK_S",
    "DEFAULT_ADVISORY_UNLOCK_DRAIN_ROUNDS",
    "AdvisoryUnlockOutcome",
    "AdvisoryUnlockResult",
    "acquire_advisory_xact_lock_bounded",
    "acquire_session_advisory_lock_bounded",
    "release_session_advisory_lock_bounded",
]

#: Session-level advisory unlock matching TaskQ's ``hashtextextended($1, 0)`` key convention.
ADVISORY_UNLOCK_SQL: Final[str] = "SELECT pg_advisory_unlock(hashtextextended($1, 0))"

#: Transaction-scoped exclusive advisory acquire on the same
#: ``hashtextextended($1, 0)`` string-key convention: the blocking twin of
#: the migration machinery's try-lock and the enqueue path's bounded
#: two-tier acquire, for the rare coordination windows whose holder wants
#: plain statement-timeout semantics with the hold released at COMMIT (no
#: unlock call to leak on an error path). Shared by the Timescale
#: recovery-copy staging window, the maintenance orphan-cleanup slices, and
#: the archive writer window's cleanup side (see
#: :data:`taskq.constants.ARCHIVE_COPY_WINDOW_LOCK_PURPOSE` and
#: :data:`taskq.constants.ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE`) so the
#: destructive windows stay mutually exclusive from one definition.
ADVISORY_XACT_LOCK_SQL: Final[str] = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"

#: Transaction-scoped shared advisory acquire on the same
#: ``hashtextextended($1, 0)`` string-key convention: ordinary prune archive
#: writer batches take the archive writer window shared, so they run in
#: parallel with one another while still excluding a cleanup slice's
#: exclusive hold across its discovery-to-delete window (see
#: :data:`taskq.constants.ARCHIVE_WRITER_WINDOW_LOCK_PURPOSE`). Held until
#: the batch transaction commits or aborts, the same bounded lifetime as the
#: exclusive twin.
ADVISORY_XACT_LOCK_SHARED_SQL: Final[str] = (
    "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))"
)

#: The SHARED twin: ``pg_advisory_unlock`` releases only an EXCLUSIVE session
#: hold (PostgreSQL keeps one release function per mode), so a shared acquire
#: must release through this one or its hold silently survives the release.
_ADVISORY_UNLOCK_SHARED_SQL: Final[str] = (
    "SELECT pg_advisory_unlock_shared(hashtextextended($1, 0))"
)

#: Upper bound on the verdict-reading release drain for reentrant session holds.
DEFAULT_ADVISORY_UNLOCK_DRAIN_ROUNDS: Final[int] = 8

AdvisoryUnlockOutcome: TypeAlias = Literal[  # noqa: UP040  # Why: consistent with TypeAlias style across sibling leaf modules.
    "released",
    "not_held",
    "session_closed",
    "timeout",
    "unconfirmed",
    "error",
]


@dataclass(frozen=True, slots=True)
class AdvisoryUnlockResult:
    """Classified outcome of :func:`release_session_advisory_lock_bounded`."""

    outcome: AdvisoryUnlockOutcome
    released_count: int = 0
    drain_exhausted: bool = False
    initial_attempt_error: BaseException | None = None
    error: BaseException | None = None


def __getattr__(name: str) -> tuple[type[BaseException], ...]:
    """Resolve ``DEADLINE_ERRORS`` on first access (PEP 562).

    The tuple names ``asyncpg.QueryCanceledError``, and this module's own
    contract (the docstring's "zero-dependency leaf") forbids a
    module-level driver import: ``taskq.testing`` imports this module
    transitively (via ``taskq.actor`` → ``ratelimit.sliding_window`` →
    ``ratelimit._sliding_window_pg``) and must stay importable
    driver-free. A plain function would do, but the ``except
    DEADLINE_ERRORS:`` call sites (cli, backend.postgres,
    worker._leader_shared) already run driver-present, keeping the
    constant's shape keeps them untouched. First access imports the
    driver once and caches the tuple in ``globals()``, so later reads are
    plain attribute lookups. Same lazy-name grain as
    ``taskq.worker.__init__`` and ``taskq.exceptions``; the annotation-
    only declaration below keeps the name statically resolvable.
    """
    if name == "DEADLINE_ERRORS":
        import asyncpg

        value: tuple[type[BaseException], ...] = (
            asyncpg.QueryCanceledError,
            TimeoutError,
        )
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


#: The two ways a bounded statement runs out of its deadline, named once
#: so a caller cannot catch one half and let the other escape untyped.
#: ``QueryCanceledError`` is the server cancelling at its own
#: ``statement_timeout``; ``TimeoutError`` is the client-side deadline, a
#: dropped connection or a cancelled await, firing first. Which one wins
#: is a race the caller does not control, and both mean the same thing to
#: it: this statement did not land, whatever committed before it is real
#: progress, and the action is to run again. Catching only the server half
#: would let a client-side deadline escape the move-queue CLI as a
#: raw ``TimeoutError`` instead of its documented exit code.
#:
#: Annotation-only declaration: the value materializes lazily through the
#: module ``__getattr__`` above (a module-level ``import asyncpg`` would
#: break this module's zero-dependency-leaf contract), while the bare
#: annotation keeps the name visible to static tools and ``__all__``
#: checkers. A bare annotation binds no runtime attribute, so access
#: still falls through to ``__getattr__``.
DEADLINE_ERRORS: tuple[type[BaseException], ...]

#: Fast-path statement: returns bool (acquired or not) without queueing,
#: so an uncontended racer pays exactly one round trip. hashtextextended
#: keys follow the convention already used for the prune, archive-expiry,
#: and migration locks; a collision between two different lock keys costs
#: a little needless serialization and never correctness.
_ADVISORY_TRY_LOCK_SQL = "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))"

#: Contended-tier statement: queues the caller behind the current holder
#: in Postgres' lock scheduler. Bounded by the ``lock_timeout`` GUC set
#: inside the surrounding savepoint (see the acquire below).
_ADVISORY_BLOCKING_LOCK_SQL = ADVISORY_XACT_LOCK_SQL

#: The SHARED twins of the two statements above, for callers whose hold must
#: not serialize against other holders of the same key, only against an
#: EXCLUSIVE taker (the actor-move target slot; its exclusive twin is the
#: deregistration purge's try-lock decision).
_ADVISORY_TRY_LOCK_SHARED_SQL = "SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1, 0))"
_ADVISORY_BLOCKING_LOCK_SHARED_SQL = ADVISORY_XACT_LOCK_SHARED_SQL

#: Session-scoped fast path: returns bool without queueing, matching the
#: transaction-scoped try-lock below but on a session lock that survives
#: the caller's per-batch transactions or a bare connection.
_ADVISORY_TRY_SESSION_LOCK_SQL = "SELECT pg_try_advisory_lock(hashtextextended($1, 0))"

#: Session-scoped contended tier: queues in Postgres' lock scheduler while
#: bounded by the transaction-local ``lock_timeout`` set around it.
_ADVISORY_BLOCKING_SESSION_LOCK_SQL = "SELECT pg_advisory_lock(hashtextextended($1, 0))"

#: Session-scoped SHARED twins, same pairing as the transaction-scoped pair.
_ADVISORY_TRY_SESSION_LOCK_SHARED_SQL = (
    "SELECT pg_try_advisory_lock_shared(hashtextextended($1, 0))"
)
_ADVISORY_BLOCKING_SESSION_LOCK_SHARED_SQL = (
    "SELECT pg_advisory_lock_shared(hashtextextended($1, 0))"
)

#: Reads the session/transaction's current ``lock_timeout`` so the
#: contended tier can restore it exactly, never clobbers a caller-set
#: bound on a byo transaction, never assumes the default is "0".
_LOCK_TIMEOUT_READ_SQL = "SELECT current_setting('lock_timeout')"

#: ``set_config(..., true)`` is SET LOCAL semantics with a bindable
#: parameter (utility ``set`` statements cannot take extended-protocol
#: parameters), so the budget value never has to be interpolated into
#: SQL text.
_LOCK_TIMEOUT_SET_SQL = "SELECT set_config('lock_timeout', $1, true)"

#: Extra seconds the client-side backstop waits past the budget (see the
#: acquire below). Must comfortably cover the contended tier's ~4 short
#: round trips around the blocking acquire plus the savepoint rollback
#: that the cancellation path issues, without converting legitimate
#: near-budget grants into client timeouts.
DEFAULT_ADVISORY_LOCK_CLIENT_BACKSTOP_SLACK_S: float = 0.5


async def acquire_advisory_xact_lock_bounded(
    conn: ConnLike,
    lock_key: str,
    *,
    timeout_ms: float,
    shared: bool = False,
) -> bool:
    """Acquire the transaction-scoped advisory lock *lock_key*, bounded by
    *timeout_ms*.

    Returns True once the lock is HELD for the rest of the transaction (a
    transaction-scoped advisory lock acquired inside the savepoint
    survives the savepoint's RELEASE); False when the budget expired
    first, the caller layers its own typed exhaustion error on the
    False, keeping each site's documented semantics. A raw driver error
    never surfaces from contention itself, only from non-contention
    failures (network, SQL) which propagate unchanged.

    ``timeout_ms <= 0`` waits indefinitely: one plain blocking acquire,
    no savepoint and no GUC statements, the ``lock_timeout`` GUC
    convention shared with migrate.py, and the documented opt-out for
    callers that want the pre-bound queueing behavior.

    *shared* selects the SHARED lock mode: holders do not serialize with
    each other, only with an EXCLUSIVE taker of the same key. Either mode
    is released automatically at the transaction's end; there is no
    explicit transaction-scoped unlock.

    Contended-tier mechanics (each step verified against live PG 18):

    1. ``SAVEPOINT`` (asyncpg's nested ``async with conn.transaction()``;
       on a transaction-less connection asyncpg opens a real short
       transaction instead, the lock then releases at its COMMIT,
       matching the bare-connection advisory-only semantics the try-lock
       fast path already has).
    2. Save the prior ``lock_timeout`` (``current_setting``), then
       ``set_config('lock_timeout', '<budget>ms', true)``.
    3. ``SELECT pg_advisory_xact_lock(...)``, the bounded blocking wait.
       On timeout the statement raises SQLSTATE 55P03
       (:class:`asyncpg.exceptions.LockNotAvailableError`); the savepoint
       context manager rolls back, which (a) restores the transaction to
       a usable state, a raw statement error would otherwise leave
       "current transaction is aborted" behind, and (b) undoes the GUC
       set above. The exception is caught OUTSIDE the context manager and
       converted to the False return.
    4. On success, restore the saved ``lock_timeout`` before the
       savepoint's RELEASE: ``SET LOCAL``/``set_config(local=true)``
       effects are undone by ROLLBACK TO SAVEPOINT but PERSIST through
       RELEASE, so skipping the restore would leak the wait bound onto
       every later statement of the caller's transaction (and clobber a
       caller-set bound with the restore happening at all).

    Client-side backstop: the whole contended tier is wrapped in
    ``asyncio.wait_for(..., budget + slack)``. Why both layers: the
    server-side timeout is precise (it fires at the budget even under
    client-side event-loop stalls, keeps the transaction usable via the
    savepoint rollback, and generates no cancel traffic on healthy
    pools), but it cannot fire if the server is UNREACHABLE, a network
    black hole where the acquire statement never returns. The backstop's
    cancellation triggers the same savepoint rollback (asyncpg resyncs
    the connection on cancellation; an advisory xact lock granted inside
    the savepoint is released by its ROLLBACK TO SAVEPOINT, so a cancel
    landing after the grant leaves no phantom holder), and the same
    False is returned. The slack keeps the backstop strictly behind the
    server-side timeout on any healthy network.
    """
    # Why a function-level import: this module is imported by
    # taskq.ratelimit._sliding_window_pg, which taskq.testing imports
    # transitively, that boundary must stay importable without the
    # asyncpg driver installed. The acquire only ever runs against a real
    # connection, where asyncpg is guaranteed present.
    from asyncpg.exceptions import LockNotAvailableError

    try_sql = _ADVISORY_TRY_LOCK_SHARED_SQL if shared else _ADVISORY_TRY_LOCK_SQL
    blocking_sql = _ADVISORY_BLOCKING_LOCK_SHARED_SQL if shared else _ADVISORY_BLOCKING_LOCK_SQL

    if await conn.fetchval(try_sql, lock_key):
        return True
    if timeout_ms <= 0:
        await conn.execute(blocking_sql, lock_key)
        return True

    async def _contended_blocking_acquire() -> None:
        async with conn.transaction():
            prior = await conn.fetchval(_LOCK_TIMEOUT_READ_SQL)
            await conn.execute(_LOCK_TIMEOUT_SET_SQL, f"{round(timeout_ms)}ms")
            await conn.execute(blocking_sql, lock_key)
            await conn.execute(_LOCK_TIMEOUT_SET_SQL, str(prior))

    try:
        await asyncio.wait_for(
            _contended_blocking_acquire(),
            timeout=timeout_ms / 1000.0 + DEFAULT_ADVISORY_LOCK_CLIENT_BACKSTOP_SLACK_S,
        )
    except (LockNotAvailableError, TimeoutError):
        return False
    return True


def _conn_server_pid(conn: object) -> int | None:
    """Return the driver-reported backend pid when the connection exposes it."""
    getter = getattr(conn, "get_server_pid", None)
    if not callable(getter):
        return None
    try:
        pid = getter()
    except Exception:
        return None
    if isinstance(pid, int) and not isinstance(pid, bool):
        return pid
    return None


async def _compensate_abandoned_session_acquire(
    conn: ConnLike, lock_key: str, *, shared: bool = False
) -> None:
    """Release a possibly granted session lock after a failed acquire.

    A session advisory lock is not tied to a transaction, so rolling back the
    short acquire transaction does not undo a grant the server may have issued
    just before the client gave up. The verdict-reading release turns that
    uncertain grant into a definite zero-hold verdict, in the acquire's own
    mode (an exclusive hold needs ``pg_advisory_unlock``, a shared hold
    ``pg_advisory_unlock_shared``). When the release itself cannot confirm
    zero holds, closing the connection drops the backend session and releases
    every session lock it owns.
    """
    result = await shield_until_complete(
        release_session_advisory_lock_bounded(
            conn, lock_key, timeout_s=CLOSE_TIMEOUT_SECS, shared=shared
        )
    )
    if result.outcome not in ("timeout", "unconfirmed", "error"):
        return
    err = result.error
    logger.warning(
        "session-advisory-lock-compensation-release-failed",
        lock_name=lock_key,
        outcome=result.outcome,
        backend_pid=_conn_server_pid(conn),
        error_type=type(err).__name__ if err is not None else "AdvisoryUnlockFailed",
        error=(
            (safe_exception_message(err) or result.outcome) if err is not None else result.outcome
        ),
        conn_closed=True,
    )
    await shield_until_complete(
        close_conn_bounded(
            conn,  # type: ignore[arg-type]  # Why: ConnLike is a structural union; this branch only runs with a live driver connection.
            "session-advisory-lock-compensation",
            CLOSE_TIMEOUT_SECS,
        )
    )


async def acquire_session_advisory_lock_bounded(
    conn: ConnLike,
    lock_key: str,
    *,
    timeout_ms: float,
    shared: bool = False,
) -> bool:
    """Acquire the session-scoped advisory lock *lock_key*, bounded by *timeout_ms*.

    Two tiers mirror :func:`acquire_advisory_xact_lock_bounded`, adapted to a
    lock that must survive the per-batch transactions of a long operation:

    * Uncontended: one ``pg_try_advisory_lock`` bounded by the client-side
      backstop. A grant returns True immediately.
    * Contended: a short transaction sets a server-side ``lock_timeout``,
      issues the blocking ``pg_advisory_lock`` so Postgres queues the waiter
      fairly, and restores the prior ``lock_timeout`` before committing. The
      session lock survives that commit.

    *shared* selects the SHARED lock mode, as in
    :func:`acquire_advisory_xact_lock_bounded`; every release of that hold,
    including the cancellation compensation below, must use the shared
    release statement.

    Both acquire statements are treated as possibly granted before they are
    awaited: any acquire failure other than a definitive ``LockNotAvailableError``
    denial compensates with the bounded verdict-reading release, because a
    session lock survives the transaction rollback that unwinds the acquire.
    When compensation cannot confirm zero holds, the connection is closed so
    the backend session drops the lock. Returns False on lock_timeout expiry
    (``LockNotAvailableError`` or the client backstop) and re-raises
    ``CancelledError`` or any other error after compensation.
    """
    from asyncpg.exceptions import LockNotAvailableError

    budget_s = timeout_ms / 1000.0
    backstop_s = budget_s + DEFAULT_ADVISORY_LOCK_CLIENT_BACKSTOP_SLACK_S

    try_sql = _ADVISORY_TRY_SESSION_LOCK_SHARED_SQL if shared else _ADVISORY_TRY_SESSION_LOCK_SQL
    blocking_sql = (
        _ADVISORY_BLOCKING_SESSION_LOCK_SHARED_SQL
        if shared
        else _ADVISORY_BLOCKING_SESSION_LOCK_SQL
    )

    try:
        acquired = bool(
            await asyncio.wait_for(
                conn.fetchval(try_sql, lock_key),
                timeout=backstop_s,
            )
        )
    except LockNotAvailableError:
        return False
    except TimeoutError:
        await _compensate_abandoned_session_acquire(conn, lock_key, shared=shared)
        return False
    except asyncio.CancelledError:
        await _compensate_abandoned_session_acquire(conn, lock_key, shared=shared)
        raise
    except BaseException:
        await _compensate_abandoned_session_acquire(conn, lock_key, shared=shared)
        raise
    if acquired:
        return True

    async def _contended_blocking_acquire() -> None:
        async with conn.transaction():
            prior = await conn.fetchval(_LOCK_TIMEOUT_READ_SQL)
            await conn.execute(_LOCK_TIMEOUT_SET_SQL, f"{round(timeout_ms)}ms")
            await conn.execute(blocking_sql, lock_key)
            await conn.execute(_LOCK_TIMEOUT_SET_SQL, str(prior))

    try:
        await asyncio.wait_for(_contended_blocking_acquire(), timeout=backstop_s)
    except LockNotAvailableError:
        return False
    except TimeoutError:
        await _compensate_abandoned_session_acquire(conn, lock_key, shared=shared)
        return False
    except asyncio.CancelledError:
        await _compensate_abandoned_session_acquire(conn, lock_key, shared=shared)
        raise
    except BaseException:
        await _compensate_abandoned_session_acquire(conn, lock_key, shared=shared)
        raise
    return True


async def release_session_advisory_lock_bounded(
    conn: ConnLike,
    lock_name: str,
    *,
    max_drain_rounds: int = DEFAULT_ADVISORY_UNLOCK_DRAIN_ROUNDS,
    timeout_s: float | None = None,
    use_initial_execute: bool = False,
    transient_errors: tuple[type[BaseException], ...] | None = None,
    shared: bool = False,
) -> AdvisoryUnlockResult:
    """Release a session-level PostgreSQL advisory lock to zero, reading verdicts.

    PostgreSQL session advisory locks are reentrant per session, so a single
    pop can leave stacked holds alive on a reused connection. This helper
    skips already-closed connections cleanly, optionally bounds total release
    wall-clock time with *timeout_s*, and loops on unlock verdicts until the
    server confirms zero holds (``False``) or *max_drain_rounds* is reached.
    *shared* selects the release statement matching the acquire's mode
    (``pg_advisory_unlock`` releases only exclusive holds), so a shared
    acquire must pass ``shared=True`` or its hold survives this release.

    By design, the terminal confirm-zero unlock call runs after the last hold
    has been released, returning ``False`` and causing PostgreSQL to emit a
    server-side ``WARNING: you don't own a lock of type ShareLock`` (shared
    mode) or ``... ExclusiveLock`` (exclusive mode). That server warning
    confirms the session hold count reached zero rather than indicating a
    lock fault.

    When *transient_errors* is supplied, non-transient exceptions propagate
    unchanged (preserving leader-sweep loud-crash semantics); when ``None``,
    all ``Exception`` failures are classified into the returned result so
    teardown callers never mask an in-flight exception.
    """
    is_closed_fn = getattr(conn, "is_closed", None)
    if callable(is_closed_fn) and bool(is_closed_fn()):
        return AdvisoryUnlockResult(outcome="session_closed")

    # Lazy driver import preserves this module's zero-dependency-leaf contract.
    import asyncpg

    unlock_sql = _ADVISORY_UNLOCK_SHARED_SQL if shared else ADVISORY_UNLOCK_SQL
    session_gone_errors: tuple[type[BaseException], ...] = (
        asyncpg.PostgresConnectionError,
        asyncpg.InterfaceError,
        OSError,
    )

    released_count = 0
    initial_attempt_error: BaseException | None = None

    timeout_ctx = asyncio.timeout(timeout_s) if timeout_s is not None else contextlib.nullcontext()
    try:
        async with timeout_ctx:
            if use_initial_execute:
                try:
                    await conn.execute(unlock_sql, lock_name)
                except Exception as exc:
                    if transient_errors is not None:
                        if not isinstance(exc, transient_errors):
                            raise
                        initial_attempt_error = exc
                    elif isinstance(exc, TimeoutError):
                        return AdvisoryUnlockResult(outcome="timeout", error=exc)
                    elif isinstance(exc, session_gone_errors):
                        return AdvisoryUnlockResult(outcome="session_closed", error=exc)
                    else:
                        return AdvisoryUnlockResult(outcome="error", error=exc)

            for _ in range(max_drain_rounds):
                try:
                    verdict = await conn.fetchval(unlock_sql, lock_name)
                except TimeoutError as exc:
                    return AdvisoryUnlockResult(
                        outcome="timeout",
                        released_count=released_count,
                        initial_attempt_error=initial_attempt_error,
                        error=exc,
                    )
                except session_gone_errors as exc:
                    return AdvisoryUnlockResult(
                        outcome="session_closed",
                        released_count=released_count,
                        initial_attempt_error=initial_attempt_error,
                        error=exc,
                    )
                except Exception as exc:
                    if transient_errors is not None and not isinstance(exc, transient_errors):
                        raise
                    return AdvisoryUnlockResult(
                        outcome="error",
                        released_count=released_count,
                        initial_attempt_error=initial_attempt_error,
                        error=exc,
                    )

                # Confirm-zero verdict: PostgreSQL returns False and emits
                # server-side "WARNING: you don't own a lock of type
                # ShareLock/ExclusiveLock" once all reentrant holds on this
                # session are released.
                if verdict is False:
                    if use_initial_execute or released_count > 0:
                        return AdvisoryUnlockResult(
                            outcome="released",
                            released_count=released_count,
                            initial_attempt_error=initial_attempt_error,
                        )
                    return AdvisoryUnlockResult(
                        outcome="not_held",
                        released_count=0,
                        initial_attempt_error=initial_attempt_error,
                    )
                if verdict is True:
                    released_count += 1
                    continue
                return AdvisoryUnlockResult(
                    outcome="unconfirmed",
                    released_count=released_count,
                    initial_attempt_error=initial_attempt_error,
                )

            return AdvisoryUnlockResult(
                outcome="unconfirmed",
                released_count=released_count,
                drain_exhausted=True,
                initial_attempt_error=initial_attempt_error,
            )
    except TimeoutError as exc:
        return AdvisoryUnlockResult(
            outcome="timeout",
            released_count=released_count,
            initial_attempt_error=initial_attempt_error,
            error=exc,
        )
