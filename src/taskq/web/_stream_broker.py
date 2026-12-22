"""The Redis subscription state machine an active progress stream reads from.

One :class:`StreamBroker` owns the stream's CURRENT Redis pub/sub generation
and is the only thing that follows a credential rotation: before every read it
re-resolves the live client the host's resolver reports, and a driver error
raised mid-read is followed the same way when a replacement is already live.
Retired generations are closed without ``UNSUBSCRIBE`` (redis-py's unsubscribe
awaits connect/send and would re-dial the pool the owner just retired), a
replacement subscribe is bounded and supersession-aware, and ``close`` is
idempotent so no exit path closes a generation twice or skips one.

This module also owns the bounded broker I/O those transitions are built on
(one read with an app-level deadline, one bounded unsubscribe-then-close) and
the resolver binding rule that decides whether a host resolver may be
re-invoked after the request's dependency graph has closed.

The HTTP route and the SSE generators stay in ``taskq.web.progress``: they keep
orchestration (authorization, cursor, snapshot, tree reconciliation, slot
ownership) and only name this module's primitives.
"""

import asyncio
import functools
import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal, cast, get_type_hints

from fastapi import Request

from taskq._close import CLOSE_TIMEOUT_SECS, close_redis_bounded
from taskq._redis_client import is_redis_connection_error, read_pubsub_message
from taskq._shield import shield_with_retrieval
from taskq.obs import get_logger
from taskq.web._readiness import AdminPoolUnavailableError

# These lines belong to the progress bridge's event family, so they keep its
# component name: an operator filtering ``taskq.web.progress`` still sees every
# rotation, outage, and bounded-teardown warning the stream emits.
logger = get_logger("taskq.web.progress")

# Grace added to the delegated heartbeat timeout to form the app-level
# deadline on each broker read in the streaming loop. get_message's own
# ``timeout=`` bounds only the read; redis-py's PubSub.parse_response
# re-enters the connection when the broker dropped (a reconnect with no
# connect timeout of its own), so a wedged/tarpitted broker can stall one
# read far past the heartbeat cadence while the subscription, the asyncio
# task, and the SSE slot stay pinned. Every TaskQ-initiated wait on a
# possibly-dead broker is bounded by this codebase (the admin health ping's
# 0.5 s wait_for in admin/_factory.py, every close via close_redis_bounded);
# the read gets the same treatment, one heartbeat window for the read
# itself, plus the same grace the health ping allows.
BROKER_READ_GRACE_SECS: float = 0.5

type LiveResolver = Callable[[], Awaitable[Any]]
"""A re-invocable live resource resolver, bound once per stream.

Zero arguments and one await per call, which is what makes it usable after a
response body has started: FastAPI's dependency graph is closed by then, so a
host resolver is only re-invoked when its own shape permits it.
"""

type ResolverKind = Literal["pg_pool", "redis_client"]
"""The live resources a stream re-resolves, with warning cadence set by its runtime hooks."""

type _RotationTrigger = Literal["between_reads", "mid_read_error"]
"""Why a stream followed a Redis rotation: seen before a read, or raised by one."""

type _SubscriptionOutcome = Literal["subscribed", "pool_unavailable", "redis_unavailable"]
"""Whether subscription succeeded or which required resource is absent."""


def _callable_target(func: Callable[..., Any]) -> Any:
    """Unwrap ``functools.partial`` and callable instances to their underlying function."""
    target: Any = func
    while isinstance(target, functools.partial):
        target = target.func
    if not (inspect.isfunction(target) or inspect.ismethod(target) or inspect.isclass(target)):
        target = type(target).__call__
    return target


def bind_stream_resolver(
    request: Request,
    resolver: Callable[..., Any] | None,
) -> LiveResolver | None:
    """Bind a resolver that can be re-invoked while a stream is open.

    FastAPI's dependency graph is closed once the response body is iterated
    (``fastapi_function_astack`` is long gone), so a host resolver is re-invoked
    mid-stream only when its own shape makes that unambiguous: zero parameters,
    or exactly one ``Request`` parameter with no default and no ``Annotated``
    metadata (plain functions, bound methods, ``functools.partial`` wrappers,
    and callable objects). Everything else - a nested ``Depends``, a yield
    dependency, an injected header, a defaulted or variadic signature, an
    unresolvable annotation - answers ``None`` and the stream keeps the handle
    its request resolved rather than mis-invoking the callable.

    FastAPI's public ``app.dependency_overrides`` is honoured by reading it
    from the request scope, so an override that IS re-invocable follows live
    rotations even when the resolver it replaces is not. No FastAPI private API
    is touched.

    The bound closure normalises the return: a synchronous resolver costs no
    coroutine, an awaitable result is awaited.
    """
    if resolver is None:
        return None
    # Why the erasures: the ASGI scope and the FastAPI app are plain runtime
    # objects here (the app is only ever read for its public override table),
    # and FastAPI's own signatures for both are generic mappings.
    scope: Any = getattr(request, "scope", None)
    scope_map: Mapping[str, Any] = (
        cast("Mapping[str, Any]", scope) if isinstance(scope, Mapping) else {}
    )
    app: Any = scope_map.get("app")
    overrides: Any = getattr(app, "dependency_overrides", None)
    effective: Callable[..., Any] = (
        cast("Callable[..., Any]", overrides.get(resolver, resolver))
        if isinstance(overrides, Mapping)
        else resolver
    )
    hint_target = _callable_target(effective)
    if any(
        check(candidate)
        for candidate in (effective, hint_target)
        for check in (inspect.isgeneratorfunction, inspect.isasyncgenfunction)
    ):
        return None
    try:
        parameters = list(inspect.signature(effective).parameters.values())
    except (TypeError, ValueError):
        return None
    if any(p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD) for p in parameters):
        return None
    arguments: tuple[Any, ...] = ()
    if len(parameters) == 1:
        parameter = parameters[0]
        if (
            parameter.kind not in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD)
            or parameter.default is not parameter.empty
        ):
            return None
        try:
            hints = get_type_hints(hint_target, include_extras=True)
        except Exception:  # Why: an annotation that will not resolve at runtime (a forward reference to a name the host no longer defines) is exactly the ambiguous shape this refuses to re-invoke.
            return None
        if hints.get(parameter.name) is not Request:
            return None
        arguments = (request,)
    elif parameters:
        return None

    async def _live() -> Any:
        result = effective(*arguments)
        return await result if inspect.isawaitable(result) else result

    return _live


async def read_broker_message(
    pubsub: Any,
    heartbeat_secs: float,
    *,
    log_fields: Mapping[str, object],
    ignore_subscribe_messages: bool = True,
) -> Any:
    """One bounded broker read; a read outliving its deadline logs and raises.

    The delegated ``timeout=`` bounds only the read itself, while a reconnect
    inside redis-py's ``parse_response`` (broker dropped mid-read) is bounded by
    nothing, so the app wraps the entire read in ``asyncio.timeout``. A read
    that outlives the deadline ends the stream (the browser ``EventSource``
    reconnects) rather than silently retrying into another unbounded wait; the
    generator's ``finally`` releases the subscription and the SSE slot.

    When ``ignore_subscribe_messages`` is ``True``, this helper delegates to
    :func:`taskq._redis_client.read_pubsub_message`, reading with
    ``ignore_subscribe_messages=False`` and explicitly skipping broker control
    acks (``subscribe``, ``unsubscribe``, etc.) within the same deadline.
    Passing ``ignore_subscribe_messages=True`` directly to redis-py returns
    ``None`` immediately on each control ack, which would falsely look like a
    heartbeat timeout right after subscribe and trigger spurious reconciliation
    reads and keepalives.
    """
    read_bound_secs = heartbeat_secs + BROKER_READ_GRACE_SECS
    try:
        async with asyncio.timeout(read_bound_secs):
            if not ignore_subscribe_messages:
                return await pubsub.get_message(
                    ignore_subscribe_messages=False,
                    timeout=heartbeat_secs,
                )
            return await read_pubsub_message(pubsub, heartbeat_secs)
    except TimeoutError:
        logger.warning(
            "sse-redis-read-timeout",
            **log_fields,
            read_bound_secs=read_bound_secs,
        )
        raise


async def close_broker(
    pubsub: Any,
    channels: Sequence[str],
    *,
    log_fields: Mapping[str, object],
    skip_unsubscribe: bool = False,
) -> None:
    """Unsubscribe and close with a bound on each broker interaction.

    ``skip_unsubscribe`` is for a generation its owner retired: redis-py's
    unsubscribe awaits connect/send and would re-dial the pool that was just
    retired (resubscribing on it before closing it again). ``PubSub.aclose()``
    sends no command, so the close alone is the honest teardown there.
    """
    if not skip_unsubscribe:
        try:
            # redis-py's unsubscribe awaits connect/send, so it needs its own
            # deadline rather than relying on the bounded close that follows it.
            await asyncio.wait_for(pubsub.unsubscribe(*channels), timeout=CLOSE_TIMEOUT_SECS)
        except TimeoutError:
            logger.warning(
                "sse-redis-unsubscribe-timeout",
                **log_fields,
                timeout_secs=CLOSE_TIMEOUT_SECS,
            )
        except Exception as exc:
            # A dead broker must not mask the stream's primary outcome.
            logger.debug(
                "sse-redis-unsubscribe-failed", **log_fields, error_type=type(exc).__name__
            )
    await close_redis_bounded(pubsub, "web-progress", CLOSE_TIMEOUT_SECS)


_MAX_CONSECUTIVE_ROTATIONS: Final[int] = 4
"""Replacement generations one subscribe attempt may skip before it gives up.

Bounds a resolver that keeps naming a client whose subscribe keeps failing:
following a rotation is cheap, retrying a broken factory forever pins the
stream, its slot, and its task with no error. There is no lifetime cap on
followed rotations - each one costs a subscribe, not a loop.
"""

STREAM_CLOSED: Final = object()
"""A broker read's answer when the stream must end without ``event: done``."""

POOL_UNAVAILABLE: Final = object()
"""A live resolver's answer when the owner it belongs to has no live pool."""

_RESOLVER_TIMED_OUT: Final = object()
"""A live resolver's answer when an async host resolver exceeded its deadline."""


@dataclass(slots=True)
class StreamBroker:
    """The single owner of an active progress stream's Redis subscription.

    It holds only the CURRENT generation: following a rotation retires the
    previous pub/sub and installs its replacement, so a stream never
    accumulates subscriptions or per-generation history. ``generation``
    identifies the active subscription (the Redis client the pub/sub was minted
    from, or the pub/sub itself for a stream handed a bare one by a direct
    generator call) and is only ever compared by identity. ``resolve_client``
    re-reads the live client and is ``None`` when the host wiring cannot be
    re-invoked mid-stream. ``pool_ready`` is the owner's live-pool check: a
    stream whose owner closed follows no rotation and ends without
    ``event: done``. ``teardown_pool_ready`` is the silent counterpart used
    only during final teardown to decide whether to skip ``UNSUBSCRIBE``
    without re-logging an owner loss that the streaming loop already reported.

    Every exit path - the generator's ``finally``, the managed response's
    ``on_close``, and the route's own error arms - names :meth:`close`, which is
    idempotent, so no generation is closed twice or skipped.
    """

    pubsub: Any
    generation: Any
    channels: tuple[str, ...]
    resolve_client: LiveResolver | None
    pool_ready: Callable[[], bool]
    log_fields: Mapping[str, object]
    teardown_pool_ready: Callable[[], bool] | None = None
    retired: bool = False

    async def live_client(self) -> Any:
        """Re-read the live Redis client this stream should be reading from now.

        ``None`` means the resolver reports no Redis client at all (the
        ``redis_not_configured`` contract) and :data:`POOL_UNAVAILABLE` that
        the owner has no live pool (the ``postgres_unavailable`` one): the
        stream ends cleanly, without ``event: done``, on either. A stream with
        no re-invocable resolver answers the generation it already holds, so
        the identity compares never rotate it.

        Bounded by :data:`CLOSE_TIMEOUT_SECS` so a wedged async host resolver
        cannot hold the subscription or the SSE slot indefinitely.
        """
        if self.resolve_client is None:
            return self.generation
        try:
            async with asyncio.timeout(CLOSE_TIMEOUT_SECS):
                return await self.resolve_client()
        except AdminPoolUnavailableError:
            return POOL_UNAVAILABLE

    async def _resolve_live_client(self) -> Any:
        """Re-read the live Redis client, turning a resolver timeout into fail-closed unavailability."""
        try:
            return await self.live_client()
        except TimeoutError:
            self.retired = True
            logger.warning(
                "sse-redis-unavailable",
                **self.log_fields,
                error_type="TimeoutError",
            )
            return _RESOLVER_TIMED_OUT

    async def subscribe(self, client: Any) -> _SubscriptionOutcome:
        """Mint and subscribe *client*'s generation, following supersessions.

        Returns which resource is absent when the owner closes or its Redis
        client disappears during the attempt. Other subscribe failures
        propagate to the opening route or active stream.
        The live resolver is re-read before allocation because request entry
        or the preceding rotation may have yielded while the owner closed.

        The new pub/sub is installed before its subscribe is awaited, so a
        cancellation or an error during it leaves the stream owning exactly the
        one generation it must close. A subscribe that fails with a driver
        error while the resolver already names a strictly newer client is a
        rotation landing underneath the subscribe, not an outage: the failed
        generation is retired without ``UNSUBSCRIBE`` and the next is tried,
        bounded at :data:`_MAX_CONSECUTIVE_ROTATIONS` hops. Anything else is
        raised to the caller, which for a stream's opening is the 503 the route
        has always answered.
        """
        if self.resolve_client is not None:
            latest = await self._resolve_live_client()
            if latest is _RESOLVER_TIMED_OUT:
                return "redis_unavailable"
            if latest is POOL_UNAVAILABLE:
                self.retired = True
                logger.warning("sse-pool-unavailable", **self.log_fields, stream_phase="streaming")
                return "pool_unavailable"
            if latest is None:
                self.retired = True
                logger.warning("sse-redis-unavailable", **self.log_fields)
                return "redis_unavailable"
            if latest is not client:
                client = latest

        hops = 0
        while True:
            pubsub = client.pubsub()
            self.pubsub = pubsub
            self.generation = client
            self.retired = False
            try:
                # subscribe awaits connect/send just like unsubscribe: bound it
                # before a dead broker can strand the slot ahead of every
                # cleanup arm.
                await asyncio.wait_for(pubsub.subscribe(*self.channels), timeout=CLOSE_TIMEOUT_SECS)
                return "subscribed"
            except Exception as exc:  # Why: a superseding generation retries; else re-raise.
                if not is_redis_connection_error(exc):
                    raise
                if not self.pool_ready():
                    self.retired = True
                    return "pool_unavailable"
                hops += 1
                if hops > _MAX_CONSECUTIVE_ROTATIONS:
                    raise
                newer = await self._resolve_live_client()
                if newer is _RESOLVER_TIMED_OUT:
                    return "redis_unavailable"
                if newer is POOL_UNAVAILABLE:
                    self.retired = True
                    logger.warning(
                        "sse-pool-unavailable", **self.log_fields, stream_phase="streaming"
                    )
                    return "pool_unavailable"
                if newer is None or newer is client:
                    raise
                await self.retire_generation()
                # The close can yield while another rotation lands. Never
                # subscribe the replacement captured before that await.
                if not self.pool_ready():
                    return "pool_unavailable"
                newest = await self._resolve_live_client()
                if newest is _RESOLVER_TIMED_OUT:
                    return "redis_unavailable"
                if newest is POOL_UNAVAILABLE:
                    logger.warning(
                        "sse-pool-unavailable", **self.log_fields, stream_phase="streaming"
                    )
                    return "pool_unavailable"
                if newest is None or newest is client:
                    raise exc
                client = newest

    async def retire_generation(self) -> None:
        """Retire the active pub/sub and close it without ``UNSUBSCRIBE``.

        The pub/sub is detached before the await, so a cancellation during the
        close leaves the stream owning no generation and this cleanup cannot
        run twice. The close is shielded, so a retired pool's connection is
        still given back while the stream is being cancelled.
        """
        active = self.pubsub
        self.pubsub = None
        self.retired = True
        if active is None:
            return
        await shield_with_retrieval(
            close_broker(
                active,
                self.channels,
                log_fields=self.log_fields,
                skip_unsubscribe=True,
            )
        )

    async def rotate(self, *, trigger: _RotationTrigger) -> bool:
        """Retire the active generation and subscribe its live replacement.

        Returns ``False`` when the stream must end because the owner's pool or
        Redis client went away while the retired generation was closing: that
        is a shutdown, not a rotation, and a stream must not open a
        subscription its owner is tearing down. Raises the subscribe error when
        the replacement cannot be subscribed.
        """
        await self.retire_generation()
        # Re-resolve AFTER the retired close: the generation that looked live
        # before the await may itself have been retired while it ran, and
        # subscribing it would open a subscription on a dead pool.
        if not self.pool_ready():
            return False
        latest = await self._resolve_live_client()
        if latest is _RESOLVER_TIMED_OUT:
            return False
        if latest is POOL_UNAVAILABLE:
            logger.warning("sse-pool-unavailable", **self.log_fields, stream_phase="streaming")
            return False
        if latest is None:
            logger.warning("sse-redis-unavailable", **self.log_fields)
            return False
        try:
            outcome = await self.subscribe(latest)
        except Exception as exc:  # Why: logged with its trigger, then re-raised untouched.
            logger.warning(
                "sse-redis-resubscribe-failed",
                **self.log_fields,
                trigger=trigger,
                error_type=type(exc).__name__,
            )
            raise
        if outcome != "subscribed":
            return False
        logger.info("sse-redis-rotation-followed", **self.log_fields, trigger=trigger)
        return True

    async def _ensure_live_generation(self) -> bool:
        """Settle the live identity across replacement subscribes before any read."""
        while True:
            if not self.pool_ready():
                self.retired = True
                return False
            current = await self._resolve_live_client()
            if current is _RESOLVER_TIMED_OUT:
                return False
            if current is POOL_UNAVAILABLE:
                self.retired = True
                logger.warning("sse-pool-unavailable", **self.log_fields, stream_phase="streaming")
                return False
            if current is None:
                logger.warning("sse-redis-unavailable", **self.log_fields)
                return False
            if current is self.generation:
                return True
            if not await self.rotate(trigger="between_reads"):
                return False

    async def next_message(self, heartbeat_secs: float) -> Any:
        """One bounded read from the generation that is live right now.

        Returns the raw pub/sub message, ``None`` for an idle read, or
        :data:`STREAM_CLOSED` when the stream must end without ``event: done``.
        A rotation that landed since the previous read (or that surfaces as a
        driver error inside this one) is followed before any command runs on the
        retired pub/sub, so redis-py never re-dials the retired pool.
        """
        while True:
            if not await self._ensure_live_generation():
                return STREAM_CLOSED
            try:
                return await read_broker_message(
                    self.pubsub, heartbeat_secs, log_fields=self.log_fields
                )
            except Exception as exc:  # Why: classified; a deadline or cancellation re-raises.
                if not is_redis_connection_error(exc):
                    raise
                if not await self._follow_mid_read_error(exc):
                    return STREAM_CLOSED

    async def drain_message(self) -> Any:
        """One non-blocking read while a tree stream drains before ``done``.

        Returns the queued message, ``None`` when nothing is queued (the caller
        proceeds to ``event: done``), or :data:`STREAM_CLOSED` when the stream
        must end without it. The tree is already at rest here, so a rotation is
        NOT followed: the retired generation is marked and the stream closes
        without opening a subscription on the replacement it will not read.

        A host resolver that raises an unexpected error during this at-rest
        drain is treated as retired so an imminent completion is not aborted;
        an explicit pool outage or resolver timeout still fails closed without
        ``event: done``.
        """
        if not self.pool_ready():
            self.retired = True
            return STREAM_CLOSED
        try:
            current = await self.live_client()
        except TimeoutError:
            self.retired = True
            logger.warning(
                "sse-redis-unavailable",
                **self.log_fields,
                error_type="TimeoutError",
            )
            return STREAM_CLOSED
        except Exception as exc:
            self.retired = True
            logger.debug(
                "sse-redis-close-resolve-failed",
                **self.log_fields,
                error_type=type(exc).__name__,
            )
            return None
        if current is POOL_UNAVAILABLE:
            self.retired = True
            logger.warning("sse-pool-unavailable", **self.log_fields, stream_phase="streaming")
            return STREAM_CLOSED
        if current is None:
            logger.warning("sse-redis-unavailable", **self.log_fields)
            return STREAM_CLOSED
        if current is not self.generation:
            self.retired = True
            return None
        try:
            return await read_broker_message(
                self.pubsub,
                0.0,
                log_fields=self.log_fields,
                ignore_subscribe_messages=False,
            )
        except Exception as exc:  # Why: classify the driver error; everything else re-raises.
            if not is_redis_connection_error(exc):
                raise
            # The handle may outlive its owner (caller-owned Redis). Owner loss
            # during the read still ends the stream rather than becoming an outage.
            if not self.pool_ready():
                self.retired = True
                return STREAM_CLOSED
            if self.resolve_client is None:
                raise
            try:
                replacement = await self.live_client()
            except TimeoutError:
                self.retired = True
                logger.warning(
                    "sse-redis-unavailable",
                    **self.log_fields,
                    error_type="TimeoutError",
                )
                return STREAM_CLOSED
            except Exception as resolve_exc:
                self.retired = True
                logger.debug(
                    "sse-redis-close-resolve-failed",
                    **self.log_fields,
                    error_type=type(resolve_exc).__name__,
                )
                return None
            if replacement is POOL_UNAVAILABLE:
                self.retired = True
                logger.warning("sse-pool-unavailable", **self.log_fields, stream_phase="streaming")
                return STREAM_CLOSED
            if replacement is None or replacement is self.generation:
                raise
            self.retired = True
            return None

    async def _follow_mid_read_error(self, exc: BaseException) -> bool:
        """Rotate past a driver error raised mid-read, returning whether to read again.

        Re-raises *exc* untouched when no rotation cuts it short: the same
        client, or wiring that cannot be re-invoked, means the live generation
        itself failed (an outage, not a rotation), and no log line claims a
        followed rotation. The caller's loop owns the next read so a replacement
        retired during that read follows the same rule rather than escaping it.
        """
        if not self.pool_ready():
            self.retired = True
            return False
        if self.resolve_client is None:
            raise exc
        replacement = await self._resolve_live_client()
        if replacement is _RESOLVER_TIMED_OUT:
            return False
        if replacement is POOL_UNAVAILABLE:
            self.retired = True
            logger.warning("sse-pool-unavailable", **self.log_fields, stream_phase="streaming")
            return False
        if replacement is None or replacement is self.generation:
            raise exc
        return await self.rotate(trigger="mid_read_error")

    async def close(self) -> None:
        """Close the active generation (a superseded one skips ``UNSUBSCRIBE``)."""
        active = self.pubsub
        if active is None:
            return
        self.pubsub = None
        # Shielded as one unit with its staleness decision: a cancellation between
        # the two would otherwise leave the generation open.
        await shield_with_retrieval(self._close_active(active))

    async def _close_active(self, active: Any) -> None:
        """Final teardown of *active*, deciding ``UNSUBSCRIBE`` from the live owner."""
        await close_broker(
            active,
            self.channels,
            log_fields=self.log_fields,
            skip_unsubscribe=await self._teardown_is_retired(),
        )

    async def _teardown_is_retired(self) -> bool:
        """Whether the generation teardown holds is not the one the owner serves.

        ``retired`` records only the rotations this broker has already followed,
        so a rotation that landed after the last read (or after the opening
        subscribe, before the snapshot read failed) leaves it false. ``UNSUBSCRIBE``
        awaits connect/send, so issuing it there would re-dial the pool the owner
        just retired - the one thing every retirement path in this module avoids -
        so the live resolver is asked once more. A resolver that cannot answer
        (or exceeds its timeout) is treated as retired: teardown must not re-dial
        on a guess, must not hang ahead of SSE slot release, and must not mask
        the failure that ended the stream.
        """
        if self.retired:
            return True
        ready_probe = (
            self.teardown_pool_ready if self.teardown_pool_ready is not None else self.pool_ready
        )
        try:
            if not ready_probe():
                return True
        except Exception:
            return True
        try:
            return await self.live_client() is not self.generation
        except Exception as exc:  # Why: reported, then the safe close; never masks the failure.
            logger.debug(
                "sse-redis-close-resolve-failed",
                **self.log_fields,
                error_type=type(exc).__name__,
            )
            return True
