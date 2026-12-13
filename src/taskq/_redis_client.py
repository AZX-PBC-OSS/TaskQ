"""The single construction point for every Redis client TaskQ builds itself.

The redis exposure audit found all internal clients built with bare
``redis_async.from_url(...)`` plus the fork-guard connection class: no
health checks, no TCP keepalive, no retry. The exposed surface was
``TaskQ.stream()``/``JobHandle.progress_stream``'s pubsub — an idle-closed
broker connection raised a raw ``redis.ConnectionError`` into the user's
``async for`` (redis-py 8.1's internal PubSub retry is ``retries=0`` unless
the client passes one); the fail-closed surfaces (rate limiting, the
worker's terminal publish, the admin UI) were safe but noisy, every blip
surfacing as a WARNING and a limiter retry budget.

Every client TaskQ constructs from ``TASKQ_REDIS_URL`` (or an equivalent
``redis_url=`` setting) comes from :func:`build_redis_client`, which layers
the resilience defaults over the fork-guard:

- ``health_check_interval=30`` — a connection idle 30s gets a ``PING``
  before reuse, so a broker-side idle drop is detected and healed instead
  of failing the next real command (and a pubsub connection's blocked read
  is covered by the retry arm below).
- ``socket_keepalive=True`` — TCP keepalive probes hold the socket through
  stateful middleboxes and NAT gateways that silently reap idle TCP
  (TCP-only: ``redis://`` and ``rediss://`` carry it, a ``unix://`` URL
  does not — ``UnixDomainSocketConnection`` subclasses
  ``AbstractConnection`` directly, not TCP ``Connection``, and rejects the
  option at instantiation).
- ``retry`` — :class:`~redis.asyncio.retry.Retry` with
  :class:`~redis.backoff.ExponentialBackoff` (0.02s base, 0.1s cap, 1
  attempt) and ``retry_on_error=[ConnectionError, TimeoutError]``. The
  retry is inherited by every connection the pool hands out — including a
  pubsub connection, whose blocked ``get_message`` read reconnects and
  re-subscribes (via redis-py's ``on_connect`` callback) instead of
  escaping the kill/idle-drop into the consumer. one attempt is the
  doctrine (see ``RETRY_RETRIES``): the retry buys the reconnect, never
  the outage — a multi-attempt budget measured starving the worker's
  dispatcher tick on real CI runners.

``socket_timeout`` IS pinned — to redis-py 8.x's own asyncio default
(5s, ``redis._defaults.DEFAULT_SOCKET_TIMEOUT``). This is a
bound-pin, not a change: a bare ``from_url`` already runs every
command read under that 5s socket timeout today, and pubsub's
blocking read is unaffected by it either way (``PubSub.parse_response``
hands ``math.inf`` to ``read_response`` when ``block=True``,
overriding the socket timeout explicitly). The pin exists because the
bounded wall of the fail-closed surfaces DEPENDS on it: the rate
limiter's ``with_pg_fallback`` wraps its redis call in no
application-level ``wait_for`` — against a black-holed broker (a
peer that accepts TCP and never answers) the only bound on each read
is the socket timeout, and the limiter's
``RateLimitDependencyUnavailable`` fires only after that bound
multiplies out (measured at the original 3-attempt retry: ≈ 84s per
acquire; scaling the same measurement to the 1-attempt retry: ≈ 42s
per acquire, ≈ 126s through the limiter's 3 attempts — bounded, never
infinite). redis-py's
asyncio socket-timeout default was ``None`` for years before 8.0;
within the ``redis>=8.0.1,<9`` range a future minor could revert it,
which would turn that bounded ~126s into an unbounded hang with the
fail-closed classification never reached. Pinning the value makes the
bound structural instead of inherited.

These are defaults, not policy: :func:`build_redis_resilience_kwargs` is
shared by both :func:`build_redis_client` and
:func:`taskq.auth.make_redis_client_factory`, so TaskQ-built static and
credential-provider Redis clients carry the same timeouts, keepalive,
health checks, retry policy, and optional RESP protocol version. Only
caller-supplied ``redis_client=`` instances and custom non-TaskQ
``redis_client_factory=`` callables bypass these defaults — see
``docs/guides/managed-identities.md`` for the kwargs a custom factory
should set on its own clients.

:func:`is_redis_connection_error` is the one classifier every surface that
follows a live Redis client across a credential rotation shares (the Python
client's progress transport and the HTTP progress stream). It lives beside
the builders so the optional ``[redis]`` extra stays lazy at a single leaf
rather than being re-imported at each call site that needs it.
"""

from __future__ import annotations

import asyncio
from typing import Any, Final, Literal
from urllib.parse import urlparse

from taskq._forkguard import guarded_redis_connection_class

type RedisProtocol = Literal[2, 3]
"""Supported Redis wire protocol versions (RESP2 or RESP3)."""

VALID_REDIS_PROTOCOLS: Final[frozenset[int]] = frozenset({2, 3})
"""Closed set of accepted Redis RESP protocol versions."""

HEALTH_CHECK_INTERVAL_SECS: float = 30.0
"""Idle seconds before a TaskQ-built client health-checks a connection."""

RETRY_RETRIES: int = 1
"""Retry attempts for transient connection errors on TaskQ-built clients.

ONE attempt, deliberately. The retry buys the RECONNECT — a command that
consumed a dropped pooled connection gets exactly one fresh-connect
attempt, which lands in milliseconds when the broker is alive — and never
the OUTAGE: the fail-closed surfaces own that. An earlier draft's
3-attempt/1.0s-cap budget was measured (3/3 runs, both supported Pythons)
starving the worker's dispatcher of its funded tick budget: the rate limiter's acquire runs inside the dispatcher's
~4.5s funded tick, and a 3-attempt retry multiplies every dead-broker
command to ~0.35s — the acquire alone consumed the tick, the claim rolled
back with it, and the probe's cancel escalation never landed (zero
cancellation phase transitions, zero abandonments). One cheap attempt
keeps the reconnect contract (the e2e pooled-drop pin) while the outage
degrades at the fail-closed surfaces' own budgets, not the client's."""

RETRY_BACKOFF_CAP_SECS: float = 0.1
RETRY_BACKOFF_BASE_SECS: float = 0.02

SOCKET_TIMEOUT_SECS: float = 5.0
"""Per-read socket timeout, pinned to redis-py 8.x's asyncio default.

A bound-pin, not a restriction: a bare ``from_url`` already runs under
this default today. It is stated explicitly so the fail-closed surfaces'
bounded wall (see the module docstring) survives a redis-py minor that
reverts the default to ``None``. Pubsub blocking reads override it with
``math.inf`` — this value never bounds a blocked pubsub read.
"""

SOCKET_CONNECT_TIMEOUT_SECS: float = 5.0
"""Dialing budget, pinned to redis-py 8.x's asyncio default.

The connect phase's only bound otherwise: redis-py 8 defaults
``socket_connect_timeout`` to 5s independently of ``socket_timeout``, so
the fail-closed bounded wall already includes it (a black-holed broker
- a peer that drops SYN - burns this budget per attempt, and the rate
limiter's ≈42s acquire measurement assumes it). Stated explicitly for
the same reason as ``SOCKET_TIMEOUT_SECS``: a redis-py minor that moves
the default would silently move the wall this tree's fail-closed math
stands on. The TEST broker fixtures dial with a different, deliberately
generous budget — ``taskq.testing.fixtures.TEST_REDIS_CONNECT_TIMEOUT_SECS``
— because a loaded runner's container DNS is setup weather, not
unavailability.
"""


def validate_redis_protocol(protocol: object) -> RedisProtocol | None:
    """Validate an optional Redis RESP wire protocol version.

    Accepts ``None`` (use the URL's ``?protocol=`` parameter or redis-py's
    default), ``2`` (RESP2), or ``3`` (RESP3). Rejects booleans, floats,
    strings, and integers outside ``{2, 3}`` with :class:`ValueError`.
    """
    if protocol is None:
        return None
    if isinstance(protocol, bool) or not isinstance(protocol, int):
        raise ValueError(
            f"redis protocol must be 2, 3, or None, got {protocol!r} ({type(protocol).__name__})"
        )
    if protocol == 2:
        return 2
    if protocol == 3:
        return 3
    raise ValueError(
        f"redis protocol must be one of {sorted(VALID_REDIS_PROTOCOLS)}, got {protocol!r}"
    )


def _redis_import_error(exc: ImportError) -> ImportError:
    """The single ``[redis]``-missing answer every TaskQ builder gives.

    The raise site chains the underlying ``ModuleNotFoundError`` with
    ``from exc``, so the traceback still names the module that failed;
    only the message gains the install hint a bare import error lacks.
    """
    return ImportError(
        "Redis support is configured but the [redis] extra is not installed. "
        "Install it with: pip install 'taskq-py[redis]'"
    )


def is_redis_connection_error(exc: BaseException) -> bool:
    """Whether *exc* is redis-py's own ``ConnectionError``.

    The classification a rotation-follower acts on: a driver connection error
    means the generation it was reading may have been retired underneath it,
    so a replacement is worth resolving. It is deliberately strict about what
    counts. ``redis.exceptions.ConnectionError`` only, never builtin
    ``ConnectionError``, ``TimeoutError`` or ``CancelledError``: a bound this
    code armed itself expiring (an ``asyncio`` deadline) or a cancelled task is
    the stream's own outcome to report, and re-reading it as a broker failure
    would rotate a stream away from a healthy generation.

    Lazy import: this module stays importable, and its callers runnable,
    without the optional ``[redis]`` extra, and the classification runs on
    whatever error escapes a broker loop (a read deadline or a cancelled task
    among them, with no driver involved at all). An absent driver therefore
    answers ``False`` - nothing can be its ``ConnectionError`` - rather than
    letting the ``ImportError`` replace the error being classified.
    """
    try:
        from redis.exceptions import ConnectionError as RedisConnectionError
    except ImportError:
        return False
    return isinstance(exc, RedisConnectionError)


MAX_CONTROL_ACKS_PER_READ: Final[int] = 16
"""Maximum pub/sub control acknowledgements skipped within a single read call."""


def is_publish_message(raw_msg: Any) -> bool:
    """Whether a pub/sub dict carries a published payload rather than a control ack."""
    msg_type: object = raw_msg.get("type")
    return msg_type is None or msg_type in ("message", "pmessage", "smessage")


async def read_pubsub_message(pubsub: Any, timeout_secs: float) -> Any:
    """Read one published message within *timeout_secs*, skipping broker control acks.

    Passing ``ignore_subscribe_messages=True`` directly to redis-py returns
    ``None`` immediately on each ``subscribe``/``unsubscribe`` ack, which looks
    like a poll/heartbeat timeout right after subscribe and can trigger
    premature reconciliation or spurious keepalives while live events are
    queued behind it.

    Uses the running event loop's clock (``loop.time()``) so callers' injected
    failure-budget clocks are untouched and the remaining timeout agrees with
    ``asyncio.timeout``.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_secs
    for _ in range(MAX_CONTROL_ACKS_PER_READ + 1):
        remaining = max(0.0, deadline - loop.time())
        raw_msg: Any = await pubsub.get_message(
            ignore_subscribe_messages=False,
            timeout=remaining,
        )
        if raw_msg is None or is_publish_message(raw_msg):
            return raw_msg
        if loop.time() >= deadline:
            return None
    return None


def build_redis_resilience_kwargs(
    url: str,
    *,
    protocol: RedisProtocol | None = None,
) -> dict[str, Any]:
    """Build fresh per-call resilience kwargs shared by TaskQ Redis builders.

    Validates *protocol* eagerly before importing ``redis`` so malformed
    configuration fails fast, even from untyped callers passing values outside
    the closed ``{2, 3, None}`` set. Each call constructs a fresh ``Retry`` and
    ``retry_on_error`` list because retry/backoff instances carry per-attempt
    state and must never be shared across clients.

    ``socket_keepalive=True`` is included for TCP URLs and omitted for
    ``unix://`` URLs, whose connection class rejects TCP-only socket options.
    ``protocol`` is included only when *protocol* is not ``None`` so URL
    ``?protocol=`` query parameters and redis-py defaults remain intact when
    unset.
    """
    validated = validate_redis_protocol(protocol)

    # Call-time imports: the [redis] extra is optional at module scope, and
    # a missing extra raises with the install hint rather than a bare
    # ModuleNotFoundError (the one message every TaskQ Redis construction
    # site answers with).
    try:
        from redis.asyncio.retry import Retry
        from redis.backoff import ExponentialBackoff
        from redis.exceptions import ConnectionError as RedisConnectionError
        from redis.exceptions import TimeoutError as RedisTimeoutError
    except ImportError as exc:
        raise _redis_import_error(exc) from exc

    kwargs: dict[str, Any] = {
        "health_check_interval": HEALTH_CHECK_INTERVAL_SECS,
        "socket_timeout": SOCKET_TIMEOUT_SECS,
        "socket_connect_timeout": SOCKET_CONNECT_TIMEOUT_SECS,
        "retry": Retry(
            ExponentialBackoff(cap=RETRY_BACKOFF_CAP_SECS, base=RETRY_BACKOFF_BASE_SECS),
            retries=RETRY_RETRIES,
        ),
        "retry_on_error": [RedisConnectionError, RedisTimeoutError],
    }
    # socket_keepalive is a TCP socket option; a unix:// connection is not
    # a TCP stream and its class rejects the kwarg at instantiation.
    if urlparse(url).scheme != "unix":
        kwargs["socket_keepalive"] = True
    if validated is not None:
        kwargs["protocol"] = validated
    return kwargs


def build_redis_client(
    url: str,
    *,
    decode_responses: bool = False,
    protocol: RedisProtocol | None = None,
) -> Any:
    """Build the one redis client shape every TaskQ-internal surface uses.

    ``redis.asyncio.from_url`` over *url* with the scheme-appropriate
    fork-guard connection class (``rediss://`` gets a guarded
    ``SSLConnection``, ``unix://`` a guarded
    ``UnixDomainSocketConnection``, ``redis://`` the guarded plaintext
    ``Connection`` — redis-py lets a caller-supplied ``connection_class=``
    overwrite its own scheme detection, so the guard must resolve the
    scheme itself; a forked child's command write is refused before a byte
    reaches the inherited socket) plus the shared resilience defaults from
    :func:`build_redis_resilience_kwargs`.

    ``protocol`` optionally pins the Redis wire protocol (``2`` for RESP2,
    ``3`` for RESP3). Leaving it ``None`` omits the kwarg so redis-py's
    default or an explicit ``?protocol=`` query parameter in *url* applies.

    ``decode_responses`` keeps every construction site's explicit bytes mode
    (raw bytes are safer for binary payloads and cluster-safe across
    shards); the admin UI passes ``False`` explicitly as before.
    """
    kwargs = build_redis_resilience_kwargs(url, protocol=protocol)
    # Call-time import: the [redis] extra is optional at the module level,
    # the same discipline every other construction site follows, and a
    # missing extra raises with the install hint rather than a bare
    # ModuleNotFoundError.
    try:
        from redis.asyncio import from_url  # noqa: TID251  # Why: this IS the sanctioned construction seam — build_redis_client's scheme-aware fork guard and resilience defaults are applied here, so the raw call is the definition, not a bypass.
    except ImportError as exc:
        raise _redis_import_error(exc) from exc

    kwargs["decode_responses"] = decode_responses
    kwargs["connection_class"] = guarded_redis_connection_class(url)
    return from_url(url, **kwargs)
