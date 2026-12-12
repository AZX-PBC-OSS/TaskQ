"""Worker startup warning for progress publishes that cannot fan out.

Issue #341's consumer-side degradation chain is loud: the SSE endpoint
serves 503 ``redis_not_configured`` (web/progress.py), clients fall back
to 500 ms Postgres polling (client/_handle.py), and the ready-check
reports ``redis_configured`` (worker/health.py). The one silent link was
the worker side: ``context.py``'s per-call publish block keys on the
resolved Redis client, so with ``WorkerDeps.redis_client`` ``None`` the
publish is skipped quietly - the documented contract - and nothing at
boot names the resulting fanout gap. This pin holds that last link:
exactly one ``progress-fanout-unconfigured`` startup warning when the
worker's progress publishes will not fan out in real time, none when
they will.

Durable progress state still rides the Postgres flush, so this is a
latency degradation, not data loss; the warning surfaces the condition
at the only place that knows it before the first subscriber stares at a
polling stream.

Pure-Python unit tests - no PG required. Warnings are asserted as
actually emitted (event, level, fields) via ``structlog.testing.
capture_logs``, mirroring ``tests/test_worker_unconsumed_queue_warning.py``.
The call site inside ``_main`` is covered behaviourally by
``tests/test_worker_main.py``, which drives the real bootstrap with a
resolved (and an unresolved) Redis client.
"""

import structlog.testing

from taskq.worker._bootstrap import _emit_progress_fanout_unconfigured_warning

_EVENT = "progress-fanout-unconfigured"


def test_unresolved_client_warns_exactly_once() -> None:
    """``WorkerDeps.redis_client`` is ``None`` (no TASKQ_REDIS_URL, no
    caller-owned client, no factory) -> exactly one
    ``progress-fanout-unconfigured`` warning carrying a remedy that names
    a fix which actually wires the publish client."""
    with structlog.testing.capture_logs() as logs:
        _emit_progress_fanout_unconfigured_warning(None)

    matches = [e for e in logs if e["event"] == _EVENT]
    assert len(matches) == 1, f"exactly one warning expected: {logs}"
    entry = matches[0]
    assert entry["log_level"] == "warning"
    remedy = entry.get("remedy", "")
    assert "TASKQ_REDIS_URL" in remedy, "the remedy must name the env fix"
    assert "WorkerConnections" in remedy, (
        "the remedy must name the caller-owned client/factory fix: those "
        "wire the publish client with no URL set"
    )
    assert "DI provider" not in remedy, (
        "the remedy must not recommend the DI provider: a registered "
        "redis.asyncio.Redis provider serves the rate limiters but never "
        "reaches WorkerDeps.redis_client, so following it would leave the "
        "fanout off and the warning re-armed"
    )


def test_resolved_client_does_not_warn() -> None:
    """Any resolved client suppresses the warning, whatever its source:
    TASKQ_REDIS_URL, a caller-owned ``WorkerConnections.redis_client``,
    or a ``redis_client_factory`` all land in the same
    ``WorkerDeps.redis_client`` slot the publish block tests. The
    caller-owned shapes set no url and register no provider, so a
    predicate that re-checks the gate's (url-or-DI) conditions would
    warn on a working fanout."""
    with structlog.testing.capture_logs() as logs:
        _emit_progress_fanout_unconfigured_warning(object())  # any resolved client

    assert not [e for e in logs if e["event"] == _EVENT], logs
