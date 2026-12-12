"""Test-only helpers for TaskQ: FakeClock, InMemoryBackend, and stub utilities.

Every symbol here lives in ``taskq.testing``, never in ``taskq.backend``, so
production code does not pull in test-only helpers.

``run_until_drained``, ``tick_cancel_polling``, and ``register_cancel_event``
are methods on the re-exported :class:`InMemoryBackend` class.  The runner
logic lives in :mod:`taskq.testing._runner`.

Pytest fixtures are not re-exported here, they live in
:mod:`taskq.testing.fixtures` and are imported by
:mod:`tests.conftest` directly.  This avoids importing ``pytest`` /
``asyncpg`` at the ``taskq.testing`` top level.

``JobContext`` is the production :class:`taskq.context.JobContext`
subclassed with the harness's ``deps`` mapping and recorded progress sink,
so a context typed against the production class accepts it unchanged.
``make_job_context`` builds one from a payload alone.

OTel test utilities (``ListSpanExporter``, ``setup_tracer``, ``setup_meter``)
are not re-exported here, import them from ``taskq.testing.otel`` directly.
They require the ``[otel]`` extra (``opentelemetry-sdk``).

``di_test_harness`` resolves a registry's providers the way a worker boots,
with no database or worker process, and ``enqueue_and_dispatch_memory`` /
``enqueue_and_dispatch_pg`` drive one job through each backend's real claim
path. Both stay on this namespace, never on ``taskq``.

``isolated_logging_state`` (from :mod:`taskq.testing.logging`) runs a test
block against a clean TaskQ/structlog logging sandbox and restores the host's
exact state on exit; it pulls in no heavy dependency of its own.
"""

from taskq.testing.actor import (
    EmptyPayload,
    FakeBackend,
    StubActorConfig,
    as_backend,
    default_actor_config,
)
from taskq.testing.assertions import (
    assert_attempt,
    assert_has_event,
    assert_has_otel_event,
    assert_has_span,
    assert_job_status,
    assert_job_terminal,
    assert_transition_sequence,
    parse_detail,
    pg_now,
    plain_cli_output,
    wait_for,
    wait_for_condition,
    wait_for_job_status,
    wait_for_leader,
)
from taskq.testing.clock import FakeClock
from taskq.testing.di import DITestHarness, di_test_harness
from taskq.testing.health import unique_health_sock_path
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.job_context import JobContext, make_job_context
from taskq.testing.jobs import (
    enqueue_and_dispatch_memory,
    enqueue_and_dispatch_pg,
    error_info,
    make_enqueue_args,
    make_job_row,
)
from taskq.testing.logging import isolated_logging_state
from taskq.testing.pg import (
    DEFAULT_ACTORS,
    JobTriple,
    create_pending_job,
    create_running_job,
    create_worker,
    create_workered_running_job,
    get_job_triple,
    prune_terminal_jobs,
    reset_schema,
    seed_actors,
    setup_running_job,
    truncate_schema,
)
from taskq.testing.settings import make_integration_settings, make_integration_settings_dict
from taskq.testing.spy import WarningSpy
from taskq.types import ArchiveExpiryResult, PruneResult

__all__ = [
    "DEFAULT_ACTORS",
    "ArchiveExpiryResult",
    "DITestHarness",
    "EmptyPayload",
    "FakeBackend",
    "FakeClock",
    "InMemoryBackend",
    "JobContext",
    "JobTriple",
    "PruneResult",
    "StubActorConfig",
    "WarningSpy",
    "as_backend",
    "assert_attempt",
    "assert_has_event",
    "assert_has_otel_event",
    "assert_has_span",
    "assert_job_status",
    "assert_job_terminal",
    "assert_transition_sequence",
    "create_pending_job",
    "create_running_job",
    "create_worker",
    "create_workered_running_job",
    "default_actor_config",
    "di_test_harness",
    "enqueue_and_dispatch_memory",
    "enqueue_and_dispatch_pg",
    "error_info",
    "get_job_triple",
    "isolated_logging_state",
    "make_enqueue_args",
    "make_integration_settings",
    "make_integration_settings_dict",
    "make_job_context",
    "make_job_row",
    "parse_detail",
    "pg_now",
    "plain_cli_output",
    "prune_terminal_jobs",
    "reset_schema",
    "seed_actors",
    "setup_running_job",
    "truncate_schema",
    "unique_health_sock_path",
    "wait_for",
    "wait_for_condition",
    "wait_for_job_status",
    "wait_for_leader",
]
