"""Worker entrypoint for the example application.

Runs ``apply_pending_locked`` at startup so two worker replicas starting
simultaneously do not race, then hands off to ``worker_main``.  All
configuration flows through ``WorkerSettings.load()``; ``TASKQ_QUEUES=examples``
is set in docker-compose, not here.

A custom DI registry is built via :func:`examples.actors.di.build_registry`
and passed to ``worker_main`` so that ``FakeHttpClient`` (LOOP scope) and
``FakeDb`` (TRANSIENT scope) are available for injection into actors.
"""

import asyncio
import sys
from typing import Any

# Importing the workflow modules registers their WorkflowApps for the boot
# projection and populates the definition registry the fleet-claimed execution
# door resolves step bodies from. Without either module, a queue-routed claim
# of that app's workflow node is a foreign step key.
import examples.fastapi_app.workflows  # pyright: ignore[reportUnusedImport]  # Why: the import registers the FastAPI example's workflow definitions and cohort projections; queue-routed claims resolve their step bodies from this registry.
import examples.workflows  # noqa: F401  # pyright: ignore[reportUnusedImport]  # Why: the import registers workflow definitions and cohort projections; nothing here calls it directly, yet queue-routed claims must resolve step bodies.
from examples.actors import (
    batch_counter,
    batch_finalizer,
    capped_job,
    count_words,
    counter,
    db_lookup_actor,
    deduplicated,
    deferred,
    fan_out,
    fetch_actor,
    file_processor,
    flaky,
    generate_thumbnail,
    inmemory_rate_limited,
    process_csv_chunk,
    process_csv_upload,
    reserved,
    send_digest_email,
    singleton_job,
    snoozer,
    step_one,
    step_two,
    summer,
    tagged_lower,
    tagged_upper,
    ticker,
    token_rate_limited,
    window_rate_limited,
)
from examples.actors.di import build_registry
from examples.fastapi_app.actors import process_item
from taskq import ActorRef
from taskq.migrate import apply_pending_locked
from taskq.settings import WorkerSettings
from taskq.worker.run import worker_main

ACTORS: dict[str, ActorRef[Any, Any]] = {
    "counter": counter,
    "flaky": flaky,
    "snoozer": snoozer,
    "deferred": deferred,
    "window_rate_limited": window_rate_limited,
    "token_rate_limited": token_rate_limited,
    "inmemory_rate_limited": inmemory_rate_limited,
    "reserved": reserved,
    # chained actors
    "step_one": step_one,
    "step_two": step_two,
    "fan_out": fan_out,
    # batch actors
    "batch_counter": batch_counter,
    "batch_finalizer": batch_finalizer,
    # di actors
    "fetch": fetch_actor,
    "db_lookup": db_lookup_actor,
    # advanced actors
    "singleton_job": singleton_job,
    "capped_job": capped_job,
    "deduplicated": deduplicated,
    "summer": summer,
    # cron actors
    "ticker": ticker,
    # progress actors
    "file_processor": file_processor,
    # tagged actors
    "tagged_lower": tagged_lower,
    "tagged_upper": tagged_upper,
    # sync actor
    "count_words": count_words,
    # fastapi_app demo actor
    "process_item": process_item,
    # real-world scenario actors
    "send_digest_email": send_digest_email,
    "process_csv_upload": process_csv_upload,
    "process_csv_chunk": process_csv_chunk,
    "generate_thumbnail": generate_thumbnail,
}

# The workgroup supervisor and the `taskq worker` CLI spawn plain
# `taskq worker` subprocesses, which CAN register application DI providers:
# `taskq worker --di-registry`, the child's TASKQ_DI_REGISTRY, or the
# workgroup TOML's [defaults].di_registry / [[workers]].di_registry name a
# module:attr ref the child resolves at startup (see docs/guides/workgroups.md).
# examples/workgroup.toml keeps the subprocess-facing CLI_ACTORS registry,
# which runs with no application DI wiring at all. To serve the DI actors
# (fetch, db_lookup, send_digest_email) from a workgroup, point its actors key
# at examples.worker:ACTORS and add di_registry =
# "examples.actors.di:build_registry" under [defaults]. Both actor sets serve
# Redis-backed rate limits (window_rate_limited, token_rate_limited), so the
# children need TASKQ_REDIS_URL either way.
# (batch_finalizer's `db: asyncpg.Pool` needs no application provider: the
# worker auto-registers its own pool when none is declared.)
CLI_ACTORS: dict[str, ActorRef[Any, Any]] = {
    name: ref
    for name, ref in ACTORS.items()
    if name not in ("fetch", "db_lookup", "send_digest_email")
}


if __name__ == "__main__":
    settings = WorkerSettings.load()

    asyncio.run(
        apply_pending_locked(str(settings.resolved_pg_dsn_direct), schema=settings.schema_name)
    )
    # ignore_sigterm_on_exit: this process's next act is its own death, so
    # a redundant stop-signal landing after the drain must not replace its
    # exit status with -15 (see worker_main's docstring for the mechanism
    # and why a library caller must leave the flag alone).
    sys.exit(
        worker_main(
            settings,
            actor_registry=ACTORS,
            di_registry=build_registry(),
            ignore_sigterm_on_exit=True,
        )
    )
