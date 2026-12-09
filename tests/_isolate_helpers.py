"""Shared helpers and fixtures for ``@actor(isolate=True)`` test suites."""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal, cast
from uuid import UUID

from pydantic import BaseModel

from taskq import WorkerSettings
from taskq._di import ProviderRegistry
from taskq._di.scopes import LoopScope, ProcessScope, ThreadScope
from taskq._ids import new_job_id, new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import JobRow
from taskq.backend.clock import SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.testing import InMemoryBackend
from taskq.worker._isolate import (
    IsolatedProcessPool,
    _child_env,
    verify_isolated_actors_resolvable,
)
from taskq.worker.deps import WorkerDeps
from taskq.worker.dispatch import dispatch_one_job
from tests._di_scopes import BootstrappedScopes, make_scopes
from tests.conftest import _FakePool

ISOLATE_TEST_DSN = "postgresql://taskq:taskq@localhost:5432/taskq"


def isolate_settings(**overrides: str) -> WorkerSettings:
    """Build ``WorkerSettings`` for isolated-actor tests with optional overrides."""
    data = {"TASKQ_PG_DSN": ISOLATE_TEST_DSN, **overrides}
    return WorkerSettings.load_from_dict(data)


def pid_is_gone(pid: int) -> bool:
    """Return True when OS process *pid* no longer exists."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def open_fd_count() -> int:
    """Return the current process's open file descriptor count (or -1 if unsupported)."""
    for path in ("/dev/fd", "/proc/self/fd"):
        if os.path.isdir(path):
            return len(os.listdir(path))
    return -1


def make_isolated_job(
    actor_name: str,
    payload: dict[str, object],
    *,
    worker_id: UUID | None = None,
    attempt: int = 1,
    max_attempts: int = 3,
    retry_kind: Literal["transient", "indefinite", "non_retryable"] = "transient",
    start_to_close: timedelta | None = None,
) -> JobRow:
    """Construct a claimed ``running`` :class:`JobRow` for dispatch/consumer tests."""
    now = SystemClock().now()
    return JobRow(
        id=new_job_id(),
        actor=actor_name,
        queue="default",
        status="running",
        payload=payload,
        payload_schema_ver=1,
        priority=0,
        attempt=attempt,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=now,
        created_at=now,
        started_at=now,
        locked_by_worker=worker_id,
        claim_epoch=1,
        start_to_close=start_to_close,
    )


@asynccontextmanager
async def open_isolated_pool(
    actors: Sequence[ActorRef[Any, Any]],
    **setting_overrides: str,
) -> AsyncGenerator[IsolatedProcessPool, None]:
    """Open an ``IsolatedProcessPool`` for *actors* and guarantee ``close()`` on exit."""
    settings = isolate_settings(**setting_overrides)
    specs = verify_isolated_actors_resolvable({ref.name: ref for ref in actors})
    pool = IsolatedProcessPool(specs=specs, settings=settings)
    await pool.open()
    try:
        yield pool
    finally:
        await pool.close()


@dataclass(slots=True)
class DispatchHarness:
    """Typed ``dispatch_one_job`` test harness built on real ``WorkerDeps``."""

    backend: InMemoryBackend
    settings: WorkerSettings
    deps: WorkerDeps
    worker_id: UUID
    registry: ProviderRegistry
    process_scope: ProcessScope
    thread_scope: ThreadScope
    loop_scope: LoopScope
    enqueuer: SubJobEnqueuer

    async def run(
        self,
        actor_ref: ActorRef[Any, Any],
        payload: dict[str, object],
        *,
        attempt: int = 1,
        max_attempts: int = 3,
        retry_kind: Literal["transient", "indefinite", "non_retryable"] = "transient",
        start_to_close: timedelta | None = None,
    ) -> tuple[str, JobRow]:
        job = make_isolated_job(
            actor_ref.name,
            payload,
            worker_id=self.worker_id,
            attempt=attempt,
            max_attempts=max_attempts,
            retry_kind=retry_kind,
            start_to_close=start_to_close,
        )
        self.backend._jobs[job.id] = job
        outcome = await dispatch_one_job(
            backend=self.backend,
            deps=self.deps,
            job=job,
            worker_id=self.worker_id,
            registry=self.registry,
            process_scope=self.process_scope,
            thread_scope=self.thread_scope,
            loop_scope=self.loop_scope,
            actor_ref=cast("ActorRef[BaseModel, BaseModel | None]", actor_ref),
            actor_config=actor_ref.config,
            clock=SystemClock(),
            enqueuer=self.enqueuer,
        )
        updated = await self.backend.get(job.id)
        assert updated is not None
        return outcome, updated


@asynccontextmanager
async def dispatch_harness(
    *,
    settings: WorkerSettings,
    isolated_pool: IsolatedProcessPool | None,
    slot_pool: Any = None,
    bootstrapped: bool = False,
) -> AsyncGenerator[DispatchHarness, None]:
    """Parameterized ``dispatch_one_job`` harness sharing one ``WorkerDeps`` setup."""
    backend = InMemoryBackend(clock=SystemClock())
    fake_pool = _FakePool()
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=cast("Any", fake_pool),
        heartbeat_pool=cast("Any", fake_pool),
        worker_pool=cast("Any", fake_pool),
        notify_conn=None,
        leader_conn=None,
        slot_pool=slot_pool,
        isolated_pool=isolated_pool,
    )
    registry = ProviderRegistry()
    enqueuer = SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=backend)
    if bootstrapped:
        async with BootstrappedScopes(registry, settings=settings) as scopes:
            yield DispatchHarness(
                backend=backend,
                settings=settings,
                deps=deps,
                worker_id=new_uuid(),
                registry=registry,
                process_scope=scopes.process_scope,
                thread_scope=scopes.thread_scope,
                loop_scope=scopes.loop_scope,
                enqueuer=enqueuer,
            )
    else:
        process_scope, thread_scope, loop_scope = make_scopes(registry)
        yield DispatchHarness(
            backend=backend,
            settings=settings,
            deps=deps,
            worker_id=new_uuid(),
            registry=registry,
            process_scope=process_scope,
            thread_scope=thread_scope,
            loop_scope=loop_scope,
            enqueuer=enqueuer,
        )


def isolate_subprocess_env() -> dict[str, str]:
    """Checkout-first ``PYTHONPATH`` covering both ``src/`` and the repository root."""
    env = _child_env()
    repo_root = str(Path(__file__).resolve().parents[1])
    parts = [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p]
    if repo_root not in parts:
        parts.append(repo_root)
    env["PYTHONPATH"] = os.pathsep.join(parts)
    return env
