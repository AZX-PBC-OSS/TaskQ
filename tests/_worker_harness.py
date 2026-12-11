"""Private test-only worker entry point.

Invoked via ``sys.executable -m tests._worker_harness`` by integration
tests. Loads ``WorkerSettings`` from the environment and runs the
production ``_main`` bootstrap.

Optional environment hooks for integration suites that need exporter setup,
a registered workflow/actor, or a readiness file at the live-loop boundary:

- ``WORKER_HARNESS_CONFIGURE_EXPORTERS=1``: call
  ``configure_exporters(settings)`` before entering ``_main`` (matching
  ``taskq worker``'s boot order).
- ``WORKER_HARNESS_WORKFLOW_NAME=<name>``: register a minimal workflow under
  ``<name>`` and a no-op actor on ``WORKER_HARNESS_ACTOR_QUEUE`` (default
  ``"wf_progress_alert"``).
- ``WORKER_HARNESS_READY_PATH=<path>``: pass a ``ready_event`` to ``_main``
  and write ``"ready\\n"`` to ``<path>`` once the live loop begins.

The worker is driven through ``run_worker_to_exit`` so the spawn path
shares the entrypoint teardown guard: the loop's close restores SIG_DFL,
and a stop signal landing in the teardown window must not replace the
worker's exit status with ``-15``.
"""

import asyncio
import contextlib
import os
import sys
from pathlib import Path
from typing import Any

from taskq.settings import WorkerSettings
from taskq.worker.run import _main, run_worker_to_exit


def _register_harness_workflow(
    workflow_name: str, actor_queue: str
) -> tuple[dict[str, Any], object]:
    """Register a minimal workflow and companion actor for worker integration tests.

    Returns ``(actor_registry, wf_app)`` — callers must keep ``wf_app`` alive
    because ``WorkflowApp`` registers weakly with the boot projection.
    """
    from pydantic import BaseModel

    from taskq import JobContext, actor
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

    class _HarnessPayload(BaseModel):
        value: int = 1

    @actor(name=f"{actor_queue}_actor", queue=actor_queue)
    async def _harness_actor(payload: _HarnessPayload, ctx: JobContext[_HarnessPayload]) -> None:
        del payload, ctx
        return None

    wf_app = WorkflowApp()

    async def _step_body(ctx: StepContext) -> None:
        del ctx
        return None

    @wf_app.workflow(workflow_name)
    def _workflow() -> Promise[None]:
        return build(step(_step_body, key="join_wait"))

    return {_harness_actor.name: _harness_actor}, wf_app


async def _run_with_ready_file(
    settings: WorkerSettings,
    *,
    actor_registry: dict[str, Any] | None,
    ready_path: Path,
) -> int:
    """Run ``_main`` and write *ready_path* once ``ready_event`` fires."""
    ready = asyncio.Event()
    worker = asyncio.create_task(_main(settings, actor_registry=actor_registry, ready_event=ready))
    ready_waiter = asyncio.create_task(ready.wait())
    try:
        done, _ = await asyncio.wait({worker, ready_waiter}, return_when=asyncio.FIRST_COMPLETED)
        if worker in done:
            return await worker
        await asyncio.to_thread(ready_path.write_text, "ready\n", encoding="utf-8")
        return await worker
    finally:
        if not ready_waiter.done():
            ready_waiter.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ready_waiter


def _entrypoint() -> int:
    settings = WorkerSettings.load()
    if os.environ.get("WORKER_HARNESS_CONFIGURE_EXPORTERS") == "1":
        from taskq.obs import configure_exporters

        configure_exporters(settings)

    actor_registry: dict[str, Any] | None = None
    _keepalive_wf_app: object | None = None
    workflow_name = os.environ.get("WORKER_HARNESS_WORKFLOW_NAME")
    if workflow_name:
        actor_queue = os.environ.get("WORKER_HARNESS_ACTOR_QUEUE", "wf_progress_alert")
        actor_registry, _keepalive_wf_app = _register_harness_workflow(workflow_name, actor_queue)

    ready_path_env = os.environ.get("WORKER_HARNESS_READY_PATH")
    if ready_path_env:
        coro = _run_with_ready_file(
            settings,
            actor_registry=actor_registry,
            ready_path=Path(ready_path_env),
        )
    elif actor_registry is not None:
        coro = _main(settings, actor_registry=actor_registry)
    else:
        coro = _main(settings)
    return run_worker_to_exit(coro)


if __name__ == "__main__":
    try:
        sys.exit(_entrypoint())
    except KeyboardInterrupt:
        sys.exit(0)
