"""Isolated sync-actor workloads for the process isolation system scenario.

Both actors are module-level functions in an importable module so the
production isolated child process can resolve them by module and qualname.
The crashing actor writes its child PID, waits on a filesystem gate, and
exits through ``os._exit`` so the test can prove the parent worker contains
the death as ``IsolatedProcessCrashedError`` while it is still alive.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from taskq import ActorRef, RetryPolicy, actor

ISO_PRIMARY_QUEUE = "credential_isolate_primary"
ISO_SIBLING_QUEUE = "credential_isolate_sibling"

_NO_RETRY = RetryPolicy(kind="transient", max_attempts=1)


class IsolateCrashPayload(BaseModel):
    marker_path: str
    gate_path: str
    exit_code: int = 23


class IsolateComputePayload(BaseModel):
    value: int
    marker_path: str | None = None


def _write_marker(path: str, value: str) -> None:
    target = Path(path)
    pending = target.with_name(f"{target.name}.tmp.{os.getpid()}")
    pending.write_text(value, encoding="utf-8")
    os.replace(pending, target)


@actor(
    name="credential_isolate_crash_job",
    queue=ISO_PRIMARY_QUEUE,
    isolate=True,
    retry=_NO_RETRY,
)
def credential_isolate_crash_job(payload: IsolateCrashPayload) -> dict[str, object]:
    _write_marker(payload.marker_path, str(os.getpid()))
    gate = Path(payload.gate_path)
    deadline = time.monotonic() + 120.0
    while not gate.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    os._exit(payload.exit_code)


@actor(
    name="credential_isolate_compute_job",
    queue=ISO_SIBLING_QUEUE,
    isolate=True,
)
def credential_isolate_compute_job(payload: IsolateComputePayload) -> dict[str, object]:
    if payload.marker_path is not None:
        _write_marker(payload.marker_path, str(os.getpid()))
    return {"pid": os.getpid(), "result": payload.value * 2}


ACTORS: dict[str, ActorRef[Any, Any]] = {
    "credential_isolate_crash_job": credential_isolate_crash_job,
    "credential_isolate_compute_job": credential_isolate_compute_job,
}
