"""Shared isolation, resident-set, and environment helpers for the benchmarks.

The benchmarks run against either a caller-provided PostgreSQL DSN or a
short-lived container they provision themselves. Both paths need the same
guarantees: a unique schema per run, ownership labels and a unique name on a
self-provisioned container, dynamic host port allocation, clean teardown in
``finally``, and a consistent environment metadata record in the output JSON.
The resident-set readers are shared by the soak benchmarks so both report the
same quantity.
"""

from __future__ import annotations

import asyncio
import os
import platform
import secrets
import statistics
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg

from taskq.testing._shared_containers import creator_labels  # pyright: ignore[reportPrivateUsage]


@dataclass(frozen=True)
class ProvisionedPostgres:
    """A benchmark-owned PostgreSQL container and its connection details."""

    dsn: str
    container: str
    port: int
    image: str


def unique_schema(prefix: str) -> str:
    """Return a per-run schema identifier under PostgreSQL's 63-byte limit."""
    return f"{prefix}_{secrets.token_hex(4)}".lower()


def artifact_path(
    results_dir: Path,
    canonical_name: str,
    *,
    smoke: bool,
    out: str | None = None,
) -> Path:
    """Resolve the output JSON path without clobbering canonical artifacts on smoke runs."""
    if out is not None:
        return Path(out)
    if not smoke:
        return results_dir / canonical_name
    canonical = Path(canonical_name)
    return results_dir / f"{canonical.stem}.smoke{canonical.suffix}"


def _run(cmd: list[str]) -> str:
    # Why noqa: the benchmark's own fixed docker arguments, never user input.
    out = subprocess.run(cmd, check=True, capture_output=True, text=True)  # noqa: S603  # Why: benchmark-controlled docker CLI invocation.
    return out.stdout.strip()


def _published_port(container: str) -> int:
    out = _run(["docker", "port", container, "5432/tcp"])
    line = out.splitlines()[0]
    return int(line.rsplit(":", 1)[1])


def start_postgres_container(
    *,
    name_prefix: str,
    image: str,
    server_flags: Sequence[str],
) -> ProvisionedPostgres:
    """Start a uniquely named PostgreSQL container on a dynamic host port."""
    container = f"{name_prefix}-{secrets.token_hex(4)}"
    label_args: list[str] = []
    for key, value in creator_labels().items():
        label_args += ["--label", f"{key}={value}"]
    cmd = [
        "docker",
        "run",
        "-d",
        "--rm",
        "--name",
        container,
        *label_args,
        "-e",
        "POSTGRES_USER=taskq",
        "-e",
        "POSTGRES_PASSWORD=taskq",
        "-e",
        "POSTGRES_DB=taskq",
        "-p",
        "127.0.0.1::5432",
        image,
        "postgres",
        *server_flags,
    ]
    created = False
    try:
        _run(cmd)
        created = True
        port = _published_port(container)
    except BaseException:
        if created:
            stop_postgres_container(container)
        raise
    return ProvisionedPostgres(
        dsn=f"postgresql://taskq:taskq@127.0.0.1:{port}/taskq",
        container=container,
        port=port,
        image=image,
    )


def stop_postgres_container(container: str | None) -> None:
    """Remove one container this process created, leaving other runs untouched."""
    if container is None:
        return
    proc = subprocess.run(  # noqa: S603  # Why: teardown of this run's uniquely named container.
        ["docker", "rm", "-f", container],  # noqa: S607  # Why: docker is resolved from PATH.
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 and "No such container" not in proc.stderr:
        print(
            f"warning: failed to remove container {container}: {proc.stderr.strip()}",
            file=sys.stderr,
        )


async def wait_ready(dsn: str, *, label: str = "postgres", tries: int = 90) -> None:
    last: Exception | None = None
    for _ in range(tries):
        try:
            conn = await asyncpg.connect(dsn)
            await conn.close()
            return
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            last = exc
            await asyncio.sleep(1)
    raise RuntimeError(f"{label} never became ready: {last}")


async def drop_schema(dsn: str, schema: str) -> None:
    """Drop a benchmark-owned schema, reporting but not masking a cleanup failure."""
    try:
        conn = await asyncpg.connect(dsn)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        print(f"warning: could not connect to drop schema {schema}: {exc}", file=sys.stderr)
        return
    try:
        await conn.execute(
            f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'
        )  # Why: schema is a per-run identifier generated by unique_schema.
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        print(f"warning: could not drop schema {schema}: {exc}", file=sys.stderr)
    finally:
        await conn.close()


async def environment_metadata(
    dsn: str,
    *,
    mode: str,
    flags: Mapping[str, Any],
) -> dict[str, Any]:
    """Record runtime, server, and invocation metadata for an artifact."""
    conn = await asyncpg.connect(dsn)
    try:
        pg_version = await conn.fetchval("SHOW server_version")
    finally:
        await conn.close()
    return {
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "postgres_version": pg_version,
        "timestamp": datetime.now(UTC).isoformat(),
        "mode": mode,
        "flags": dict(flags),
    }


def read_rss_kib() -> int:
    """Return this process's current resident set in KiB.

    Linux reads ``VmRSS`` from ``/proc/self/status``; macOS and other Unix
    hosts fall back to ``ps -o rss=`` for the current pid.
    """
    status_path = Path("/proc/self/status")
    if status_path.is_file():
        with status_path.open(encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
        raise RuntimeError("VmRSS not found in /proc/self/status")
    out = subprocess.run(  # noqa: S603  # Why: fixed ps arguments for this process only.
        ["ps", "-o", "rss=", "-p", str(os.getpid())],  # noqa: S607  # Why: ps is resolved from PATH.
        check=True,
        capture_output=True,
        text=True,
    )
    return int(out.stdout.strip())


def slope_per_job(samples: list[tuple[int, int]]) -> float:
    """Least-squares slope of RSS (KiB) against jobs completed, in bytes per job."""
    if not samples:
        raise RuntimeError("no RSS samples were collected")
    xs, ys = zip(*samples, strict=True)
    if len(set(xs)) < 2:
        raise RuntimeError("RSS slope requires at least two distinct job-count samples")
    return statistics.linear_regression(xs, ys).slope * 1024  # KiB/job to bytes/job
