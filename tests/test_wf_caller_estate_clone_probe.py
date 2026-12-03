"""The caller-owned door's estate proof against a PHYSICALLY cloned cluster.

``verify_caller_transaction`` refuses a caller connection that is not on the
fan-out pool's own estate. Its proof of "the same estate" pairs the control
file's ``system_identifier`` (``pg_control_system()``) with
``pg_postmaster_start_time()``, compared between the caller's connection and a
fresh dial of the pool's own connect target.

``system_identifier`` alone is insufficient because it is assigned by
``initdb`` and travels with the cluster's ``pg_control``: every *physical* copy
of an estate — a ``pg_basebackup``/``pg_backup_*`` restore, a filesystem or
volume-snapshot restore, a managed provider's "restore to a new instance", a
promoted clone — keeps the original identifier and starts as a *writable
primary*, whereas its postmaster starts later than the original's.

This pin builds that exact scenario: cluster A carries a migrated schema and a
CLAIMED ``chain_source`` row, B is a ``pg_basebackup`` clone of A started as a
writable primary on the same database name, the pool dials A and the caller
dials B. Everything else the door requires holds on B (writable, read
committed, same database name, same cluster identifier, an asyncpg-opened
transaction) — and the door refuses the page before any write lands on B.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import docker  # pyright: ignore[reportMissingTypeStubs]  # Why: the docker SDK ships no type stubs; this probe needs a container started on a PRE-POPULATED data directory, which testcontainers cannot express (it starts the server at construction).
import pytest
from testcontainers.community.postgres import PostgresContainer

from taskq._ids import new_base62
from taskq.backend._protocol import JobId
from taskq.migrate import apply_pending
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.pg import seed_actors
from taskq.workflows import EmitTransactionError
from taskq.workflows._emit import emit_batch
from taskq.workflows.engine import render_workflow_sql
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_DATABASE = "taskq"
_LEASE = timedelta(seconds=90)
_IMAGE = "postgres:18-alpine"


def _estate_schema() -> str:
    """A per-test schema name (the module's own disposable cluster pair)."""
    return f"tq_estate_{new_base62()}".lower()


def _asyncpg_dsn(raw: str) -> str:
    return raw.replace("postgresql+psycopg2://", "postgresql://").replace(
        "postgresql+asyncpg://", "postgresql://"
    )


async def _await_ready(dsn: str, *, budget_s: float = 90.0) -> None:
    deadline = time.monotonic() + budget_s
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            conn = await asyncpg.connect(dsn)
        except (OSError, asyncpg.PostgresError) as exc:  # the clone is still recovering
            last = exc
            await asyncio.sleep(0.25)
            continue
        await conn.close()
        return
    raise AssertionError(f"the cloned cluster never became ready: {last}")


async def _seed_estate(dsn: str, schema: str) -> dict[str, Any]:
    """A migrated schema plus a CLAIMED ``chain_source`` row on cluster A."""
    conn = await asyncpg.connect(dsn)
    try:
        await apply_pending(conn, schema=schema)
        await seed_actors(conn, schema)
        wsql = render_workflow_sql(schema)
        flow_id = await seed_flow(conn, schema)
        source_id = await make_source(conn, schema, flow_id, wsql)
        worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    finally:
        await conn.close()
    return {
        "schema": schema,
        "flow_id": JobId(str(flow_id)),
        "source_id": JobId(str(source_id)),
        "worker": worker,
        "attempt": attempt,
        "epoch": epoch,
    }


@pytest.fixture
def cloned_estate(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[tuple[str, str, dict[str, Any]]]:
    """Cluster A (migrated + seeded) and B, a physical ``pg_basebackup`` clone.

    Yields ``(dsn_a, dsn_b, seed)``. The backup lands on the host through a
    bind mount so the clone container can be handed the directory as its
    PGDATA — the only way to start a server on a copy of a live estate.
    """
    skip_test_without_docker()
    backup_root = tmp_path_factory.mktemp("caller-estate-clone")

    first = PostgresContainer(
        image=_IMAGE,
        username="taskq",
        password="taskq",
        dbname=_DATABASE,
    ).with_kwargs(labels=creator_labels())
    first.with_volume_mapping(str(backup_root), "/backup", "rw")
    client = docker.from_env()
    clone_container: Any = None
    try:
        with with_ephemeral_data(first):
            dsn_a = _asyncpg_dsn(first.get_connection_url())
            seed = asyncio.run(_seed_estate(dsn_a, _estate_schema()))

            backup = first.get_wrapped_container().exec_run(
                "su postgres -c 'pg_basebackup -h /var/run/postgresql -U taskq "
                "-D /backup/clone -X stream -c fast'"
            )
            # ``exec_run`` types its output as ``bytes | Iterator[bytes]``; this
            # call requests no stream, so it is bytes — collect defensively so
            # the failure message is printable and the checker is satisfied.
            backup_output = backup.output
            if not isinstance(backup_output, bytes):
                backup_output = b"".join(backup_output)
            assert backup.exit_code == 0, backup_output.decode(errors="replace")

            clone_container = client.containers.run(
                _IMAGE,
                detach=True,
                environment={
                    "PGDATA": "/var/lib/postgresql/data",
                    "POSTGRES_PASSWORD": "taskq",
                    "POSTGRES_USER": "taskq",
                    "POSTGRES_DB": _DATABASE,
                },
                ports={"5432/tcp": None},
                volumes={
                    str(backup_root / "clone"): {
                        "bind": "/var/lib/postgresql/data",
                        "mode": "rw",
                    }
                },
                labels=creator_labels(),
            )
            clone_container.reload()
            host = urlsplit(dsn_a).hostname or "127.0.0.1"
            binding = clone_container.attrs["NetworkSettings"]["Ports"]["5432/tcp"]
            assert binding, (
                "the clone container published no port: "
                f"{clone_container.logs().decode(errors='replace')[-2000:]}"
            )
            dsn_b = f"postgresql://taskq:taskq@{host}:{binding[0]['HostPort']}/{_DATABASE}"
            asyncio.run(_await_ready(dsn_b))
            yield dsn_a, dsn_b, seed
    finally:
        if clone_container is not None:
            clone_container.remove(force=True)
        client.close()


async def _identity(dsn: str) -> dict[str, Any]:
    conn = await asyncpg.connect(dsn)
    try:
        row = await conn.fetchrow(
            "SELECT (pg_catalog.pg_control_system()).system_identifier AS id, "
            "pg_catalog.current_database() AS database, "
            "pg_catalog.pg_is_in_recovery() AS in_recovery"
        )
    finally:
        await conn.close()
    assert row is not None
    return dict(row)


async def _emit_from_the_clone(
    dsn_a: str, dsn_b: str, seed: dict[str, Any]
) -> tuple[bool, int, int]:
    """Emit one caller-owned page from B against a pool on A.

    Returns ``(refused, children_committed_on_the_clone, children_on_the_estate)``.
    """
    wsql = render_workflow_sql(seed["schema"])
    pool = await asyncpg.create_pool(dsn_a, min_size=1, max_size=2)
    caller = await asyncpg.connect(dsn_b)
    estate = await asyncpg.connect(dsn_a)
    clone = await asyncpg.connect(dsn_b)
    counted = 'SELECT count(*) FROM "{}".jobs WHERE parent_id = $1'.format(  # noqa: S608  # Why: the schema name is this module's own per-test identifier; the value is $-bound.
        seed["schema"]
    )
    try:
        refused = False
        async with caller.transaction():
            try:
                await emit_batch(
                    pool,
                    wsql,
                    flow_id=seed["flow_id"],
                    source_id=seed["source_id"],
                    worker_id=seed["worker"],
                    attempt=seed["attempt"],
                    claim_epoch=seed["epoch"],
                    children=page_children([0], seed["flow_id"]),
                    cursor={"page": 0},
                    conn=caller,
                    claim_lease=_LEASE,
                )
            except EmitTransactionError:
                refused = True
        return (
            refused,
            int(await clone.fetchval(counted, seed["source_id"])),
            int(await estate.fetchval(counted, seed["source_id"])),
        )
    finally:
        await clone.close()
        await estate.close()
        await caller.close()
        await pool.close()


def test_a_physically_cloned_estate_is_refused_before_any_write(
    cloned_estate: tuple[str, str, dict[str, Any]],
) -> None:
    """A caller connection to a ``pg_basebackup`` clone of the pool's estate
    carries every fact the door checks, and is still the wrong estate: the
    page must be refused with :class:`EmitTransactionError` and must write
    nothing there."""
    dsn_a, dsn_b, seed = cloned_estate
    estate = asyncio.run(_identity(dsn_a))
    clone = asyncio.run(_identity(dsn_b))

    assert clone["database"] == estate["database"] == _DATABASE
    assert clone["in_recovery"] is False, "the clone must be a writable primary"
    assert clone["id"] == estate["id"], (
        "premise: a physical clone keeps the estate's system_identifier "
        f"({clone['id']} vs {estate['id']}) — this probe is meaningless without it"
    )

    refused, on_clone, on_estate = asyncio.run(_emit_from_the_clone(dsn_a, dsn_b, seed))

    assert refused, (
        "the caller-owned door accepted a connection to a physically cloned "
        f"estate: it committed {on_clone} child row(s) onto cluster "
        f"{clone['id']} while the run's own estate carries {on_estate}"
    )
    assert on_clone == 0, "a refused page must write nothing onto the clone"
