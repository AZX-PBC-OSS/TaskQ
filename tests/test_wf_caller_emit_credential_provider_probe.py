# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Identity-proof pins for ``conn=`` on credential-provider pools.

``_pool_cluster_identity`` dials the pool's constructor target once on a cache
miss and caches the proven ``system_identifier`` against a live,
current-generation pool holder:

* a token credential (``username`` unset: Entra ID / AWS IAM RDS) is fetched
  once for the cold proof and reused across subsequent caller pages;
* a username-bearing credential (Vault dynamic DB creds) reuses the pool's
  pinned credentials without extra provider fetches;
* a closed pool still answers on a fresh dial because the proof never touches
  ``pool.acquire()``.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import pytest

from taskq.auth import PgCredential, make_pg_pool_factory
from taskq.backend._protocol import JobId
from taskq.workflows._emit import emit_batch
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)


class _CountingProvider:
    """A ``PgCredentialProvider`` that counts how often the door asks it."""

    def __init__(self, *, password: str, username: str | None = None) -> None:
        self._password = password
        self._username = username
        self.calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(password=self._password, username=self._username)


def _plaintext(dsn: str) -> str:
    """The container serves no TLS; the factory only injects ``sslmode=require``
    when the DSN carries no explicit mode."""
    joined = "&" if "?" in dsn else "?"
    return f"{dsn}{joined}sslmode=disable"


async def _claimed_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


async def test_a_token_credential_pool_caches_the_identity_across_caller_pages(
    module_pg_schema: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """Two caller pages on a provider-backed pool succeed with ONE credential
    fetch: the identity proof is cached against the pool's warm holder rather
    than dialing (and re-authenticating) once per page."""
    pg_dsn = _plaintext(module_pg_schema.pg_dsn)
    password = urlsplit(module_pg_schema.pg_dsn).password or ""
    provider = _CountingProvider(password=password or "taskq")
    factory = make_pg_pool_factory(pg_dsn, provider, init_size=1, max_size=4)
    pool = await factory()
    caller = await asyncpg.connect(pg_dsn)
    try:
        flow_id, source_id, worker, attempt, epoch = await _claimed_source(
            wf_conn, wf_schema, wf_sql
        )
        await pool.fetchval("SELECT 1")  # the pool's own warm connection
        before = provider.calls
        async with caller.transaction():
            for page in (0, 1):
                await emit_batch(
                    pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=page_children([page], flow_id),
                    cursor={"page": page},
                    max_in_flight=8,
                    conn=caller,
                    claim_lease=_LEASE,
                )
        fetched_during_pages = provider.calls - before
    finally:
        await caller.close()
        await pool.close()

    # The door works at all on a credentialed pool: the identity dial forwarded
    # the async ``password=`` callable and authenticated through the provider.
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
        == 2
    )
    assert fetched_during_pages == 1, (
        "the identity proof re-fetched the token credential per caller page "
        f"instead of caching the proven identity; observed {fetched_during_pages} "
        "fetch(es) for two pages"
    )


async def test_a_pinned_pair_pool_fetches_nothing_per_caller_page(
    module_pg_schema: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A username-bearing (issued pair) credential is reused by the identity
    dial: the provider is not asked again, so the per-page cost is the dial."""
    pg_dsn = _plaintext(module_pg_schema.pg_dsn)
    parts = urlsplit(module_pg_schema.pg_dsn)
    provider = _CountingProvider(password=parts.password or "taskq", username=parts.username)
    factory = make_pg_pool_factory(pg_dsn, provider, init_size=1, max_size=4)
    pool = await factory()
    caller = await asyncpg.connect(pg_dsn)
    try:
        flow_id, source_id, worker, attempt, epoch = await _claimed_source(
            wf_conn, wf_schema, wf_sql
        )
        await pool.fetchval("SELECT 1")
        before = provider.calls
        async with caller.transaction():
            for page in (0, 1):
                await emit_batch(
                    pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=page_children([page], flow_id),
                    cursor={"page": page},
                    max_in_flight=8,
                    conn=caller,
                    claim_lease=_LEASE,
                )
        fetched_during_pages = provider.calls - before
    finally:
        await caller.close()
        await pool.close()

    assert fetched_during_pages == 0, (
        "a username-bearing credential is one issued pair and asyncpg resolves "
        "``user=`` per pool; the identity dial re-fetched it "
        f"{fetched_during_pages} time(s)"
    )


async def test_a_caller_owned_page_survives_the_pool_being_closed_under_it(
    module_pg_schema: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A credential reload closes the pool it replaced while a claim may still
    be running (the drain's force-proceed). The caller-owned page touches no
    pool connection, so it must survive that window."""
    pg_dsn = _plaintext(module_pg_schema.pg_dsn)
    pool = await asyncpg.create_pool(pg_dsn, init_size=1, min_size=0, max_size=2)
    caller = await asyncpg.connect(pg_dsn)
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    try:
        await pool.fetchval("SELECT 1")
        await pool.close()
        async with caller.transaction():
            await emit_batch(
                pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=page_children([0], flow_id),
                cursor={"page": 0},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
    finally:
        await caller.close()

    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source_id
        )
        == 1
    )
