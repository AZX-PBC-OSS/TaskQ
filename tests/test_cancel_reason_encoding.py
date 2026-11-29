"""The operator cancel's ``reason`` accepts any ``str`` a caller can hold.

``reason`` is free-form operator text on both cancel surfaces (the single-job
``write_cancel_request`` and the filtered ``cancel_where``). A lone surrogate —
``"\\udce9"``, exactly what ``os.fsdecode`` yields for a non-UTF-8 argv byte — is
a legal Python ``str`` that no UTF-8 encoder accepts, so the text/jsonb binds
both surfaces use refused it outright and aborted the operator's safety verb
before any write.

The value is escaped at the seat (the ``backslashreplace`` form, which is the
identity for every encodable string): the cancel lands and the stored record
shows exactly where the unencodable codepoint was. Every pin below asserts both
halves — an ordinary reason keeps its exact bytes, and a surrogate-carrying one
is accepted and escaped — on both backends so the twins cannot drift.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq._json import sanitize_surrogates
from taskq.backend._protocol import EnqueueArgs, JobFilter, JobId
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import _open_pg_backend
from taskq.testing.in_memory import InMemoryBackend
from taskq.types import BulkCancelResult

pytestmark = pytest.mark.integration

_SURROGATE = "caf\udce9 stop"
_ESCAPED = "caf\\udce9 stop"
_ORDINARY = "offboard: tenant acme"
_NUL = "stop\x00now"
_NUL_ESCAPED = "stop\\x00now"


def _decode(raw: Any) -> dict[str, Any]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict), raw
    return decoded


async def _pg_cancel_request_reason(
    conn: asyncpg.Connection, schema: str, job_id: JobId
) -> str | None:
    detail = await conn.fetchval(
        f'SELECT detail FROM "{schema}".job_events WHERE job_id = $1 AND kind = $$cancel_request$$',  # noqa: S608  # Why: schema is the fixture's validated identifier; the value is $-bound.
        job_id,
    )
    assert detail is not None, "the cancel_request event is missing"
    return _decode(detail).get("reason")


async def _enqueue(backend: Any, *, tags: tuple[str, ...] = (), actor: str = "surr_actor") -> JobId:
    job_id = JobId(new_uuid())
    await backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor=actor,
            queue="default",
            payload={},
            max_attempts=1,
            retry_kind="non_retryable",
            scheduled_at=datetime.now(tz=UTC),
            tags=tags,
        )
    )
    return job_id


# ── the single-job cancel surface ────────────────────────────────────────


@pytest.mark.integration
async def test_single_cancel_accepts_and_escapes_a_surrogate_reason(pg_dsn: str) -> None:
    schema = f"cancel_reason_single_{new_base62()}".lower()
    stack, _deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        job_id = await _enqueue(backend)
        assert await backend.write_cancel_request(job_id, _SURROGATE), (
            "the operator's cancel was refused by an unencodable reason"
        )
        async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: reading the event row the write just committed.
            row = await conn.fetchrow(
                f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: the schema is the fixture's validated identifier; the value is $-bound.
                job_id,
            )
            assert row is not None and row["status"] == "cancelled"
            assert await _pg_cancel_request_reason(conn, schema, job_id) == _ESCAPED, (
                "the reason must be stored in its escaped form, showing where the "
                "unencodable codepoint was"
            )
    finally:
        await stack.aclose()


@pytest.mark.integration
async def test_single_cancel_keeps_an_ordinary_reason_verbatim(pg_dsn: str) -> None:
    """The escape is an identity for every encodable reason: no byte moves."""
    schema = f"cancel_reason_single_ok_{new_base62()}".lower()
    stack, _deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        job_id = await _enqueue(backend)
        assert await backend.write_cancel_request(job_id, _ORDINARY)
        async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: reading the event row the write just committed.
            assert await _pg_cancel_request_reason(conn, schema, job_id) == _ORDINARY
    finally:
        await stack.aclose()


@pytest.mark.integration
async def test_single_cancel_accepts_and_escapes_a_nul_reason(pg_dsn: str) -> None:
    """The protocol accepts any ``str``: PostgreSQL's other text poison is safe too."""
    schema = f"cancel_reason_single_nul_{new_base62()}".lower()
    stack, _deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        job_id = await _enqueue(backend)
        assert await backend.write_cancel_request(job_id, _NUL)
        async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: reading the event row the write just committed.
            assert await _pg_cancel_request_reason(conn, schema, job_id) == _NUL_ESCAPED
    finally:
        await stack.aclose()


# ── the filtered bulk surface ────────────────────────────────────────────


@pytest.mark.integration
async def test_bulk_cancel_accepts_and_escapes_a_surrogate_reason(pg_dsn: str) -> None:
    schema = f"cancel_reason_bulk_{new_base62()}".lower()
    stack, _deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        job_id = await _enqueue(backend, tags=("surrogate-bulk",))
        result = await backend.cancel_where(JobFilter(tags=("surrogate-bulk",)), _SURROGATE)
        assert isinstance(result, BulkCancelResult)
        assert result.cancelled_directly == 1, result
        async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: reading the event row the write just committed.
            assert await _pg_cancel_request_reason(conn, schema, job_id) == _ESCAPED
    finally:
        await stack.aclose()


@pytest.mark.integration
async def test_bulk_cancel_accepts_and_escapes_a_nul_reason(pg_dsn: str) -> None:
    schema = f"cancel_reason_bulk_nul_{new_base62()}".lower()
    stack, _deps, backend = await _open_pg_backend(pg_dsn, schema)
    try:
        job_id = await _enqueue(backend, tags=("nul-bulk",))
        result = await backend.cancel_where(JobFilter(tags=("nul-bulk",)), _NUL)
        assert result.cancelled_directly == 1, result
        async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: reading the event row the write just committed.
            assert await _pg_cancel_request_reason(conn, schema, job_id) == _NUL_ESCAPED
    finally:
        await stack.aclose()


# ── both backends store the same bytes ───────────────────────────────────


async def test_both_backends_store_the_same_escaped_reason() -> None:
    """The in-memory twin escapes identically, so a reason that survives one
    backend cannot poison a differential comparison of the other."""
    backend = InMemoryBackend(clock=FakeClock(datetime.now(tz=UTC)))
    single = await _enqueue(backend)
    assert await backend.write_cancel_request(single, _SURROGATE)
    bulk = await _enqueue(backend, tags=("surrogate-bulk",))
    result = await backend.cancel_where(JobFilter(tags=("surrogate-bulk",)), _SURROGATE)
    assert result.cancelled_directly == 1, result

    for job_id in (single, bulk):
        events = [
            event for event in await backend.get_events(job_id) if event.kind == "cancel_request"
        ]
        assert len(events) == 1, events
        assert events[0].detail.get("reason") == _ESCAPED, events[0].detail

    # the escape is an identity for encodable input
    plain = await _enqueue(backend)
    assert await backend.write_cancel_request(plain, _ORDINARY)
    plain_events = [
        event for event in await backend.get_events(plain) if event.kind == "cancel_request"
    ]
    assert plain_events[0].detail.get("reason") == _ORDINARY
    assert sanitize_surrogates(_ORDINARY) == _ORDINARY

    nul = await _enqueue(backend)
    assert await backend.write_cancel_request(nul, _NUL)
    nul_events = [
        event for event in await backend.get_events(nul) if event.kind == "cancel_request"
    ]
    assert nul_events[0].detail.get("reason") == _NUL_ESCAPED
