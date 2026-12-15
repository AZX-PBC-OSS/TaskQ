"""Behavioural tests for the admin bulk-cancel surface (``/jobs/bulk-cancel``).

The route pair is a review-then-write flow, so these tests drive it the way an
operator does: seed a real schema, load the review page the jobs list links to,
then submit the form it renders. What they pin:

* the target rules: the mapped operands (queue, status, identity key, tags) are
  the only predicates the write takes, the jobs list's IMPLICIT default statuses
  are never one of them, a view with no mapped operand is refused, and the
  archived tab is not offered at all;
* the honesty rules: every filter the surface cannot apply is named on the page
  together with the fact that the target is wider, and the confirmation is
  explicit;
* the bounds: the review count and the write both come from one eligibility
  predicate, bounded at the configured cap plus one, and an over-limit target is
  refused with ``409`` and zero writes;
* the reviewed-set binding: the confirmation carries a digest of the reviewed
  eligible ids, and the POST re-derives it from its own probe of the configured
  backend, so a target whose population changed after review - one job leaving,
  another arriving, the count alone surviving - needs a fresh confirmation;
* the record: one ``admin_audit`` summary row per run against ``job_set``, and a
  ``failed_unknown`` row (no fabricated counts) when the drain fails;
* the gates: both opt-ins are answered before the CSRF token, and the jobs list
  offers no link to a page whose only answer would be ``403``;
* the host's tolerated form fields: a name the router was told to accept passes
  the allowlist and is otherwise inert, while an undeclared one still refuses,
  and a host CSRF middleware that reads and replays the form body reaches the
  write with its own token beside TaskQ's.

The real-PostgreSQL cases run through the real router over a migrated schema, so
the review count and the write are the statements production issues.
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs
from uuid import UUID

import asyncpg
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import httpx  # Why: the importorskip guards above must precede these imports.
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

from taskq.audit import ACTION_JOB_BULK_CANCEL, REASON_MAX_LENGTH, TARGET_TYPE_JOB_SET
from taskq.backend._protocol import Backend, BulkCancelResult, JobFilter, JobRow
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.jobs import make_enqueue_args
from taskq.web.admin._bulk_cancel import BULK_CANCEL_DROPPED_LABELS

from ._fixtures import (
    FailAfterNCheckoutsPool,
    admin_app,
    admin_client,
    admin_csrf_token,
    postgres_backend_for_pool,
)
from ._fixtures import admin_audit_rows as audit_rows

# Every case here drives the real router over a migrated schema: the review
# count and the write are the statements production issues, so they belong in
# the PostgreSQL lane.
pytestmark = [pytest.mark.fastapi, pytest.mark.integration]

_REVIEW_URL = "/jobs/bulk-cancel"
_CANCEL_URL = "/jobs/bulk-cancel"


# ── helpers ─────────────────────────────────────────────────────────────


def _enable_bulk_cancel(monkeypatch: pytest.MonkeyPatch, *, limit: int | None = None) -> None:
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", "true")
    if limit is not None:
        monkeypatch.setenv("TASKQ_ADMIN_BULK_CANCEL_MAX", str(limit))


async def _get(app: FastAPI, url: str) -> httpx.Response:
    async with admin_client(app) as client:
        return await client.get(url)


async def _post(app: FastAPI, url: str, data: dict[str, str], *, token: str) -> httpx.Response:
    async with admin_client(app) as client:
        client.cookies.set("taskq_csrf_token", token)
        return await client.post(url, data={"csrf_token": token, **data})


async def _post_without_csrf(app: FastAPI, url: str, data: dict[str, str]) -> httpx.Response:
    """A browser POST with no token at all (no cookie, no form field)."""
    async with admin_client(app) as client:
        return await client.post(url, data=data)


def _attribute(body: str, name: str) -> str:
    """One data attribute's value from the rendered review page."""
    match = re.search(rf'{name}="([^"]*)"', body)
    assert match is not None, f"the review page rendered no {name}"
    return match.group(1)


def _review_digest(body: str) -> str:
    """The reviewed set's digest from the rendered review page.

    The confirmation flow the browser runs: the review page renders the
    digest of the eligible set it probed, and the form carries it back. These
    tests drive that same pair, so the digest a POST submits is scraped from
    the review that produced it, never hand-computed.
    """
    digest = _attribute(body, "data-bulk-cancel-digest")
    assert re.fullmatch(r"[0-9a-f]{64}", digest) is not None
    return digest


def _audit_detail(row: asyncpg.Record) -> dict[str, Any]:
    payload = json.loads(row["detail"])
    assert isinstance(payload, dict)
    return payload


async def _seed(
    backend: Backend,
    *,
    queue: str = "default",
    count: int = 1,
    status: str = "pending",
    tags: tuple[str, ...] | None = None,
) -> list[JobRow]:
    """Enqueue *count* jobs that land in *status*, returning their rows."""
    scheduled_at = (
        datetime.now(UTC) + timedelta(hours=1)
        if status == "scheduled"
        else datetime.now(UTC) - timedelta(seconds=1)
    )
    rows: list[JobRow] = []
    for _ in range(count):
        rows.append(
            await backend.enqueue(
                make_enqueue_args(
                    actor="bulk_actor", queue=queue, scheduled_at=scheduled_at, tags=tags
                )
            )
        )
    return rows


async def _statuses(pool: asyncpg.Pool, schema: str, jobs: list[JobRow]) -> dict[Any, str]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT id, status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',  # noqa: S608  # Why: schema is a fixture identifier, the ids are a $1 bind.
            [row.id for row in jobs],
        )
    return {row["id"]: row["status"] for row in rows}


# ── the target rules ────────────────────────────────────────────────────


async def test_a_queue_filter_is_counted_before_anything_is_written(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The review page reports the cancellable matches of one queue and offers
    the confirmation. Nothing is written by the GET."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    matching = await _seed(clean_jobs_app.backend, queue="bulkq", count=3)
    other = await _seed(clean_jobs_app.backend, queue="keepq", count=2)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    resp = await _get(app, f"{_REVIEW_URL}?queue=bulkq")

    assert resp.status_code == 200
    body = resp.text
    assert 'http-equiv="refresh"' not in body, (
        "the review page owns form input and must suppress the base layout's meta refresh"
    )
    assert _attribute(body, "data-bulk-cancel-count") == "3"
    assert _attribute(body, "data-bulk-cancel-over-limit") == "false"
    assert 'name="confirm"' in body, "the page must require explicit confirmation"
    assert 'value="bulkq"' in body, "the reviewed operand must travel with the form"
    assert re.search(r'name="reviewed_digest" value="[0-9a-f]{64}"', body), (
        "confirmation must carry the digest of the set the operator reviewed"
    )
    reviewed = await _statuses(module_pg_pool, schema, matching + other)
    assert reviewed == dict.fromkeys([row.id for row in matching + other], "pending"), (
        "reviewing a target must not write"
    )


async def test_an_implicit_default_status_is_not_a_bulk_cancel_predicate(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A queue-only target covers every cancellable state, not the jobs list's
    default live statuses, and an explicitly chosen terminal status is honoured
    as the empty target it is.

    The list's default status set is a rendering convenience, so inheriting it
    here would cancel a status set the operator never picked; equally, an
    explicit ``status=succeeded`` must not silently widen to the cancellable
    states.
    """
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    pending = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    scheduled = await _seed(clean_jobs_app.backend, queue="bulkq", count=1, status="scheduled")
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq")
    explicit = await _get(app, f"{_REVIEW_URL}?queue=bulkq&status=succeeded")

    assert _attribute(review.text, "data-bulk-cancel-count") == "3"
    assert _attribute(explicit.text, "data-bulk-cancel-count") == "0"
    statuses = await _statuses(module_pg_pool, schema, pending + scheduled)
    assert set(statuses.values()) == {"pending", "scheduled"}


async def test_a_view_with_no_mapped_operand_is_refused(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unmapped-only filters have no bulk predicate, so the page refuses instead
    of offering a cancel against every job in the deployment."""
    _enable_bulk_cancel(monkeypatch)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _get(app, f"{_REVIEW_URL}?actor=alice&search=retry&error_class=ValueError")

    assert resp.status_code == 400
    assert "queue, status, identity_key, or tags" in resp.json()["detail"]


async def test_the_archived_tab_has_no_bulk_cancel(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Archived rows are terminal, so the archived tab neither links here nor
    serves a review."""
    _enable_bulk_cancel(monkeypatch)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _get(app, f"{_REVIEW_URL}?tab=archived&queue=bulkq")

    assert resp.status_code == 400
    assert "live jobs only" in resp.json()["detail"]


async def test_a_review_without_a_backend_states_no_count(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pool-only mount cannot serve the write, so its review page says so
    and states no count: with no backend there is no population to probe and
    no honest number to render, only the refusal the POST would answer."""
    _enable_bulk_cancel(monkeypatch)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _get(app, f"{_REVIEW_URL}?queue=bulkq")

    assert resp.status_code == 200
    assert "No backend is configured for admin operations" in resp.text
    assert 'name="confirm"' not in resp.text, "there is nothing to confirm without a write"
    assert "data-bulk-cancel-count" not in resp.text, (
        "a page that probed nothing must not state a count"
    )
    assert "data-bulk-cancel-digest" not in resp.text


async def test_unapplied_filters_are_named_and_the_wider_target_is_described(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every filter the write cannot express is named on the page, next to the
    warning that the target is wider than the list the operator came from."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    resp = await _get(app, f"{_REVIEW_URL}?queue=bulkq&actor=alice&time_range=24h")

    body = resp.text
    assert _attribute(body, "data-bulk-cancel-count") == "2"
    for dropped in ("actor", "time_range"):
        assert BULK_CANCEL_DROPPED_LABELS[dropped] in body, dropped
    assert "the target is wider than the filtered list you came from" in body
    # The warning is not dismissible: no control may close it.
    assert "dismiss" not in body.lower()


# ── the write ───────────────────────────────────────────────────────────


async def test_confirming_cancels_the_target_and_records_one_summary_row(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The confirmed run cancels exactly the reviewed set and leaves one audit
    summary against ``job_set``, carrying what it did."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    matching = await _seed(clean_jobs_app.backend, queue="bulkq", count=3)
    untouched = await _seed(clean_jobs_app.backend, queue="keepq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq")
    digest = _review_digest(review.text)
    resp = await _post(
        app,
        _CANCEL_URL,
        {
            "queue": "bulkq",
            "reviewed_digest": digest,
            "confirm": "on",
            "reason": "tenant offboarding",
        },
        token=token,
    )

    assert resp.status_code == 200
    assert 'http-equiv="refresh"' not in resp.text, (
        "the post-run summary must suppress auto-refresh so the outcome is not wiped by a bare GET"
    )
    assert "Bulk cancel finished: 3 cancelled, 0 cooperative cancel requests." in resp.text
    assert _attribute(resp.text, "data-bulk-cancel-count") == "0", (
        "the page re-probes after the run, so its target count is the residual, not the "
        "number the run already consumed"
    )
    assert set((await _statuses(module_pg_pool, schema, matching)).values()) == {"cancelled"}
    assert set((await _statuses(module_pg_pool, schema, untouched)).values()) == {"pending"}

    rows = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert len(rows) == 1, "one summary row per bulk run"
    assert rows[0]["target_type"] == TARGET_TYPE_JOB_SET
    assert rows[0]["reason"] == "tenant offboarding"
    detail = _audit_detail(rows[0])
    assert detail["cancelled_directly"] == 3
    assert detail["cancel_requested"] == 0
    assert detail["cap_reached"] is False
    assert detail["reviewed_digest"] == digest
    assert isinstance(detail["duration_ms"], (int, float))
    assert detail["duration_ms"] >= 0
    assert detail["predicates"] == {"Queue": "bulkq"}


async def test_a_target_that_grows_after_review_requires_a_fresh_confirmation(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A count change visible at confirmation requires a fresh review.

    Jobs arriving between the review and its POST must make the review stale:
    silently including them would cancel work the operator never saw.
    """
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    reviewed = await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq")
    assert _attribute(review.text, "data-bulk-cancel-count") == "1"
    arrived_later = await _seed(clean_jobs_app.backend, queue="bulkq", count=1)

    resp = await _post(
        app,
        _CANCEL_URL,
        {
            "queue": "bulkq",
            "reviewed_digest": _review_digest(review.text),
            "confirm": "on",
        },
        token=token,
    )

    assert resp.status_code == 409
    assert "changed after review" in resp.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, reviewed + arrived_later)).values()) == {
        "pending"
    }
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_a_same_count_target_with_different_jobs_requires_fresh_confirmation(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Count equality alone must not authorise a different job set.

    One reviewed job can leave the eligible population while another arrives.
    The total is unchanged, but confirming the old review must not cancel the
    replacement job the operator never reviewed: the confirmation carries a
    digest of the reviewed ids, and the POST re-derives it from its own probe
    of the same backend, so the swapped population fails the comparison.
    """
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    reviewed = await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq")
    assert _attribute(review.text, "data-bulk-cancel-count") == "1"
    assert await clean_jobs_app.backend.write_cancel_request(reviewed[0].id, "leave the target")
    replacement = await _seed(clean_jobs_app.backend, queue="bulkq", count=1)

    resp = await _post(
        app,
        _CANCEL_URL,
        {
            "queue": "bulkq",
            "reviewed_digest": _review_digest(review.text),
            "confirm": "on",
        },
        token=token,
    )

    assert resp.status_code == 409
    assert "changed after review" in resp.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, replacement)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_preflight_uses_the_configured_backends_target_population(
    clean_jobs_app: JobsApp,
    memory_jobs: Any,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-PostgreSQL backend's review must count its own jobs, not the pool's.

    The router accepts every ``Backend`` implementation, and the write runs
    through the configured backend, so the review probe must ask that same
    backend: seeding different populations under one filter proves that the
    review, the confirmation, and the write cannot silently describe
    different stores.
    """
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    memory_jobs_to_cancel = await _seed(memory_jobs, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=memory_jobs)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq")

    assert _attribute(review.text, "data-bulk-cancel-count") == "2"
    resp = await _post(
        app,
        _CANCEL_URL,
        {
            "queue": "bulkq",
            "reviewed_digest": _review_digest(review.text),
            "confirm": "on",
        },
        token=token,
    )

    assert resp.status_code == 200
    assert "Bulk cancel finished: 2 cancelled, 0 cooperative cancel requests." in resp.text
    stored = [await memory_jobs.get(row.id) for row in memory_jobs_to_cancel]
    assert all(row is not None and row.status == "cancelled" for row in stored)


async def test_confirmation_without_the_reviewed_digest_writes_nothing(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST without its review context is not an authorised bulk cancel."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    resp = await _post(app, _CANCEL_URL, {"queue": "bulkq", "confirm": "on"}, token=token)

    assert resp.status_code == 400
    assert "reviewed_digest" in resp.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_dropped_filters_stay_with_the_confirmation_and_its_audit_row(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The confirmed request must retain the widening it showed for review.

    Dropped filters are not write predicates, but they are part of the action's
    context: the response must keep warning about the expanded target and the
    summary row must name what was left out.
    """
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq&actor=alice&time_range=24h")
    resp = await _post(
        app,
        _CANCEL_URL,
        {
            "queue": "bulkq",
            "reviewed_digest": _review_digest(review.text),
            "actor": "alice",
            "time_range": "24h",
            "confirm": "on",
        },
        token=token,
    )

    assert resp.status_code == 200
    assert 'name="actor"' in review.text
    assert 'name="time_range"' in review.text
    assert "the target is wider than the filtered list you came from" in resp.text
    rows = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert len(rows) == 1
    assert _audit_detail(rows[0])["dropped_filters"] == {
        "Actor": "alice",
        "Time range": "24h",
    }


async def test_the_summary_preserves_every_explicit_status(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A repeated status operand must not collapse to the last status in the audit."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    await _seed(clean_jobs_app.backend, queue="bulkq", count=1, status="scheduled")
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    async with admin_client(app) as client:
        client.cookies.set("taskq_csrf_token", token)
        review = await client.get(f"{_REVIEW_URL}?queue=bulkq")
        resp = await client.post(
            _CANCEL_URL,
            data={
                "csrf_token": token,
                "queue": "bulkq",
                "reviewed_digest": _review_digest(review.text),
                "status": ["pending", "scheduled"],
                "confirm": "on",
            },
        )

    assert resp.status_code == 200
    rows = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert len(rows) == 1
    predicates = _audit_detail(rows[0])["predicates"]
    assert predicates["Queue"] == "bulkq"
    assert set(predicates["Status"]) == {"pending", "scheduled"}


async def test_an_over_limit_target_is_refused_with_409_and_zero_writes(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bounded ``max + 1`` probe refuses an over-limit target before the
    write, so a target nobody could review costs no cancellations."""
    _enable_bulk_cancel(monkeypatch, limit=2)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=3)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq")
    # No digest is submitted, and none exists to submit: an over-limit
    # review renders no form, so there is no reviewed set to confirm. The
    # over-limit refusal answers regardless of the form's contents.
    resp = await _post(
        app,
        _CANCEL_URL,
        {"queue": "bulkq", "confirm": "on"},
        token=token,
    )

    assert _attribute(review.text, "data-bulk-cancel-count") == "2"
    assert _attribute(review.text, "data-bulk-cancel-over-limit") == "true"
    assert 'name="confirm"' not in review.text
    assert resp.status_code == 409
    assert "TASKQ_ADMIN_BULK_CANCEL_MAX" in resp.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_the_reason_is_bounded_because_every_affected_job_copies_it(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One submitted reason becomes one event row per affected job, so a value
    over the audit column's bound is refused (not truncated), and the bound
    itself is accepted."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=bulkq")
    digest = _review_digest(review.text)

    too_long = await _post(
        app,
        _CANCEL_URL,
        {
            "queue": "bulkq",
            "reviewed_digest": digest,
            "confirm": "on",
            "reason": "x" * (REASON_MAX_LENGTH + 1),
        },
        token=token,
    )

    assert too_long.status_code == 400
    assert str(REASON_MAX_LENGTH) in too_long.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []

    at_the_bound = await _post(
        app,
        _CANCEL_URL,
        {
            "queue": "bulkq",
            "reviewed_digest": digest,
            "confirm": "on",
            "reason": "y" * REASON_MAX_LENGTH,
        },
        token=token,
    )

    assert at_the_bound.status_code == 200
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"cancelled"}


async def test_an_unconfirmed_submission_writes_nothing(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Explicit confirmation is part of the contract: an unconfirmed (or
    mis-valued) submission is refused before the write."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    missing = await _post(app, _CANCEL_URL, {"queue": "bulkq"}, token=token)
    declined = await _post(
        app,
        _CANCEL_URL,
        {"queue": "bulkq", "confirm": "false"},
        token=token,
    )

    assert missing.status_code == 422
    assert declined.status_code == 422
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_an_undeclared_form_field_is_refused_before_the_write(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A field the operation does not declare is dropped by any parser, so the
    submission fails closed rather than running against a wider target."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    resp = await _post(
        app,
        _CANCEL_URL,
        {"queue": "bulkq", "confirm": "on", "actr": "alice"},
        token=token,
    )

    assert resp.status_code == 400
    assert "actr" in resp.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


# ── host form fields on the strict allowlist ────────────────────────────

_HOST_FORM_FIELD = "host_csrf_token"
_HOST_FORM_FIELD_VALUE = "host-token-8c41ad"
_HOST_SESSION_TOKEN = "host-session-7c1d"


async def _reviewed_confirmation(app: FastAPI, *, queue: str = "bulkq") -> dict[str, str]:
    """The confirmation a browser submits, scraped from the review it loaded."""
    review = await _get(app, f"{_REVIEW_URL}?queue={queue}")
    assert review.status_code == 200, review.text[:200]
    return {"queue": queue, "reviewed_digest": _review_digest(review.text), "confirm": "on"}


async def test_a_host_form_field_is_refused_unless_the_router_declares_it(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The strict allowlist stays the default: a field the router was not told
    about is refused before the write."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    resp = await _post(
        app,
        _CANCEL_URL,
        {**await _reviewed_confirmation(app), _HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE},
        token=token,
    )

    assert resp.status_code == 400
    detail = resp.json()["detail"]
    assert _HOST_FORM_FIELD in detail
    assert _HOST_FORM_FIELD_VALUE not in detail
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_a_declared_host_form_field_is_accepted_and_never_reaches_the_audit_trail(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A declared name the operation does not read is tolerated and nothing
    more: the run cancels, and the field's value appears in no response and no
    audit row."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(
        module_pg_pool,
        schema,
        backend=clean_jobs_app.backend,
        extra_form_fields=(_HOST_FORM_FIELD,),
    )

    with structlog.testing.capture_logs() as logs:
        resp = await _post(
            app,
            _CANCEL_URL,
            {**await _reviewed_confirmation(app), _HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE},
            token=token,
        )

    assert resp.status_code == 200, resp.text[:400]
    assert _HOST_FORM_FIELD_VALUE not in resp.text
    assert all(_HOST_FORM_FIELD_VALUE not in value for value in resp.headers.values())
    assert _HOST_FORM_FIELD_VALUE not in repr(logs)
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"cancelled"}
    [row] = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert _HOST_FORM_FIELD_VALUE not in row["detail"]
    assert _HOST_FORM_FIELD_VALUE not in (row["reason"] or "")


async def test_a_declared_host_form_field_leaves_the_operation_gates_live(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tolerating a host field changes nothing else: the submission still needs
    TaskQ's own token, the confirmation, and the digest of the reviewed set."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(
        module_pg_pool,
        schema,
        backend=clean_jobs_app.backend,
        extra_form_fields=(_HOST_FORM_FIELD, "csrf_token", "confirm", "reviewed_digest"),
    )
    confirmation = await _reviewed_confirmation(app)
    host_field = {_HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE}

    async with admin_client(app) as client:
        no_taskq_token = await client.post(_CANCEL_URL, data={**confirmation, **host_field})
        client.cookies.set("taskq_csrf_token", token)
        unconfirmed = await client.post(
            _CANCEL_URL, data={"csrf_token": token, "queue": "bulkq", **host_field}
        )
        stale_digest = await client.post(
            _CANCEL_URL,
            data={"csrf_token": token, **confirmation, "reviewed_digest": "0" * 64, **host_field},
        )

    assert no_taskq_token.status_code == 403
    assert unconfirmed.status_code == 422
    assert stale_digest.status_code == 409
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_an_undeclared_field_is_refused_and_the_accepted_list_names_the_configured_field(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A typo is still refused, and the refusal names what the route now
    accepts: the configured host field is part of that answer."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(
        module_pg_pool,
        schema,
        backend=clean_jobs_app.backend,
        extra_form_fields=(_HOST_FORM_FIELD,),
    )

    resp = await _post(
        app,
        _CANCEL_URL,
        {
            **await _reviewed_confirmation(app),
            _HOST_FORM_FIELD: _HOST_FORM_FIELD_VALUE,
            "quuee": "bulkq",
        },
        token=token,
    )

    assert resp.status_code == 400
    detail = resp.json()["detail"]
    assert "quuee" in detail
    assert _HOST_FORM_FIELD in detail
    assert _HOST_FORM_FIELD_VALUE not in detail
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


# ── an embedded host's own CSRF gate around the mount ─────────────────────


class _HostSessionCsrfGate:
    """The host's own session-bound CSRF check wrapped around the admin mount.

    A middleware that inspects a form body has to replay it: it reads the whole
    body to find its hidden token, and hands the same bytes to the app behind it
    as the request body.
    """

    def __init__(self, app: Any, *, token: str) -> None:
        self.app = app
        self.token = token
        self.refusals = 0

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or scope["method"] != "POST":
            await self.app(scope, receive, send)
            return
        body = await _read_body(receive)
        submitted = parse_qs(body.decode("utf-8", "replace")).get(_HOST_FORM_FIELD, [""])[0]
        if submitted != self.token:
            self.refusals += 1
            await PlainTextResponse("host session token refused", status_code=403)(
                scope, receive, send
            )
            return
        await self.app(scope, _replay_body(body), send)


async def _read_body(receive: Any) -> bytes:
    chunks: list[bytes] = []
    while True:
        message = await receive()
        chunks.append(message.get("body", b""))
        if not message.get("more_body"):
            return b"".join(chunks)


def _replay_body(body: bytes) -> Any:
    """A receive channel that serves *body* once, then reports a disconnect."""
    delivered = False

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if delivered:
            return {"type": "http.disconnect"}
        delivered = True
        return {"type": "http.request", "body": body, "more_body": False}

    return receive


async def test_a_host_csrf_gate_accepts_a_declared_field_and_refuses_a_bad_host_token(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The embedded shape end to end: the host's own CSRF middleware reads the
    body, replays it, and answers its own 403 for a bad token - while a valid
    host token alongside TaskQ's token reaches the bulk cancel and cancels."""
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(
        module_pg_pool,
        schema,
        backend=clean_jobs_app.backend,
        extra_form_fields=(_HOST_FORM_FIELD,),
    )
    gate = _HostSessionCsrfGate(app, token=_HOST_SESSION_TOKEN)
    host = FastAPI()
    host.mount("/host", gate)

    refused = await _post(
        host,
        f"/host{_CANCEL_URL}",
        {**await _reviewed_confirmation(app), _HOST_FORM_FIELD: "wrong-host-token"},
        token=token,
    )

    assert refused.status_code == 403
    assert gate.refusals == 1
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []

    accepted = await _post(
        host,
        f"/host{_CANCEL_URL}",
        {**await _reviewed_confirmation(app), _HOST_FORM_FIELD: _HOST_SESSION_TOKEN},
        token=token,
    )

    assert accepted.status_code == 200, accepted.text[:400]
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"cancelled"}
    assert len(await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)) == 1


async def test_a_non_text_status_is_refused_before_the_write(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed status control must not widen the target to every state.

    Multipart forms can carry an upload under any field name. Dropping that
    value would turn a queue-and-status submission into a queue-only one, so
    the route rejects it instead of cancelling jobs the operator did not mean
    to include.
    """
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    async with admin_client(app) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            _CANCEL_URL,
            data={"csrf_token": token, "queue": "bulkq", "confirm": "on"},
            files={"status": ("status.txt", b"pending", "text/plain")},
        )

    assert resp.status_code == 400
    assert "status must be a text field" in resp.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


async def test_a_failed_drain_is_recorded_as_failed_unknown_without_counts(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drain that fails mid-flight records what is knowable and nothing more.

    The review preflight and the write both check out of the backend's own
    pool, so the failing pool is calibrated to let the preflight through
    (checkout one) and time out at the drain's first checkout (checkout
    two): the route reports the bounded ``503`` (the cause, not a generic
    message) and the audit row says ``failed_unknown`` with no invented
    counts, because earlier batches may or may not have committed.
    """
    _enable_bulk_cancel(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    saturated = FailAfterNCheckoutsPool(module_pg_pool, fail_on=2)
    backend = postgres_backend_for_pool(saturated, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    # The operator reviewed while the pool was healthy; the degradation lands
    # between review and POST, so the POST's own preflight is checkout one on
    # the failing pool (it succeeds) and the drain's first batch is checkout
    # two (it times out).
    review = await _get(
        admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend),
        f"{_REVIEW_URL}?queue=bulkq",
    )
    digest = _review_digest(review.text)
    app = admin_app(module_pg_pool, schema, backend=backend)
    with structlog.testing.capture_logs() as logs:
        resp = await _post(
            app,
            _CANCEL_URL,
            {
                "queue": "bulkq",
                "reviewed_digest": digest,
                "confirm": "on",
            },
            token=token,
        )

    assert resp.status_code == 503
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    rows = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert len(rows) == 1
    detail = _audit_detail(rows[0])
    assert detail["status"] == "failed_unknown"
    assert detail["reviewed_digest"] == digest
    assert isinstance(detail["duration_ms"], (int, float))
    assert detail["duration_ms"] >= 0
    assert "cancelled_directly" not in detail
    assert "cancel_requested" not in detail
    failed_logs = [entry for entry in logs if entry.get("event") == "admin-job-bulk-cancel-failed"]
    assert len(failed_logs) == 1
    assert failed_logs[0]["reviewed_digest"] == digest
    assert isinstance(failed_logs[0]["duration_ms"], (int, float))
    assert failed_logs[0]["duration_ms"] >= 0
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}


class _InterleavedBulkCancelBackend:
    """Thin delegation wrapper that triggers a real DB side effect around ``cancel_where``.

    Used to exercise genuine race windows between the POST preflight probe, the
    write drain, and the post-commit residual probe against real PostgreSQL.
    """

    def __init__(
        self,
        inner: Backend,
        *,
        before_cancel: Callable[[], Awaitable[None]] | None = None,
        after_cancel: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._inner = inner
        self._before_cancel = before_cancel
        self._after_cancel = after_cancel

    async def list_cancel_candidates(
        self, job_filter: JobFilter, *, limit: int
    ) -> tuple[UUID, ...]:
        return await self._inner.list_cancel_candidates(job_filter, limit=limit)

    async def cancel_where(
        self,
        job_filter: JobFilter,
        reason: str | None = None,
        *,
        max_affected: int | None = None,
    ) -> BulkCancelResult:
        if self._before_cancel is not None:
            await self._before_cancel()
        result = await self._inner.cancel_where(
            job_filter,
            reason,
            max_affected=max_affected,
        )
        if self._after_cancel is not None:
            await self._after_cancel()
        return result


async def test_a_committed_bulk_cancel_degrades_cleanly_when_the_residual_probe_fails(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A post-commit residual read failure must preserve the committed outcome.

    Once ``cancel_where`` and the audit summary have landed, a timeout on the
    follow-up residual check degrades to a 200 summary carrying the committed
    counts and a reload prompt, never a bare 503 or an empty-digest form.
    """
    _enable_bulk_cancel(monkeypatch, limit=5)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)

    # Self-calibrate the backend checkout count of one successful POST so the
    # fault always targets the final checkout (the post-commit residual probe).
    await _seed(clean_jobs_app.backend, queue="calibq", count=2)
    calib_review = await _get(
        admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend),
        f"{_REVIEW_URL}?queue=calibq",
    )
    calibration = FailAfterNCheckoutsPool(module_pg_pool, fail_on=10_000)
    ok = await _post(
        admin_app(module_pg_pool, schema, backend=postgres_backend_for_pool(calibration, schema)),
        _CANCEL_URL,
        {"queue": "calibq", "reviewed_digest": _review_digest(calib_review.text), "confirm": "on"},
        token=token,
    )
    assert ok.status_code == 200
    last_checkout = calibration.calls

    jobs = await _seed(clean_jobs_app.backend, queue="lateq", count=2)
    review2 = await _get(
        admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend),
        f"{_REVIEW_URL}?queue=lateq",
    )
    digest2 = _review_digest(review2.text)
    failing = FailAfterNCheckoutsPool(module_pg_pool, fail_on=last_checkout, fail_once=True)
    with structlog.testing.capture_logs() as logs:
        resp = await _post(
            admin_app(module_pg_pool, schema, backend=postgres_backend_for_pool(failing, schema)),
            _CANCEL_URL,
            {"queue": "lateq", "reviewed_digest": digest2, "confirm": "on"},
            token=token,
        )

    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"cancelled"}
    rows = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert [r["target_id"] for r in rows] == ["Queue=calibq", "Queue=lateq"]
    assert _audit_detail(rows[1])["reviewed_digest"] == digest2

    assert resp.status_code == 200
    assert 'http-equiv="refresh"' not in resp.text
    assert "Bulk cancel finished: 2 cancelled, 0 cooperative cancel requests." in resp.text
    assert _attribute(resp.text, "data-bulk-cancel-residual-unavailable") == "true"
    assert "data-bulk-cancel-count" not in resp.text
    assert "data-bulk-cancel-digest" not in resp.text
    assert 'name="confirm"' not in resp.text
    assert "This will cancel <strong>None</strong>" not in resp.text
    assert "The remaining matching jobs could not be checked right now." in resp.text
    assert 'href="/jobs/bulk-cancel?queue=lateq"' in resp.text

    residual_logs = [
        entry
        for entry in logs
        if entry.get("event") == "admin-job-bulk-cancel-residual-unavailable"
    ]
    assert len(residual_logs) == 1
    assert residual_logs[0]["cancelled_directly"] == 2
    assert residual_logs[0]["cancel_requested"] == 0
    assert residual_logs[0]["cap_reached"] is False
    assert residual_logs[0]["reviewed_digest"] == digest2


async def test_a_capped_run_with_an_unavailable_residual_tells_operator_to_reload(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a run hits the cap and the follow-up probe fails, the capped notice
    must tell the operator the follow-up count could not be read."""
    _enable_bulk_cancel(monkeypatch, limit=2)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)

    await _seed(clean_jobs_app.backend, queue="capcalibq", count=2)
    calib_review = await _get(
        admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend),
        f"{_REVIEW_URL}?queue=capcalibq",
    )
    calibration = FailAfterNCheckoutsPool(module_pg_pool, fail_on=10_000)
    ok = await _post(
        admin_app(module_pg_pool, schema, backend=postgres_backend_for_pool(calibration, schema)),
        _CANCEL_URL,
        {
            "queue": "capcalibq",
            "reviewed_digest": _review_digest(calib_review.text),
            "confirm": "on",
        },
        token=token,
    )
    assert ok.status_code == 200
    last_checkout = calibration.calls

    await _seed(clean_jobs_app.backend, queue="caplateq", count=2)
    review = await _get(
        admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend),
        f"{_REVIEW_URL}?queue=caplateq",
    )
    failing = FailAfterNCheckoutsPool(module_pg_pool, fail_on=last_checkout, fail_once=True)
    resp = await _post(
        admin_app(module_pg_pool, schema, backend=postgres_backend_for_pool(failing, schema)),
        _CANCEL_URL,
        {"queue": "caplateq", "reviewed_digest": _review_digest(review.text), "confirm": "on"},
        token=token,
    )

    assert resp.status_code == 200
    assert (
        "The run stopped at the 2-job limit, and the follow-up count could not be read."
        in resp.text
    )
    assert "Reload this filter before retrying." in resp.text
    assert 'name="confirm"' not in resp.text


async def test_an_exact_cap_run_with_empty_residual_says_no_further_jobs_remain(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling exactly ``limit`` jobs sets ``cap_reached=True`` while leaving
    zero residual matches; the copy must not tell the operator to re-run."""
    _enable_bulk_cancel(monkeypatch, limit=2)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="exactq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    review = await _get(app, f"{_REVIEW_URL}?queue=exactq")
    digest = _review_digest(review.text)
    resp = await _post(
        app,
        _CANCEL_URL,
        {"queue": "exactq", "reviewed_digest": digest, "confirm": "on"},
        token=token,
    )

    assert resp.status_code == 200
    assert "Bulk cancel finished: 2 cancelled, 0 cooperative cancel requests." in resp.text
    assert (
        "The run stopped at the 2-job limit, and no further matching jobs remain right now."
        in resp.text
    )
    assert "another run below" not in resp.text
    assert 'name="confirm"' not in resp.text
    rows = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert len(rows) == 1
    assert _audit_detail(rows[0])["cap_reached"] is True
    assert _audit_detail(rows[0])["reviewed_digest"] == digest


async def test_a_capped_run_with_remaining_matches_within_cap_offers_a_follow_up_run(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a capped run leaves 1..limit residual matches, the summary directs
    the operator to the follow-up form rendered below with a fresh digest."""
    _enable_bulk_cancel(monkeypatch, limit=2)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="followq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)

    async def _seed_residual() -> None:
        await _seed(clean_jobs_app.backend, queue="followq", count=1)

    wrapped = _InterleavedBulkCancelBackend(clean_jobs_app.backend, after_cancel=_seed_residual)
    app = admin_app(module_pg_pool, schema, backend=wrapped)

    review = await _get(app, f"{_REVIEW_URL}?queue=followq")
    initial_digest = _review_digest(review.text)
    resp = await _post(
        app,
        _CANCEL_URL,
        {"queue": "followq", "reviewed_digest": initial_digest, "confirm": "on"},
        token=token,
    )

    assert resp.status_code == 200
    assert (
        "The run stopped at the 2-job limit, and remaining matching jobs can be cancelled in another run below."
        in resp.text
    )
    assert _attribute(resp.text, "data-bulk-cancel-count") == "1"
    assert _attribute(resp.text, "data-bulk-cancel-over-limit") == "false"
    assert 'name="confirm"' in resp.text
    assert _review_digest(resp.text) != initial_digest


async def test_a_capped_run_whose_residual_is_over_limit_withholds_the_form_and_advises_narrowing(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a capped run leaves more than ``limit`` residual matches, the page
    withholds the form and tells the operator to narrow the filter first."""
    _enable_bulk_cancel(monkeypatch, limit=2)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="overq", count=2)
    token = await admin_csrf_token(module_pg_pool, schema)

    async def _seed_over_limit_residual() -> None:
        await _seed(clean_jobs_app.backend, queue="overq", count=3)

    wrapped = _InterleavedBulkCancelBackend(
        clean_jobs_app.backend, after_cancel=_seed_over_limit_residual
    )
    app = admin_app(module_pg_pool, schema, backend=wrapped)

    review = await _get(app, f"{_REVIEW_URL}?queue=overq")
    resp = await _post(
        app,
        _CANCEL_URL,
        {"queue": "overq", "reviewed_digest": _review_digest(review.text), "confirm": "on"},
        token=token,
    )

    assert resp.status_code == 200
    assert (
        "The run stopped at the 2-job limit, and more than 2 matching jobs still remain. Narrow the filter on the jobs page before running again."
        in resp.text
    )
    assert "cannot be run as one action" in resp.text
    assert "another run below" not in resp.text
    assert "Run it again" not in resp.text
    assert 'name="confirm"' not in resp.text


async def test_a_zero_affected_run_reports_nothing_cancelled_and_writes_no_audit_row(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the reviewed jobs leave their cancellable state between preflight and
    drain, the summary reports zero matches and skips the audit row."""
    _enable_bulk_cancel(monkeypatch, limit=5)
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="goneq", count=1)
    token = await admin_csrf_token(module_pg_pool, schema)

    async def _cancel_before_drain() -> None:
        assert await clean_jobs_app.backend.write_cancel_request(jobs[0].id, "cancelled elsewhere")

    wrapped = _InterleavedBulkCancelBackend(
        clean_jobs_app.backend, before_cancel=_cancel_before_drain
    )
    app = admin_app(module_pg_pool, schema, backend=wrapped)

    review = await _get(app, f"{_REVIEW_URL}?queue=goneq")
    resp = await _post(
        app,
        _CANCEL_URL,
        {"queue": "goneq", "reviewed_digest": _review_digest(review.text), "confirm": "on"},
        token=token,
    )

    assert resp.status_code == 200
    assert "Bulk cancel finished: 0 cancelled, 0 cooperative cancel requests." in resp.text
    assert "No job matched that target any more, so nothing was cancelled." in resp.text
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []


# ── the gates and the entry point ───────────────────────────────────────


@pytest.mark.parametrize(
    ("method", "url"),
    [("GET", _REVIEW_URL), ("POST", _CANCEL_URL)],
    ids=("review", "write"),
)
async def test_the_bulk_cancel_knob_is_answered_before_any_token(
    method: str,
    url: str,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shipped default is off: both routes answer the config message the
    setting names, never a CSRF error that reads as a bug."""
    monkeypatch.delenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", raising=False)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    if method == "GET":
        async with admin_client(app) as client:
            resp = await client.get(url)
    else:
        resp = await _post_without_csrf(app, url, {"queue": "bulkq", "confirm": "on"})

    assert resp.status_code == 403
    detail = resp.json()["detail"]
    assert "TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL" in detail
    assert "CSRF" not in detail


async def test_the_actions_knob_still_guards_the_bulk_cancel_surface(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bulk cancel is a mutation, so the shared actions gate answers first."""
    _enable_bulk_cancel(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _post_without_csrf(app, _CANCEL_URL, {"queue": "bulkq", "confirm": "on"})

    assert resp.status_code == 403
    assert "TASKQ_ADMIN_ACTIONS_ENABLED" in resp.json()["detail"]


async def test_the_token_is_required_once_both_gates_are_on(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With both opt-ins on, the POST is CSRF-guarded like every other mutation."""
    _enable_bulk_cancel(monkeypatch)
    app = admin_app(module_pg_pool, module_pg_schema.schema_name)

    resp = await _post_without_csrf(app, _CANCEL_URL, {"queue": "bulkq", "confirm": "on"})

    assert resp.status_code == 403
    assert "CSRF" in resp.json()["detail"]


@pytest.mark.parametrize(
    ("knob_on", "filters", "tab", "expect_link"),
    [
        (True, "status=pending", "live", True),
        (True, "", "live", False),
        (True, "status=pending", "archived", False),
        (False, "status=pending", "live", False),
    ],
    ids=("offered", "no-mapped-filter", "archived-tab", "knob-off"),
)
async def test_the_jobs_list_links_to_the_review_only_when_it_can_run(
    knob_on: bool,
    filters: str,
    tab: str,
    expect_link: bool,
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The entry point is offered only where the write can run: both opt-ins on,
    the live tab, and at least one operand the bulk write can express. A link to
    a page whose only answer is ``403`` (or to an empty target) is not a link.
    """
    if knob_on:
        _enable_bulk_cancel(monkeypatch)
    else:
        monkeypatch.delenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", raising=False)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    query = "&".join(part for part in (f"tab={tab}", filters) if part)
    resp = await _get(app, f"/jobs?{query}")

    assert resp.status_code == 200
    assert ("/jobs/bulk-cancel?" in resp.text) is expect_link


async def test_the_entry_point_rides_the_swapped_table_fragment(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The link is re-derived by the request that produced the visible rows.

    The jobs table is replaced in place by every filter submit, page turn, and
    poll, so a link held in the page chrome would keep describing the filters
    of the last full page load while the table showed another set. Rendering it
    with the fragment means the HTMX response carries the link for ITS filters,
    which is what an operator clicking straight after a filter submit gets.
    """
    _enable_bulk_cancel(monkeypatch)
    schema = module_pg_schema.schema_name
    await _seed(clean_jobs_app.backend, queue="bulkq", count=1)
    await _seed(clean_jobs_app.backend, queue="otherq", count=1)
    app = admin_app(module_pg_pool, schema, backend=clean_jobs_app.backend)

    async with admin_client(app) as client:
        fragment = await client.get("/jobs?queue=otherq", headers={"HX-Request": "true"})

    assert fragment.status_code == 200
    assert "/jobs/bulk-cancel?queue=otherq" in fragment.text, (
        "the swapped fragment must carry the entry point for the filters it rendered"
    )
    assert "queue=bulkq" not in fragment.text, (
        "a stale page-chrome link would name the previous filter set"
    )
