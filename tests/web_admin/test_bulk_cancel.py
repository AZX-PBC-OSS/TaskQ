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
* the record: one ``admin_audit`` summary row per run against ``job_set``, and a
  ``failed_unknown`` row (no fabricated counts) when the drain fails;
* the gates: both opt-ins are answered before the CSRF token, and the jobs list
  offers no link to a page whose only answer would be ``403``.

The real-PostgreSQL cases run through the real router over a migrated schema, so
the review count and the write are the statements production issues.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import httpx  # Why: the importorskip guards above must precede these imports.
from fastapi import FastAPI

from taskq.audit import ACTION_JOB_BULK_CANCEL, REASON_MAX_LENGTH, TARGET_TYPE_JOB_SET
from taskq.backend._protocol import Backend, JobRow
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
    assert _attribute(body, "data-bulk-cancel-count") == "3"
    assert _attribute(body, "data-bulk-cancel-over-limit") == "false"
    assert 'name="confirm"' in body, "the page must require explicit confirmation"
    assert 'value="bulkq"' in body, "the reviewed operand must travel with the form"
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

    resp = await _post(
        app,
        _CANCEL_URL,
        {"queue": "bulkq", "confirm": "on", "reason": "tenant offboarding"},
        token=token,
    )

    assert resp.status_code == 200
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
    assert detail["predicates"] == {"Queue": "bulkq"}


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
        resp = await client.post(
            _CANCEL_URL,
            data={
                "csrf_token": token,
                "queue": "bulkq",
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
    resp = await _post(app, _CANCEL_URL, {"queue": "bulkq", "confirm": "on"}, token=token)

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

    too_long = await _post(
        app,
        _CANCEL_URL,
        {"queue": "bulkq", "confirm": "on", "reason": "x" * (REASON_MAX_LENGTH + 1)},
        token=token,
    )

    assert too_long.status_code == 400
    assert str(REASON_MAX_LENGTH) in too_long.json()["detail"]
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}
    assert await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL) == []

    at_the_bound = await _post(
        app,
        _CANCEL_URL,
        {"queue": "bulkq", "confirm": "on", "reason": "y" * REASON_MAX_LENGTH},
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
    declined = await _post(app, _CANCEL_URL, {"queue": "bulkq", "confirm": "false"}, token=token)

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

    The backend pool is saturated for this request, so the failure lands at the
    drain's first checkout: the route reports the bounded ``503`` (the cause,
    not a generic message) and the audit row says ``failed_unknown`` with no
    invented counts, because earlier batches may or may not have committed.
    """
    _enable_bulk_cancel(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    jobs = await _seed(clean_jobs_app.backend, queue="bulkq", count=2)
    saturated = FailAfterNCheckoutsPool(module_pg_pool, fail_on=1)
    backend = postgres_backend_for_pool(saturated, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    resp = await _post(app, _CANCEL_URL, {"queue": "bulkq", "confirm": "on"}, token=token)

    assert resp.status_code == 503
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    rows = await audit_rows(module_pg_pool, schema, ACTION_JOB_BULK_CANCEL)
    assert len(rows) == 1
    detail = _audit_detail(rows[0])
    assert detail["status"] == "failed_unknown"
    assert "cancelled_directly" not in detail
    assert set((await _statuses(module_pg_pool, schema, jobs)).values()) == {"pending"}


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
