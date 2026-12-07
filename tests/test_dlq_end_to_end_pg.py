"""The assembled dead-letter operator lifecycle across every shipped surface.

Each per-surface suite pins one vertical surface against real PostgreSQL.
This module pins the *seams between them*: one migrated schema, one set of
terminal failures captured by the ``01.00.48`` trigger, and one episode set
read and worked through every real production entry point —
``TaskQ``/``JobsClient``, ``taskq dlq``, the Admin UI's ``/dead-letters``
pages (with their ``admin_audit`` trail), the leader's dead-letter gauges,
and the leader's ``dlq_prune`` sweep.

Two journeys:

* every read surface agrees about the episodes the trigger captured, and
* an admin redrive plus a CLI discard close two episodes (audited, linked,
  attributable), the retention sweep deletes the aged discarded row but
  retains the aged redriven one whose source is still in hot jobs, and the
  sampler's depth/age follow the open set down to absent.

Only true external boundaries are untouched: the database is real, the OTel
reader observes the production callbacks, and the CLI runs the real
``taskq.cli:app``. The two fixture-owned writes under ``tests/_dlq_fixtures.py``
impersonate elapsed time (an aged ``entered_at``/``closed_at``), which a test
cannot produce from the wall clock.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import asyncpg
import httpx
import pytest
import structlog

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
pytest.importorskip("jinja2", reason="requires taskq[fastapi]")

from fastapi import FastAPI
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from typer.testing import CliRunner, Result

from taskq import TaskQ
from taskq.audit import ANONYMOUS_SUBJECT
from taskq.backend._protocol import JobId
from taskq.backend.postgres import PostgresBackend
from taskq.cli import app
from taskq.dlq import DeadLetterEntry, DeadLetterFilter
from taskq.testing.assertions import plain_cli_output
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from tests._dlq_fixtures import (
    age_closed_episodes,
    backdate_open_episode,
    ensure_worker,
    failed_job,
    fresh_worker_id,
)
from tests._dlq_leader_drivers import (
    DEAD_LETTER_GAUGES,
    bind_gauges,
    has_event,
    metric_points,
    record_sweep_events,
    run_queue_depth_tick,
    run_sweep_loop_until,
)
from tests.web_admin._fixtures import (
    admin_app,
    admin_audit_rows,
    admin_client,
    get_csrf_then_post,
)

pytestmark = [pytest.mark.integration, pytest.mark.fastapi]

_DEPTH_GAUGE = "taskq.jobs.dead_letter_depth"
_AGE_GAUGE = "taskq.jobs.dead_letter_oldest_age_seconds"

#: How long the retention sweep keeps a closed episode in this journey. The
#: shipped default is longer, so naming the window here keeps the aging below
#: meaningful even if that default changes.
_CLOSED_RETENTION = timedelta(days=30)

runner = CliRunner()


@pytest.fixture(autouse=True)
def _operator_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The admin routes' real configuration path, in its dev/action shape.

    The shared ``tests/web_admin`` dev fixture is path-gated to that directory,
    so a suite at the ``tests/`` root sets the same environment itself.
    Redrive carries its own opt-in (the shipped default is off), and the CSRF
    cookie must be non-Secure for httpx to store it over ``http://test``.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE", "true")


@pytest.fixture(autouse=True)
def _machine_readable_stdout() -> Iterator[None]:
    """Keep the CLI's stdout a single document whatever the process logs.

    A process-global structlog chain that renders to stdout (structlog's own
    default, which other suites in this process install and tear down) would
    interleave its lines with the ``--json`` document asserted below. TaskQ's
    own ``setup_logging`` writes to stderr, so this is isolation for a global
    another module owns, not a production workaround.
    """
    with structlog.testing.capture_logs():
        yield


# ── seeding through the real writers and the capture trigger ─────────────


async def _capture_terminal_failures(
    backend: PostgresBackend, error_classes: tuple[str, ...]
) -> list[DeadLetterEntry]:
    """Terminalise *error_classes* one job at a time; return their episodes.

    Every job is enqueued, claimed, and failed through the backend's own
    writers, so each open episode is the ``01.00.48`` trigger's capture — no
    row is constructed by the test.
    """
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    entries: list[DeadLetterEntry] = []
    for error_class in error_classes:
        source_job_id = await failed_job(backend, worker_id, error_class=error_class)
        page = await backend.list_dead_letters(
            DeadLetterFilter(source_job_id=source_job_id), limit=10
        )
        (entry,) = page.entries
        entries.append(entry)
    return entries


# ── the operator entry points ────────────────────────────────────────────


def _point_cli_at(monkeypatch: pytest.MonkeyPatch, schema: ModulePgSchema) -> None:
    """Point the CLI's own settings path at this module's migrated schema."""
    monkeypatch.setenv("TASKQ_PG_DSN", schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema.schema_name)


async def _invoke_cli(*args: str) -> Result:
    """Invoke the real CLI app off this test's event loop.

    Each command calls ``asyncio.run``, which a running loop forbids; the
    thread hop gives the invocation the fresh event loop a real ``taskq``
    process has, so the client lifecycle under test is the real one.
    """
    return await asyncio.to_thread(runner.invoke, app, ["dlq", *args])


def _json_document(result: Result) -> dict[str, Any]:
    """The one JSON document a ``--json`` command printed."""
    assert result.exit_code == 0, f"stdout: {result.stdout!r} stderr: {result.stderr!r}"
    document = json.loads(result.stdout)
    assert isinstance(document, dict)
    return document


async def _get(admin: FastAPI, url: str) -> httpx.Response:
    async with admin_client(admin) as client:
        return await client.get(url)


# ── gauge observations ───────────────────────────────────────────────────


def _depth(reader: InMemoryMetricReader) -> list[int]:
    return [int(point.value) for point in metric_points(reader, _DEPTH_GAUGE)]


def _oldest_age(reader: InMemoryMetricReader) -> list[float]:
    return [float(point.value) for point in metric_points(reader, _AGE_GAUGE)]


# ── read surfaces agree about what the trigger captured ──────────────────


async def test_every_operator_surface_reads_the_episodes_the_trigger_captured(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A terminal failure is visible, with the same identity and structural
    reason, through the client, the CLI, the Admin UI, and the leader gauges.

    The reason ladder is the trigger's, so the three failures exercise it
    (plain, poison, deadline) while every read surface agrees on the result.
    """
    backend = clean_jobs_app.backend
    entries = await _capture_terminal_failures(
        backend, ("ValueError", "PayloadValidationError", "DeadlineExceeded")
    )
    assert [entry.state for entry in entries] == ["open", "open", "open"]
    assert [entry.dlq_reason for entry in entries] == ["failed", "poison", "deadline_exceeded"]
    expected_ids = {str(entry.dead_letter_id) for entry in entries}
    _point_cli_at(monkeypatch, module_pg_schema)

    reader = bind_gauges(monkeypatch, *DEAD_LETTER_GAUGES)
    await run_queue_depth_tick(clean_jobs_app, monkeypatch)

    assert _depth(reader) == [3], "the leader's sample must count every open episode"
    (age,) = _oldest_age(reader)
    assert 0 <= age < 120, f"the age is the oldest open episode's, in seconds: {age}"

    # The client surface reads the same rows the sampler counted.
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
        page = await tq.list_dead_letters()
        assert {str(entry.dead_letter_id) for entry in page.entries} == expected_ids
        poison = await tq.get_dead_letter(entries[1].dead_letter_id)
    assert poison is not None
    assert poison.dlq_reason == "poison"
    assert poison.source_job_id == entries[1].source_job_id

    # The CLI's list and show read the same rows through its own client.
    listed = _json_document(await _invoke_cli("list", "--json"))
    assert {row["dead_letter_id"] for row in listed["entries"]} == expected_ids
    shown = _json_document(await _invoke_cli("show", str(entries[1].dead_letter_id), "--json"))
    assert shown["entry"]["dlq_reason"] == "poison"
    assert shown["entry"]["state"] == "open"
    assert shown["source"]["job_id"] == str(entries[1].source_job_id)
    assert shown["source"]["error_class"] == "PayloadValidationError"

    # The Admin UI's list and detail pages render the same episodes and
    # link each one to its source job.
    admin = admin_app(module_pg_pool, module_pg_schema.schema_name, backend=backend)
    listing = await _get(admin, "/dead-letters")
    assert listing.status_code == 200
    for entry in entries:
        assert str(entry.dead_letter_id) in listing.text
        assert f"/jobs/{entry.source_job_id}" in listing.text
    detail = await _get(admin, f"/dead-letters/{entries[1].dead_letter_id}")
    assert detail.status_code == 200
    assert "poison" in detail.text
    assert f"/jobs/{entries[1].source_job_id}" in detail.text


# ── the operator lifecycle: redrive, discard, prune, re-sample ───────────


async def test_redrive_discard_prune_and_resample_converge_every_surface(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One episode is redriven through the Admin UI, one discarded through the
    CLI, one stays open; the aged discard is pruned away while the redriven
    episode is retained for its still-hot source, and the sampler's depth/age
    follow the open set to absent.

    Each hand-off is read back at its observable: the clone through the
    backend/CLI, the audit trail through ``admin_audit``, the discard's reason
    and attribution on the backend entry, and the pruning through leader
    telemetry plus the episode's own disappearance.
    """
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    redriven_entry, discarded_entry, survivor = await _capture_terminal_failures(
        backend, ("ValueError", "ValueError", "ValueError")
    )
    _point_cli_at(monkeypatch, module_pg_schema)
    reader = bind_gauges(monkeypatch, *DEAD_LETTER_GAUGES)
    await run_queue_depth_tick(clean_jobs_app, monkeypatch)
    assert _depth(reader) == [3]

    admin = admin_app(module_pg_pool, schema, backend=backend)

    # ── an operator redrives one episode through the Admin UI ────────────
    redrive = await get_csrf_then_post(
        admin,
        "/dead-letters",
        f"/dead-letters/{redriven_entry.dead_letter_id}/redrive",
    )
    assert redrive.status_code == 303
    assert redrive.headers["location"] == f"/dead-letters/{redriven_entry.dead_letter_id}"

    redriven = await backend.get_dead_letter(redriven_entry.dead_letter_id)
    assert redriven is not None and redriven.state == "redriven"
    assert redriven.closed_by == ANONYMOUS_SUBJECT, "the route's principal reached the close"
    clone_id = redriven.redriven_job_id
    assert clone_id is not None
    clone = await backend.get(JobId(clone_id))
    assert clone is not None and clone.status == "pending", "the redrive created a live job"
    assert (clone.actor, clone.queue) == (redriven_entry.actor, redriven_entry.queue)
    assert clone.metadata["redriven_from_job_id"] == str(redriven_entry.source_job_id)
    assert clone.metadata["dead_letter_id"] == str(redriven_entry.dead_letter_id)

    rows = await admin_audit_rows(module_pg_pool, schema, "dlq.redrive")
    assert len(rows) == 1, "one admin redrive records exactly one audit row"
    assert rows[0]["principal_subject"] == ANONYMOUS_SUBJECT
    assert rows[0]["target_type"] == "dead_letter"
    assert rows[0]["target_id"] == str(redriven_entry.dead_letter_id)
    audit_detail = json.loads(rows[0]["detail"])
    assert audit_detail["status"] == "redriven"
    assert audit_detail["redriven_job_id"] == str(clone_id)

    # The Admin UI's detail page reflects the mutation it just made, and the
    # CLI reads the closed episode the Admin UI wrote.
    detail = await _get(admin, f"/dead-letters/{redriven_entry.dead_letter_id}")
    assert detail.status_code == 200
    assert f"/jobs/{clone_id}" in detail.text
    shown = _json_document(await _invoke_cli("show", str(redriven_entry.dead_letter_id), "--json"))
    assert shown["entry"]["state"] == "redriven"
    assert shown["entry"]["redriven_job_id"] == str(clone_id)

    # ── an operator discards another through the CLI ─────────────────────
    discard = await _invoke_cli(
        "discard", str(discarded_entry.dead_letter_id), "--reason-text", "  obsolete work  "
    )
    assert discard.exit_code == 0, discard.stderr
    discarded = await backend.get_dead_letter(discarded_entry.dead_letter_id)
    assert discarded is not None and discarded.state == "discarded"
    assert discarded.close_reason == "obsolete work"
    assert discarded.closed_by is not None and discarded.closed_by.startswith("cli:")

    # The CLI now lists only the episode nobody has closed.
    listed = _json_document(await _invoke_cli("list", "--json"))
    assert [row["dead_letter_id"] for row in listed["entries"]] == [str(survivor.dead_letter_id)]

    # The Admin UI's open list agrees with the CLI's: both closures left it.
    open_listing = await _get(admin, "/dead-letters")
    assert open_listing.status_code == 200
    assert str(survivor.dead_letter_id) in open_listing.text
    assert str(redriven_entry.dead_letter_id) not in open_listing.text
    assert str(discarded_entry.dead_letter_id) not in open_listing.text

    # The next sample follows the two closures down to one open episode.
    await run_queue_depth_tick(clean_jobs_app, monkeypatch)
    assert _depth(reader) == [1]
    assert len(_oldest_age(reader)) == 1

    # ── the closed episodes age out; the open one survives the prune ─────
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await age_closed_episodes(conn, schema, age=_CLOSED_RETENTION + timedelta(days=1))
        await backdate_open_episode(conn, schema, survivor.dead_letter_id, age=timedelta(hours=2))
    finally:
        await conn.close()

    events = record_sweep_events(monkeypatch)
    await run_sweep_loop_until(
        clean_jobs_app,
        events=events,
        settings={"dlq_closed_retention_period": _CLOSED_RETENTION},
        until=lambda seen: has_event(seen, ("rows", "dlq_prune", 0)),
    )

    assert [event[2] for event in events if event[:2] == ("rows", "dlq_prune")] == [1, 0], (
        "only the aged discarded episode goes in the first batch: the aged "
        "'redriven' one is retained while its source job is still in jobs, "
        "then the drain's empty pass"
    )
    retained = await backend.get_dead_letter(redriven_entry.dead_letter_id)
    assert retained is not None and retained.state == "redriven", (
        "the redriven episode is the retry guard for a source that is still in hot "
        "jobs; the prune must retain it however old it is"
    )
    assert await backend.get_dead_letter(discarded_entry.dead_letter_id) is None
    surviving = await backend.get_dead_letter(survivor.dead_letter_id)
    assert surviving is not None and surviving.state == "open", (
        "the prune must never age-delete an open episode"
    )
    # The prune deletes episodes, never the rows they reference.
    for entry in (redriven_entry, discarded_entry, survivor):
        assert await backend.get(entry.source_job_id) is not None
    assert await backend.get(JobId(clone_id)) is not None

    # The CLI agrees that the pruned episode is gone and the retained one is not.
    pruned = await _invoke_cli("show", str(discarded_entry.dead_letter_id), "--json")
    assert pruned.exit_code == 1
    assert "no dead letter" in plain_cli_output(pruned.stderr)
    kept = _json_document(await _invoke_cli("show", str(redriven_entry.dead_letter_id), "--json"))
    assert kept["entry"]["state"] == "redriven"

    # ── the next sample reports the pruned backlog and the aged survivor ─
    await run_queue_depth_tick(clean_jobs_app, monkeypatch)

    assert _depth(reader) == [1], "closed episodes never count toward the open depth"
    (age,) = _oldest_age(reader)
    assert 7200 <= age < 7500, f"the survivor's age in seconds, computed by the database: {age}"

    # ── the final open episode closes; the gauges go quiet ───────────────
    closing = await _invoke_cli(
        "discard", str(survivor.dead_letter_id), "--reason-text", "triage complete"
    )
    assert closing.exit_code == 0, closing.stderr
    await run_queue_depth_tick(clean_jobs_app, monkeypatch)

    assert _depth(reader) == [0]
    assert _oldest_age(reader) == [], (
        "no open episode has an age: a fabricated 0 would read as a just-arrived one"
    )

    # ── every read surface now reports an empty open queue ───────────────
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
        assert (await tq.list_dead_letters()).entries == []
        assert await tq.get_dead_letter(survivor.dead_letter_id) is not None
        assert await tq.get_dead_letter(discarded_entry.dead_letter_id) is None
        assert await tq.get_dead_letter(redriven_entry.dead_letter_id) is not None

    assert _json_document(await _invoke_cli("list", "--json")) == {
        "entries": [],
        "next_cursor": None,
    }
    text = await _invoke_cli("list")
    assert text.exit_code == 0, text.stderr
    assert "no open dead letters match" in plain_cli_output(text.stdout)

    listing = await _get(admin, "/dead-letters")
    assert listing.status_code == 200
    assert "No open dead letters match." in listing.text
    closed_detail = await _get(admin, f"/dead-letters/{survivor.dead_letter_id}")
    assert closed_detail.status_code == 200
    assert "triage complete" in closed_detail.text
