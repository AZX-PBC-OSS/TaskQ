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

Two more carry the mutual-exclusion contract through every operator door and
through the leader's own drain:

* a redriven source is refused by the client, the Admin UI and the CLI alike
  while the clone that owns the re-run stays an ordinary retryable job, and
* the leader's `dlq_prune` sweep drains eligible episodes past a retained
  backlog larger than its batch, then releases the retained ones in bounded
  batches once their sources leave hot `jobs`.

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
from math import ceil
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
from taskq.audit import ACTION_JOB_RETRY, ANONYMOUS_SUBJECT
from taskq.backend._protocol import JobId
from taskq.backend.postgres import PostgresBackend
from taskq.cli import app
from taskq.dlq import DeadLetterEntry, DeadLetterFilter
from taskq.testing.assertions import plain_cli_output
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker._leader_shared import prune_terminal_jobs
from tests._dlq_fixtures import (
    DEFAULT_QUEUE,
    age_closed_episodes,
    backdate_open_episode,
    ensure_worker,
    fail_running_job,
    failed_job,
    fresh_worker_id,
)
from tests._dlq_leader_drivers import (
    DEAD_LETTER_GAUGES,
    PASS_MARKER,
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

#: The prune's per-batch bound in the assembled leader-drain journey. Small so
#: more episodes than one batch fit in a single test's seed, and so the drain
#: visibly spans batches rather than succeeding in one statement.
_PRUNE_BATCH_SIZE = 2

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


async def _invoke(*args: str) -> Result:
    """Invoke the real CLI app off this test's event loop.

    Each command calls ``asyncio.run``, which a running loop forbids; the
    thread hop gives the invocation the fresh event loop a real ``taskq``
    process has, so the client lifecycle under test is the real one.
    """
    return await asyncio.to_thread(runner.invoke, app, list(args))


async def _invoke_cli(*args: str) -> Result:
    """Invoke a ``taskq dlq`` command through the real CLI app."""
    return await _invoke("dlq", *args)


async def _invoke_job_cli(*args: str) -> Result:
    """Invoke a ``taskq job`` command through the real CLI app."""
    return await _invoke("job", *args)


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


def _first_tick_rows(events: list[tuple[Any, ...]], sweep_name: str) -> list[Any]:
    """The row counts one sweep produced in the first tick, batches in order.

    Splitting at the runner's pass marker is what separates a tick's own drain
    from the next tick's first batch: the prune family runs on every tick, so
    the whole event stream cannot tell a multi-batch drain from slow ticks.
    """
    tick = events[: events.index(PASS_MARKER) + 1]
    return [event[2] for event in tick if event[:2] == ("rows", sweep_name)]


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


# ── the redrive clone owns the re-run; the source is refused ─────────────


async def test_retrying_a_redriven_source_is_refused_on_every_operator_surface(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A redriven source cannot be re-pended from any door, and its clone can.

    One episode is redriven through the Admin UI, then the source is offered to
    retry three ways: the ``TaskQ`` facade, the Admin UI's
    ``POST /jobs/{id}/retry`` (which must answer conflict and record no audit
    row) and ``taskq job retry`` (which must exit non-zero). Every door leaves
    the source failed, so only the clone holds the re-run. The clone is then an
    ordinary job: failing it and retrying it through the same CLI command
    re-pends it.
    """
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    (entry,) = await _capture_terminal_failures(backend, ("ValueError",))
    _point_cli_at(monkeypatch, module_pg_schema)
    admin = admin_app(module_pg_pool, schema, backend=backend)

    redrive = await get_csrf_then_post(
        admin,
        "/dead-letters",
        f"/dead-letters/{entry.dead_letter_id}/redrive",
    )
    assert redrive.status_code == 303
    redriven = await backend.get_dead_letter(entry.dead_letter_id)
    assert redriven is not None and redriven.state == "redriven"
    clone_id = redriven.redriven_job_id
    assert clone_id is not None

    # ── the client facade refuses the source ─────────────────────────────
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
        assert await tq.retry_job(entry.source_job_id) is False
    source = await backend.get(entry.source_job_id)
    assert source is not None and source.status == "failed"

    # ── the Admin UI answers conflict and records no retry ───────────────
    refused = await get_csrf_then_post(
        admin, f"/jobs/{entry.source_job_id}", f"/jobs/{entry.source_job_id}/retry"
    )
    assert refused.status_code == 409
    assert await admin_audit_rows(module_pg_pool, schema, ACTION_JOB_RETRY) == [], (
        "a refused retry must not claim an operator re-run it did not perform"
    )
    source = await backend.get(entry.source_job_id)
    assert source is not None and source.status == "failed"

    # ── the CLI exits non-zero and names the refusal ─────────────────────
    refused_cli = await _invoke_job_cli("retry", str(entry.source_job_id))
    assert refused_cli.exit_code == 1
    refused_text = plain_cli_output(refused_cli.stderr)
    assert "redriven" in refused_text, refused_text
    source = await backend.get(entry.source_job_id)
    assert source is not None and source.status == "failed"

    # The clone is the one live execution of this work.
    clone = await backend.get(JobId(clone_id))
    assert clone is not None and clone.status == "pending"

    # ── the clone fails; the same CLI door re-pends it ───────────────────
    claimed = await backend.dispatch_batch(
        worker_id, [DEFAULT_QUEUE], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert [row.id for row in claimed] == [JobId(clone_id)]
    await fail_running_job(backend, JobId(clone_id), worker_id)
    failed_clone = await backend.get(JobId(clone_id))
    assert failed_clone is not None and failed_clone.status == "failed"

    retried = await _invoke_job_cli("retry", str(clone_id))
    assert retried.exit_code == 0, retried.stderr
    retried_clone = await backend.get(JobId(clone_id))
    assert retried_clone is not None and retried_clone.status == "pending", (
        "the clone is a normal job: only the redriven source is refused"
    )


# ── the leader's own drain past a retained backlog ───────────────────────


async def test_leader_prune_drains_past_a_retained_redriven_backlog_and_releases_it(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The leader's `dlq_prune` drain reaches every eligible episode behind a
    retained backlog wider than its batch, then releases that backlog in
    bounded batches once the sources leave hot `jobs`.

    ``_PRUNE_BATCH_SIZE + 2`` aged episodes are redriven through the Admin UI
    (their sources stay in hot `jobs`, so they are retained however old they
    are) and sit, by close time, between two aged discarded episodes that are
    older and two that are newer; one more redriven episode has its source
    leave hot `jobs`, which makes it eligible. A batch smaller than the
    retained backlog must still delete every eligible episode — discarded and
    unblocked redriven alike — in the same tick's drain without stalling on an
    empty batch, and the retained episodes must keep refusing retry on every
    operator surface. The real terminal-retention sweep then archives the
    remaining sources, and the next tick deletes those episodes batch by
    batch.
    """
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _point_cli_at(monkeypatch, module_pg_schema)

    retained_count = _PRUNE_BATCH_SIZE + 2
    entries = await _capture_terminal_failures(backend, ("ValueError",) * (retained_count + 5))
    older = entries[:2]
    retained = entries[2 : 2 + retained_count]
    released = entries[2 + retained_count]
    newer = entries[3 + retained_count :]

    # The episodes under test are redriven through the Admin UI, so each one is
    # the clone's owner and, while its source is hot, the source's retry guard.
    admin = admin_app(module_pg_pool, schema, backend=backend)
    for entry in [*retained, released]:
        redrive = await get_csrf_then_post(
            admin,
            "/dead-letters",
            f"/dead-letters/{entry.dead_letter_id}/redrive",
        )
        assert redrive.status_code == 303
    eligible = older + newer
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as tq:
        discard = await tq.discard_dead_letters(
            [entry.dead_letter_id for entry in eligible], reason="obsolete work"
        )
    assert discard.discarded == len(eligible)

    # One leader call per deleting batch, plus the empty call that ends the
    # drain: the tick bound the two sweeps below need, derived from the seed.
    drain_batches = ceil((len(eligible) + 1) / _PRUNE_BATCH_SIZE) + 1

    # One redriven source leaves hot `jobs` (the retention sweep's delete, or
    # an operator's), which is what makes its episode prune-ready.
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'DELETE FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is a $1 bind.
            released.source_job_id,
        )
    finally:
        await conn.close()

    # Age them so the eligible ones straddle the retained backlog, and all of
    # them are past the retention window.
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await age_closed_episodes(
            conn,
            schema,
            age=_CLOSED_RETENTION + timedelta(days=10),
            dead_letter_ids=[entry.dead_letter_id for entry in older],
        )
        await age_closed_episodes(
            conn,
            schema,
            age=_CLOSED_RETENTION + timedelta(days=5),
            dead_letter_ids=[entry.dead_letter_id for entry in retained],
        )
        await age_closed_episodes(
            conn,
            schema,
            age=_CLOSED_RETENTION + timedelta(days=3),
            dead_letter_ids=[released.dead_letter_id],
        )
        await age_closed_episodes(
            conn,
            schema,
            age=_CLOSED_RETENTION + timedelta(days=2),
            dead_letter_ids=[entry.dead_letter_id for entry in newer],
        )
    finally:
        await conn.close()

    # ── one tick drains every eligible episode past the retained backlog ─
    events = record_sweep_events(monkeypatch)
    await run_sweep_loop_until(
        clean_jobs_app,
        events=events,
        settings={
            "dlq_closed_retention_period": _CLOSED_RETENTION,
            "prune_batch_size": _PRUNE_BATCH_SIZE,
            "sweep_drain_batches": drain_batches,
        },
        until=lambda seen: has_event(seen, PASS_MARKER),
    )

    assert _first_tick_rows(events, "dlq_prune") == [
        _PRUNE_BATCH_SIZE,
        _PRUNE_BATCH_SIZE,
        1,
        0,
    ], (
        "one tick's drain must keep reaching eligible rows (discarded and "
        "unblocked redriven alike), oldest first, past the retained backlog, "
        "and end on the empty batch that proves it is drained"
    )
    for entry in eligible:
        assert await backend.get_dead_letter(entry.dead_letter_id) is None
    assert await backend.get_dead_letter(released.dead_letter_id) is None, (
        "a redriven episode whose source left hot jobs is prune-ready"
    )
    for entry in retained:
        kept = await backend.get_dead_letter(entry.dead_letter_id)
        assert kept is not None and kept.state == "redriven", (
            "the episode is the retry guard for a source still in hot jobs; the "
            "prune must retain it however old it is"
        )
        assert await backend.retry_job(entry.source_job_id) is False
        source = await backend.get(entry.source_job_id)
        assert source is not None and source.status == "failed"

    # The retained guards keep refusing on the Admin UI and the CLI too.
    kept_entry = retained[0]
    refused = await get_csrf_then_post(
        admin, f"/jobs/{kept_entry.source_job_id}", f"/jobs/{kept_entry.source_job_id}/retry"
    )
    assert refused.status_code == 409
    assert await admin_audit_rows(module_pg_pool, schema, ACTION_JOB_RETRY) == []
    refused_cli = await _invoke_job_cli("retry", str(kept_entry.source_job_id))
    assert refused_cli.exit_code == 1

    # ── the sources leave hot jobs; the next tick releases each guard ────
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await prune_terminal_jobs(
            conn,
            retention_per_status={"failed": timedelta(0)},
            archive_retention=timedelta(days=30),
            schema=schema,
        )
        remaining = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',  # noqa: S608  # Why: fixture-owned schema identifier; the ids are a $1 bind.
            [entry.source_job_id for entry in retained],
        )
    finally:
        await conn.close()
    assert remaining == 0, "the retention sweep must have archived every retained source"

    release_events = record_sweep_events(monkeypatch)
    await run_sweep_loop_until(
        clean_jobs_app,
        events=release_events,
        settings={
            "dlq_closed_retention_period": _CLOSED_RETENTION,
            "prune_batch_size": _PRUNE_BATCH_SIZE,
            "sweep_drain_batches": drain_batches,
        },
        until=lambda seen: has_event(seen, PASS_MARKER),
    )

    assert _first_tick_rows(release_events, "dlq_prune") == [
        _PRUNE_BATCH_SIZE,
        _PRUNE_BATCH_SIZE,
        0,
    ], "the released guards must delete in bounded batches, not one unbounded statement"
    for entry in retained:
        assert await backend.get_dead_letter(entry.dead_letter_id) is None
