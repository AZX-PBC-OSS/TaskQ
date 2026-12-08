"""``taskq dlq`` — the operator CLI over the formal dead-letter queue.

Two layers in one module:

* **The fail-closed boundary.** Every closed-set flag, UUID, cursor,
  limit, duration, and target combination is rejected before the command
  opens a client, so a mistyped command can never reach a mutation. These
  cases need no database: the tests run without one and assert that the
  client seam was never entered.
* **The operator workflow against migrated PostgreSQL**, driven through the
  real ``taskq.cli:app`` and its real ``cli_client``: ``list`` paginates
  and filters, ``show`` resolves open, closed, archived, and purged
  sources, ``redrive`` clones or refuses with the workflow retry command,
  and ``discard`` records its reason. Both output modes and the exit code
  are asserted together with the database state the command left behind.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import shlex
from collections.abc import AsyncGenerator, Iterator
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, NoReturn
from uuid import UUID

import asyncpg
import pytest
import structlog
import typer
from typer.testing import CliRunner, Result

from taskq._cli_common import cli_client
from taskq._ids import new_base62, new_uuid
from taskq.backend._protocol import JobId
from taskq.cli import app
from taskq.client import TaskQ
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    RedriveBatchResult,
    RedriveOutcome,
)
from taskq.exceptions import SchemaNotMigratedError
from taskq.settings import TaskQSettings
from taskq.testing.assertions import plain_cli_output
from taskq.worker._leader_shared import prune_terminal_jobs

from ._dlq_fixtures import (
    DEFAULT_ACTOR,
    elapse_schedule_to_close,
    enqueue_and_claim,
    ensure_worker,
    fail_running_job,
    failed_job,
    fresh_worker_id,
    stamp_terminal_status,
)

if TYPE_CHECKING:
    from taskq.backend.postgres import PostgresBackend
    from taskq.testing.fixtures import JobsApp, ModulePgSchema
else:
    JobsApp = object
    ModulePgSchema = object

runner = CliRunner()


@pytest.fixture(autouse=True)
def _machine_readable_stdout() -> Iterator[None]:
    """Keep the CLI's stdout a single document whatever the process logs.

    The ``--json`` assertions below read stdout as exactly one JSON
    document. A process-global structlog chain that renders to stdout —
    structlog's own default, which other suites in this process install and
    tear down — would interleave its lines with that document. TaskQ's own
    ``setup_logging`` writes to stderr, so this is test isolation for a
    global another module owns, not a production workaround.
    """
    with structlog.testing.capture_logs():
        yield


# ── harness ────────────────────────────────────────────────────────────


@pytest.fixture
def no_io(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the command if it reads settings or opens a client.

    A boundary rejection that happens after the first round trip has
    already cost a pool and a lock, and on a mutating command may have
    applied part of the request; one that happens after the settings load
    is worse than it looks, because a broken ``TASKQ_*`` environment would
    then mask the operator's actual mistake. These tests pin that the
    rejection comes first.
    """

    class _Refuse:
        async def __aenter__(self) -> None:
            raise AssertionError("the command opened a client before rejecting its input")

        async def __aexit__(self, *_exc: object) -> None:
            return None

    def _load() -> NoReturn:
        raise AssertionError("the command read settings before rejecting its input")

    monkeypatch.setattr("taskq._cli_dlq.cli_client", lambda _settings, **_kw: _Refuse())
    monkeypatch.setattr("taskq._cli_dlq.TaskQSettings.load", _load)


def _usage_error(result: Result, *fragments: str) -> None:
    """A usage error: exit 1, clean exit, stderr naming each fragment."""
    assert result.exit_code == 1, f"stdout: {result.stdout!r} stderr: {result.stderr!r}"
    assert isinstance(result.exception, SystemExit), (
        f"a boundary rejection must not surface as a traceback: {result.exception!r}"
    )
    stderr = plain_cli_output(result.stderr)
    for fragment in fragments:
        assert fragment in stderr, f"{fragment!r} missing from stderr: {stderr!r}"


def _point_at(monkeypatch: pytest.MonkeyPatch, schema: ModulePgSchema) -> None:
    """Point the CLI at this module's migrated schema (its real settings path)."""
    monkeypatch.setenv("TASKQ_PG_DSN", schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema.schema_name)


async def _run(*args: str) -> Result:
    """Invoke the real CLI app off this test's event loop.

    Each command calls ``asyncio.run``, which a running loop forbids; the
    thread hop gives the invocation the fresh event loop a real ``taskq``
    process has, so the client lifecycle under test is the real one.
    """
    return await asyncio.to_thread(runner.invoke, app, ["dlq", *args])


def _document(result: Result) -> dict[str, Any]:
    """The one JSON document a ``--json`` command printed."""
    assert result.exit_code in (0, 1), f"stdout: {result.stdout!r} stderr: {result.stderr!r}"
    parsed = json.loads(result.stdout)
    assert isinstance(parsed, dict)
    return parsed


async def _execute_ddl(pg_dsn: str, statement: str) -> None:
    """Run one DDL statement on the module's database (create/drop a schema)."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(statement)
    finally:
        await conn.close()


async def _entry_for_source(backend: PostgresBackend, source_job_id: JobId) -> DeadLetterEntry:
    """The open episode the capture trigger recorded for *source_job_id*."""
    page = await backend.list_dead_letters(DeadLetterFilter(source_job_id=source_job_id), limit=10)
    (entry,) = page.entries
    return entry


async def _failed_episode(
    backend: PostgresBackend,
    worker_id: UUID,
    *,
    actor: str = DEFAULT_ACTOR,
    error_class: str = "ValueError",
    error_message: str = "boom",
    metadata: dict[str, object] | None = None,
) -> tuple[JobId, DeadLetterEntry]:
    """A failed source job and the open episode it captured."""
    source_job_id = await failed_job(
        backend,
        worker_id,
        actor=actor,
        error_class=error_class,
        error_message=error_message,
        metadata=metadata,
    )
    return source_job_id, await _entry_for_source(backend, source_job_id)


async def _workflow_node_episode(
    backend: PostgresBackend,
    module_pg_schema: ModulePgSchema,
    worker_id: UUID,
    *,
    step_key: str = "ship",
) -> DeadLetterEntry:
    """A failed workflow node's episode, carrying the run and step."""
    flow_id = str(new_uuid())
    source_job_id = await enqueue_and_claim(
        backend, worker_id, metadata={"flow_id": flow_id}, fairness_key=flow_id
    )
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await stamp_terminal_status(
            conn, module_pg_schema.schema_name, source_job_id, step_key=step_key
        )
    finally:
        await conn.close()
    return await _entry_for_source(backend, source_job_id)


async def _move_source_to_archive(module_pg_schema: ModulePgSchema) -> None:
    """Archive the terminal source jobs, as the retention sweep eventually does."""
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await prune_terminal_jobs(
            conn,
            retention_per_status={"failed": timedelta(0)},
            archive_retention=timedelta(days=30),
            schema=module_pg_schema.schema_name,
        )
    finally:
        await conn.close()


async def _purge_source_everywhere(module_pg_schema: ModulePgSchema, source_job_id: JobId) -> None:
    """Archive then delete the source, leaving the episode with no source at all."""
    await _move_source_to_archive(module_pg_schema)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'DELETE FROM "{module_pg_schema.schema_name}".jobs_archive WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier; the id is a $1 bind.
            source_job_id,
        )
    finally:
        await conn.close()


# ── the boundary: rejected before any I/O ──────────────────────────────


@pytest.mark.parametrize("flag_value", ["nope", "Poison", ""])
def test_list_rejects_an_unknown_reason(no_io: None, flag_value: str) -> None:
    result = runner.invoke(app, ["dlq", "list", "--reason", flag_value])

    _usage_error(result, "--reason", "expected one of")


def test_list_rejects_an_unknown_owner_kind(no_io: None) -> None:
    result = runner.invoke(app, ["dlq", "list", "--owner-kind", "robot"])

    _usage_error(result, "--owner-kind", "vanilla", "workflow_node")


@pytest.mark.parametrize(
    "cursor",
    [
        "junk",
        "2026-01-01T00:00:00+00:00",
        "2026-01-01T00:00:00|018f2f70-0000-7000-8000-000000000000",
        "|not-a-uuid",
    ],
)
def test_list_rejects_a_malformed_cursor(no_io: None, cursor: str) -> None:
    result = runner.invoke(app, ["dlq", "list", "--cursor", cursor])

    _usage_error(result, "invalid --cursor")


@pytest.mark.parametrize("limit", ["0", "-1", "1001"])
def test_list_rejects_a_limit_outside_its_bound(no_io: None, limit: str) -> None:
    result = runner.invoke(app, ["dlq", "list", "--limit", limit])

    _usage_error(result, "--limit", "between 1 and 1000")


@pytest.mark.parametrize(
    "command",
    [
        ["redrive", "--all"],
        ["discard", "--all", "--reason-text", "obsolete"],
    ],
)
def test_bulk_commands_reject_a_limit_outside_its_bound(no_io: None, command: list[str]) -> None:
    """The bulk bound is the same bound as the page bound, on every command."""
    _usage_error(
        runner.invoke(app, ["dlq", *command, "--limit", "1001"]), "--limit", "between 1 and 1000"
    )


def test_show_rejects_a_malformed_id(no_io: None) -> None:
    result = runner.invoke(app, ["dlq", "show", "not-a-uuid"])

    _usage_error(result, "expected a UUID")


def test_redrive_requires_an_explicit_target(no_io: None) -> None:
    """No id, no filter, no --all: a bare redrive would target the open set by
    accident, so it is refused instead."""
    result = runner.invoke(app, ["dlq", "redrive"])

    _usage_error(result, "redrive needs a target", "--all")


def test_redrive_rejects_a_bulk_bound_without_a_bulk_target(no_io: None) -> None:
    result = runner.invoke(app, ["dlq", "redrive", "--limit", "5"])

    _usage_error(result, "redrive needs a target")


@pytest.mark.parametrize(
    "flags",
    [
        ["--actor", "ops"],
        ["--queue", "default"],
        ["--error-class", "ValueError"],
        ["--reason", "poison"],
        ["--owner-kind", "vanilla"],
        ["--all"],
        ["--limit", "5"],
        ["--dry-run"],
    ],
)
def test_redrive_rejects_one_id_mixed_with_bulk_flags(no_io: None, flags: list[str]) -> None:
    """One id and a bulk flag are two different requests in one command line."""
    result = runner.invoke(app, ["dlq", "redrive", str(new_uuid()), *flags])

    _usage_error(result, "target a bulk redrive")


@pytest.mark.parametrize("attempts", ["0", "-3"])
def test_redrive_rejects_an_unenqueuable_max_attempts(no_io: None, attempts: str) -> None:
    result = runner.invoke(app, ["dlq", "redrive", "--all", "--max-attempts", attempts])

    _usage_error(result, "max_attempts")


@pytest.mark.parametrize("budget", ["2parsecs", "999999999999999w"])
def test_redrive_rejects_an_unparseable_time_budget(no_io: None, budget: str) -> None:
    result = runner.invoke(app, ["dlq", "redrive", "--all", "--time-budget", budget])

    _usage_error(result, "--time-budget", budget)


def test_redrive_rejects_a_malformed_request_id(no_io: None) -> None:
    result = runner.invoke(app, ["dlq", "redrive", "--all", "--request-id", "not-a-uuid"])

    _usage_error(result, "--request-id", "expected a UUID")


@pytest.mark.parametrize("reason_text", [None, "", "   "])
def test_discard_requires_a_reason(no_io: None, reason_text: str | None) -> None:
    args = ["dlq", "discard", "--all"]
    if reason_text is not None:
        args += ["--reason-text", reason_text]

    _usage_error(runner.invoke(app, args), "discard requires --reason-text")


def test_discard_requires_an_explicit_target(no_io: None) -> None:
    result = runner.invoke(app, ["dlq", "discard", "--reason-text", "obsolete"])

    _usage_error(result, "discard needs a target")


@pytest.mark.parametrize(
    "flags",
    [
        ["--actor", "ops"],
        ["--queue", "default"],
        ["--error-class", "ValueError"],
        ["--reason", "poison"],
        ["--owner-kind", "vanilla"],
        ["--all"],
        ["--limit", "5"],
    ],
)
def test_discard_rejects_ids_mixed_with_bulk_flags(no_io: None, flags: list[str]) -> None:
    result = runner.invoke(
        app, ["dlq", "discard", str(new_uuid()), "--reason-text", "obsolete", *flags]
    )

    _usage_error(result, "target a bulk discard")


def test_discard_rejects_a_malformed_id(no_io: None) -> None:
    result = runner.invoke(app, ["dlq", "discard", "not-a-uuid", "--reason-text", "obsolete"])

    _usage_error(result, "expected a UUID")


# ── list ───────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("via_flag", "provider_ref"),
    [
        pytest.param(True, "myapp.auth:provider", id="explicit-flag"),
        pytest.param(False, "myapp.auth:env_provider", id="environment-setting"),
        pytest.param(True, "myapp.auth:provider$1", id="shell-quoted-flag"),
    ],
)
def test_next_page_hint_preserves_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch, via_flag: bool, provider_ref: str
) -> None:
    """The suggested follow-up keeps the auth selected for the first page."""

    class _Client:
        async def list_dead_letters(
            self, _filters: DeadLetterFilter, *, limit: int, cursor: str | None
        ) -> DeadLetterPage:
            assert limit == 50
            assert cursor is None
            entry = DeadLetterEntry(
                dead_letter_id=new_uuid(),
                source_job_id=JobId(new_uuid()),
                source_attempt=1,
                source_finished_at=None,
                actor="actor",
                queue="default",
                error_class=None,
                original_status="failed",
                dlq_reason="retries_exceeded",
                owner_kind="vanilla",
                flow_id=None,
                step_key=None,
                has_batch_id=False,
                entered_at=datetime.now(UTC),
                state="open",
            )
            return DeadLetterPage(entries=[entry], next_cursor="next-cursor")

    @contextlib.asynccontextmanager
    async def _fake_client(_settings: TaskQSettings, **_kwargs: object) -> AsyncGenerator[_Client]:
        yield _Client()

    monkeypatch.setattr("taskq._cli_dlq.cli_client", _fake_client)
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    extra_args: list[str] = []
    if via_flag:
        extra_args = ["--pg-credential-provider", provider_ref]
    else:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", provider_ref)

    result = runner.invoke(app, ["dlq", "list", *extra_args])

    assert result.exit_code == 0, result.stderr
    assert (
        "next page: taskq dlq list --pg-credential-provider "
        f"{shlex.quote(provider_ref)} --limit 50 --cursor next-cursor"
    ) in plain_cli_output(result.stdout)


@pytest.mark.parametrize(
    ("via_flag", "provider_ref"),
    [
        pytest.param(True, "myapp.auth:provider", id="explicit-flag"),
        pytest.param(False, "myapp.auth:env_provider", id="environment-setting"),
        pytest.param(True, "myapp.auth:provider$1", id="shell-quoted-flag"),
    ],
)
def test_redrive_single_workflow_remedy_preserves_credential_provider(
    monkeypatch: pytest.MonkeyPatch,
    via_flag: bool,
    provider_ref: str,
) -> None:
    """A single-entry workflow refusal repeats the active provider in text
    remedies (shell-quoted), while keeping JSON ``retry_command`` CLI-agnostic."""
    dead_letter_id = new_uuid()
    flow_id = "flow-alpha"
    outcome = RedriveOutcome(
        dead_letter_id=dead_letter_id,
        status="skipped_workflow_owned",
        flow_id=flow_id,
        step_key="ship",
    )

    class _Client:
        async def redrive_dead_letter(self, *_args: object, **_kwargs: object) -> RedriveOutcome:
            return outcome

    @contextlib.asynccontextmanager
    async def _fake_client(_settings: TaskQSettings, **_kwargs: object) -> AsyncGenerator[_Client]:
        yield _Client()

    monkeypatch.setattr("taskq._cli_dlq.cli_client", _fake_client)
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    extra_args: list[str] = []
    if via_flag:
        extra_args = ["--pg-credential-provider", provider_ref]
    else:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", provider_ref)

    result = runner.invoke(app, ["dlq", "redrive", str(dead_letter_id), *extra_args])

    assert result.exit_code == 1
    expected = (
        f"taskq flows retry {flow_id} ship --pg-credential-provider {shlex.quote(provider_ref)}"
    )
    assert expected in plain_cli_output(result.stdout)
    assert expected in plain_cli_output(result.stderr)

    as_json = runner.invoke(app, ["dlq", "redrive", str(dead_letter_id), "--json", *extra_args])
    assert as_json.exit_code == 1
    (row,) = _document(as_json)["outcomes"]
    assert row["retry_command"] == f"taskq flows retry {flow_id} ship"


@pytest.mark.parametrize(
    ("via_flag", "provider_ref"),
    [
        pytest.param(True, "myapp.auth:provider", id="explicit-flag"),
        pytest.param(False, "myapp.auth:env_provider", id="environment-setting"),
    ],
)
def test_redrive_bulk_workflow_remedy_preserves_credential_provider(
    monkeypatch: pytest.MonkeyPatch,
    via_flag: bool,
    provider_ref: str,
) -> None:
    """A bulk redrive refusal carries the active provider in both its per-row
    line and its stderr remedy summary."""
    outcome = RedriveOutcome(
        dead_letter_id=new_uuid(),
        status="skipped_workflow_owned",
        flow_id="flow-beta",
        step_key="charge card",
    )

    class _Client:
        async def redrive_dead_letters(
            self, *_args: object, **_kwargs: object
        ) -> RedriveBatchResult:
            return RedriveBatchResult(outcomes=(outcome,), dry_run=False)

    @contextlib.asynccontextmanager
    async def _fake_client(_settings: TaskQSettings, **_kwargs: object) -> AsyncGenerator[_Client]:
        yield _Client()

    monkeypatch.setattr("taskq._cli_dlq.cli_client", _fake_client)
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    extra_args: list[str] = []
    if via_flag:
        extra_args = ["--pg-credential-provider", provider_ref]
    else:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", provider_ref)

    result = runner.invoke(app, ["dlq", "redrive", "--all", *extra_args])

    assert result.exit_code == 1
    expected = (
        f"taskq flows retry flow-beta 'charge card' "
        f"--pg-credential-provider {shlex.quote(provider_ref)}"
    )
    assert expected in plain_cli_output(result.stdout)
    assert expected in plain_cli_output(result.stderr)


def test_show_workflow_retry_hint_preserves_credential_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``dlq show``'s workflow-retry hint keeps the provider this command
    resolved with, so the copy-pasted retry authenticates the same way."""
    dead_letter_id = new_uuid()
    flow_id = "flow-gamma"
    entry = DeadLetterEntry(
        dead_letter_id=dead_letter_id,
        source_job_id=JobId(new_uuid()),
        source_attempt=1,
        source_finished_at=None,
        actor="actor",
        queue="default",
        error_class=None,
        original_status="failed",
        dlq_reason="retries_exceeded",
        owner_kind="workflow_node",
        flow_id=flow_id,
        step_key="ship",
        has_batch_id=False,
        entered_at=datetime.now(UTC),
        state="open",
    )

    class _Client:
        async def get_dead_letter(self, _dead_letter_id: UUID) -> DeadLetterEntry:
            return entry

        async def get_row(self, _job_id: JobId) -> None:
            return None

    @contextlib.asynccontextmanager
    async def _fake_client(_settings: TaskQSettings, **_kwargs: object) -> AsyncGenerator[_Client]:
        yield _Client()

    monkeypatch.setattr("taskq._cli_dlq.cli_client", _fake_client)
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)

    result = runner.invoke(
        app,
        ["dlq", "show", str(dead_letter_id), "--pg-credential-provider", "myapp.auth:provider"],
    )

    assert result.exit_code == 0, result.stderr
    assert (
        f"workflow_retry: taskq flows retry {flow_id} ship "
        "--pg-credential-provider myapp.auth:provider"
    ) in plain_cli_output(result.stdout)

    unflagged = runner.invoke(app, ["dlq", "show", str(dead_letter_id)])
    assert unflagged.exit_code == 0, unflagged.stderr
    # No provider selected: the hint must not grow a flag naming none.
    assert (f"workflow_retry: taskq flows retry {flow_id} ship request_id:") in plain_cli_output(
        unflagged.stdout
    )


@pytest.mark.integration
async def test_list_paginates_with_the_cursor_and_reports_the_next_page(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page is a keyset slice: the second page continues where the first
    stopped, and the printed hint carries the filters that produced it."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    entries = [(await _failed_episode(backend, worker_id))[1] for _ in range(3)]
    _point_at(monkeypatch, module_pg_schema)

    first = _document(await _run("list", "--limit", "2", "--json"))
    assert [row["dead_letter_id"] for row in first["entries"]] == [
        str(entries[2].dead_letter_id),
        str(entries[1].dead_letter_id),
    ]
    assert first["next_cursor"] is not None

    second = _document(
        await _run("list", "--limit", "2", "--cursor", str(first["next_cursor"]), "--json")
    )
    assert [row["dead_letter_id"] for row in second["entries"]] == [str(entries[0].dead_letter_id)]
    assert second["next_cursor"] is None

    # The printed hint must repeat the page's filters: a cursor is only
    # meaningful against the filter set that produced it.
    text = await _run("list", "--actor", "test_actor", "--limit", "2")
    assert text.exit_code == 0, text.stderr
    output = plain_cli_output(text.stdout)
    assert (
        f"next page: taskq dlq list --actor test_actor --limit 2 --cursor '{first['next_cursor']}'"
    ) in output


@pytest.mark.integration
async def test_list_filters_by_each_supported_flag(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every filter flag narrows the page to exactly the matching episode."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    poison = (await _failed_episode(backend, worker_id, error_class="PayloadValidationError"))[1]
    _, batch = await _failed_episode(
        backend, worker_id, actor="actor_b", metadata={"batch_id": str(new_uuid())}
    )
    node = await _workflow_node_episode(backend, module_pg_schema, worker_id)
    _point_at(monkeypatch, module_pg_schema)

    async def ids(*filters: str) -> list[str]:
        document = _document(await _run("list", "--json", *filters))
        return [row["dead_letter_id"] for row in document["entries"]]

    assert await ids("--actor", "test_actor") == [
        str(entry.dead_letter_id) for entry in (node, poison)
    ]
    assert await ids("--actor", "actor_b") == [str(batch.dead_letter_id)]
    assert await ids("--queue", "default", "--error-class", "PayloadValidationError") == [
        str(poison.dead_letter_id)
    ]
    assert await ids("--reason", "poison") == [str(poison.dead_letter_id)]
    assert await ids("--owner-kind", "workflow_node") == [str(node.dead_letter_id)]
    assert await ids("--actor", "nobody") == []


@pytest.mark.integration
async def test_list_with_no_matching_episode_says_so(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert (await clean_jobs_app.backend.list_dead_letters(DeadLetterFilter())).entries == []
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("list")

    assert result.exit_code == 0, result.stderr
    assert "no open dead letters match" in plain_cli_output(result.stdout)


# ── show ───────────────────────────────────────────────────────────────


@pytest.mark.integration
async def test_show_renders_an_open_episode_with_its_source(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_job_id, entry = await _failed_episode(backend, worker_id, error_class="ValueError")
    _point_at(monkeypatch, module_pg_schema)

    document = _document(await _run("show", str(entry.dead_letter_id), "--json"))
    assert document["entry"]["state"] == "open"
    assert document["entry"]["source_job_id"] == str(source_job_id)
    assert document["source"]["job_id"] == str(source_job_id)
    assert document["source"]["archived"] is False
    assert document["source"]["error_class"] == "ValueError"

    text = await _run("show", str(entry.dead_letter_id))
    output = plain_cli_output(text.stdout)
    assert text.exit_code == 0, text.stderr
    assert f"dead_letter_id: {entry.dead_letter_id}" in output
    assert "state: open" in output
    assert "source: jobs" in output


@pytest.mark.integration
async def test_show_renders_a_closed_episode_naming_the_clone(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A redriven episode stays inspectable: that is how an operator finds
    the job the redrive created."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)
    _point_at(monkeypatch, module_pg_schema)

    redrive = await _run("redrive", str(entry.dead_letter_id), "--json")
    assert redrive.exit_code == 0, redrive.stderr
    clone_id = _document(redrive)["outcomes"][0]["redriven_job_id"]
    assert clone_id is not None

    document = _document(await _run("show", str(entry.dead_letter_id), "--json"))
    assert document["entry"]["state"] == "redriven"
    assert document["entry"]["redriven_job_id"] == clone_id
    assert document["entry"]["closed_by"].startswith("cli:")

    text = plain_cli_output((await _run("show", str(entry.dead_letter_id))).stdout)
    assert "state: redriven" in text
    assert f"redriven_job_id: {clone_id}" in text


@pytest.mark.integration
async def test_show_reads_a_source_the_retention_sweep_archived(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The archived tier is still a readable source: the episode stays
    diagnosable after the hot row is pruned."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)
    await _move_source_to_archive(module_pg_schema)
    _point_at(monkeypatch, module_pg_schema)

    document = _document(await _run("show", str(entry.dead_letter_id), "--json"))
    assert document["source"]["archived"] is True
    assert document["source"]["status"] == "failed"

    text = plain_cli_output((await _run("show", str(entry.dead_letter_id))).stdout)
    assert "source: jobs_archive (archived)" in text


@pytest.mark.integration
async def test_show_surfaces_source_unavailable_when_both_tiers_are_purged(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A purged source is named as unavailable, never rendered as an empty job."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_job_id, entry = await _failed_episode(backend, worker_id)
    await _purge_source_everywhere(module_pg_schema, source_job_id)
    _point_at(monkeypatch, module_pg_schema)

    document = _document(await _run("show", str(entry.dead_letter_id), "--json"))
    assert document["source"] is None
    assert document["entry"]["source_job_id"] == str(source_job_id)

    text = plain_cli_output((await _run("show", str(entry.dead_letter_id))).stdout)
    assert "source_unavailable" in text
    assert "jobs_archive" in text


@pytest.mark.integration
async def test_error_text_from_the_database_renders_as_one_printable_line(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Episode and source error text reaches the terminal through the shared
    ``bounded_line`` rule: multi-line, escape-carrying text collapses to one
    printable line, so neither ``show``'s key/value face nor ``list``'s
    one-row-per-entry face can be rewritten by a row's own content."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(
        backend,
        worker_id,
        error_class="ValueError\n\x1b[31mclass-red\x1b[0m",
        error_message="boom\nsecond line \x1b[31mred\x1b[0m",
    )
    _point_at(monkeypatch, module_pg_schema)

    shown = await _run("show", str(entry.dead_letter_id))

    assert shown.exit_code == 0, shown.stderr
    lines = shown.stdout.splitlines()
    assert [line for line in lines if line.startswith("error_class:")] == [
        "error_class: ValueError class-red"
    ]
    assert [line for line in lines if line.startswith("job_error_class:")] == [
        "job_error_class: ValueError class-red"
    ]
    assert [line for line in lines if line.startswith("job_error_message:")] == [
        "job_error_message: boom second line red"
    ]

    listed = await _run("list")

    assert listed.exit_code == 0, listed.stderr
    (row,) = listed.stdout.splitlines()
    assert str(entry.dead_letter_id) in row
    assert "ValueError class-red" in row
    assert "\x1b" not in listed.stdout


@pytest.mark.integration
async def test_show_of_an_unknown_episode_exits_nonzero(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An id the DLQ never issued is a clean not-found, not an empty episode."""
    _ = clean_jobs_app  # truncates the module schema; nothing is seeded for this test
    _point_at(monkeypatch, module_pg_schema)
    unknown = new_uuid()

    result = await _run("show", str(unknown))

    _usage_error(result, str(unknown), "no dead letter")


# ── redrive ────────────────────────────────────────────────────────────


@pytest.mark.integration
async def test_redrive_clones_the_source_with_the_requested_budget(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The single redrive applies --max-attempts / --time-budget to the clone,
    records --request-id, and replays to the same answer."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)
    _point_at(monkeypatch, module_pg_schema)
    request_id = new_uuid()

    result = await _run(
        "redrive",
        str(entry.dead_letter_id),
        "--max-attempts",
        "7",
        "--time-budget",
        "5m",
        "--request-id",
        str(request_id),
        "--json",
    )

    assert result.exit_code == 0, result.stderr
    (outcome,) = _document(result)["outcomes"]
    assert outcome["status"] == "redriven"
    clone = await backend.get(JobId(UUID(outcome["redriven_job_id"])))
    assert clone is not None
    assert clone.max_attempts == 7
    assert clone.schedule_to_close is not None
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None
    assert closed.state == "redriven"
    assert closed.request_id == request_id

    replay = await _run(
        "redrive", str(entry.dead_letter_id), "--request-id", str(request_id), "--json"
    )

    assert replay.exit_code == 0, replay.stderr
    (replayed,) = _document(replay)["outcomes"]
    assert replayed["status"] == "already_redriven"
    assert replayed["redriven_job_id"] == outcome["redriven_job_id"]


@pytest.mark.integration
async def test_redrive_of_a_workflow_node_names_the_workflow_retry_command(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A workflow node is retried by the workflow engine, so the refusal must
    hand the operator that exact command — in text and in JSON — and fail."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    node = await _workflow_node_episode(backend, module_pg_schema, worker_id)
    _point_at(monkeypatch, module_pg_schema)
    flow_id = node.flow_id
    assert flow_id is not None

    text = await _run("redrive", str(node.dead_letter_id))

    assert text.exit_code == 1, text.stdout
    command = f"taskq flows retry {flow_id} ship"
    assert command in plain_cli_output(text.stdout), text.stdout
    assert command in plain_cli_output(text.stderr), text.stderr
    assert "skipped_workflow_owned" in plain_cli_output(text.stderr)
    still_open = await backend.get_dead_letter(node.dead_letter_id)
    assert still_open is not None
    assert still_open.state == "open"

    document = _document(await _run("redrive", str(node.dead_letter_id), "--json"))
    (outcome,) = document["outcomes"]
    assert outcome["status"] == "skipped_workflow_owned"
    assert outcome["flow_id"] == flow_id
    assert outcome["step_key"] == "ship"
    assert outcome["retry_command"] == command


@pytest.mark.integration
async def test_workflow_retry_command_shell_quotes_a_step_key_with_spaces(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The remedy must copy/paste as one command even for a spaced node key."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    step_key = "charge card"
    node = await _workflow_node_episode(backend, module_pg_schema, worker_id, step_key=step_key)
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("redrive", str(node.dead_letter_id), "--json")

    assert result.exit_code == 1
    (outcome,) = _document(result)["outcomes"]
    assert outcome["step_key"] == step_key
    assert shlex.split(outcome["retry_command"]) == [
        "taskq",
        "flows",
        "retry",
        node.flow_id,
        step_key,
    ]


@pytest.mark.integration
async def test_redrive_reports_a_missing_and_a_closed_episode(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Neither "no such episode" nor "already closed" may read as success."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)
    _point_at(monkeypatch, module_pg_schema)
    unknown = new_uuid()

    missing = await _run("redrive", str(unknown))
    assert missing.exit_code == 1
    assert "not_found" in plain_cli_output(missing.stderr)

    assert (
        await _run("discard", str(entry.dead_letter_id), "--reason-text", "obsolete")
    ).exit_code == 0
    closed = await _run("redrive", str(entry.dead_letter_id))

    assert closed.exit_code == 1
    assert "not_open" in plain_cli_output(closed.stderr)


@pytest.mark.integration
async def test_redrive_source_unavailable_fails_closed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source purged from both tiers is never cloned from an empty row: the
    episode stays open and the command fails, naming the condition."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_job_id, entry = await _failed_episode(backend, worker_id)
    await _purge_source_everywhere(module_pg_schema, source_job_id)
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("redrive", str(entry.dead_letter_id))

    assert result.exit_code == 1
    assert "source_unavailable" in plain_cli_output(result.stderr)
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None
    assert still_open.state == "open"


@pytest.mark.integration
async def test_redrive_of_a_singleton_with_an_active_job_fails_closed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An active singleton blocks the clone and leaves its episode open."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id, metadata={"singleton": True})
    await enqueue_and_claim(backend, worker_id, metadata={"singleton": True})
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("redrive", str(entry.dead_letter_id), "--json")

    assert result.exit_code == 1
    (outcome,) = _document(result)["outcomes"]
    assert outcome["status"] == "skipped_singleton_active"
    assert "skipped_singleton_active" in plain_cli_output(result.stderr)
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None
    assert still_open.state == "open"


@pytest.mark.integration
async def test_redrive_of_an_elapsed_deadline_needs_an_explicit_budget(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An indefinite-retry row whose deadline elapsed is refused until the
    operator supplies a new budget, and --time-budget is what unblocks it."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    source_job_id = await enqueue_and_claim(backend, worker_id, retry_kind="indefinite")
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await elapse_schedule_to_close(conn, module_pg_schema.schema_name, source_job_id)
    finally:
        await conn.close()
    await fail_running_job(backend, source_job_id, worker_id)
    entry = await _entry_for_source(backend, source_job_id)
    _point_at(monkeypatch, module_pg_schema)

    refused = await _run("redrive", str(entry.dead_letter_id))

    assert refused.exit_code == 1
    assert "skipped_deadline_required" in plain_cli_output(refused.stderr)

    budgeted = await _run("redrive", str(entry.dead_letter_id), "--time-budget", "5m", "--json")

    assert budgeted.exit_code == 0, budgeted.stderr
    assert _document(budgeted)["outcomes"][0]["status"] == "redriven"


@pytest.mark.integration
async def test_bulk_redrive_dry_run_previews_and_writes_nothing(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    entries = [(await _failed_episode(backend, worker_id))[1] for _ in range(2)]
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("redrive", "--all", "--dry-run", "--json")

    assert result.exit_code == 0, result.stderr
    document = _document(result)
    assert document["dry_run"] is True
    assert [outcome["status"] for outcome in document["outcomes"]] == [
        "would_redrive",
        "would_redrive",
    ]
    for entry in entries:
        still_open = await backend.get_dead_letter(entry.dead_letter_id)
        assert still_open is not None
        assert still_open.state == "open"


@pytest.mark.integration
async def test_bulk_redrive_dry_run_exits_nonzero_when_any_entry_is_refused(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A preview must not report success when the same run would hit a refusal."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, refused = await _failed_episode(backend, worker_id, metadata={"batch_id": str(new_uuid())})
    _, redrivable = await _failed_episode(backend, worker_id)
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("redrive", "--all", "--dry-run", "--json")

    assert result.exit_code == 1
    assert {outcome["status"] for outcome in _document(result)["outcomes"]} == {
        "would_redrive",
        "skipped_batch_member",
    }
    for entry in (refused, redrivable):
        still_open = await backend.get_dead_letter(entry.dead_letter_id)
        assert still_open is not None and still_open.state == "open"


@pytest.mark.integration
async def test_bulk_redrive_exits_nonzero_when_any_entry_is_refused(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A partially refused bulk run is a failed run: the clone it did make is
    reported, the refusal is named on stderr, and the exit code is non-zero."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    await _failed_episode(backend, worker_id, metadata={"batch_id": str(new_uuid())})
    _, ordinary = await _failed_episode(backend, worker_id)
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("redrive", "--all", "--json")

    assert result.exit_code == 1, result.stdout
    statuses = {outcome["status"] for outcome in _document(result)["outcomes"]}
    assert "skipped_batch_member" in statuses
    assert "redriven" in statuses
    stderr = plain_cli_output(result.stderr)
    assert "skipped_batch_member 1" in stderr
    assert "1 of 2 examined" in stderr
    redriven = await backend.get_dead_letter(ordinary.dead_letter_id)
    assert redriven is not None
    assert redriven.state == "redriven"

    text = await _run("redrive", "--all", "--limit", "1")
    assert text.exit_code == 1, text.stdout
    assert "examined: 1 redriven: 0 refused: 1" in plain_cli_output(text.stdout)


@pytest.mark.integration
async def test_bulk_redrive_filters_narrow_the_target_set(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    poison = (await _failed_episode(backend, worker_id, error_class="PayloadValidationError"))[1]
    other = (await _failed_episode(backend, worker_id, error_class="TypeError"))[1]
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("redrive", "--error-class", "PayloadValidationError", "--json")

    assert result.exit_code == 0, result.stderr
    (outcome,) = _document(result)["outcomes"]
    assert outcome["dead_letter_id"] == str(poison.dead_letter_id)
    assert outcome["status"] == "redriven"
    untouched = await backend.get_dead_letter(other.dead_letter_id)
    assert untouched is not None
    assert untouched.state == "open"


# ── discard ────────────────────────────────────────────────────────────


@pytest.mark.integration
async def test_discard_by_id_records_the_operator_reason(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each named id is closed with the trimmed operator reason recorded."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    first = (await _failed_episode(backend, worker_id))[1]
    second = (await _failed_episode(backend, worker_id, error_class="TypeError"))[1]
    _point_at(monkeypatch, module_pg_schema)

    result = await _run(
        "discard",
        str(first.dead_letter_id),
        str(second.dead_letter_id),
        "--reason-text",
        "  obsolete work  ",
        "--json",
    )

    assert result.exit_code == 0, result.stderr
    document = _document(result)
    assert document["dry_run"] is False
    assert set(document["dead_letter_ids"]) == {
        str(first.dead_letter_id),
        str(second.dead_letter_id),
    }
    for entry in (first, second):
        closed = await backend.get_dead_letter(entry.dead_letter_id)
        assert closed is not None
        assert closed.state == "discarded"
        assert closed.close_reason == "obsolete work"
        assert closed.closed_by is not None
        assert closed.closed_by.startswith("cli:")


@pytest.mark.integration
async def test_discard_by_ids_reports_a_partial_result_as_a_failure(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing named id fails the command without hiding the id it did close."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)
    missing = new_uuid()
    _point_at(monkeypatch, module_pg_schema)

    result = await _run(
        "discard",
        str(entry.dead_letter_id),
        str(missing),
        "--reason-text",
        "obsolete",
        "--json",
    )

    assert result.exit_code == 1
    assert _document(result) == {
        "dry_run": False,
        "dead_letter_ids": [str(entry.dead_letter_id)],
    }
    stderr = plain_cli_output(result.stderr)
    assert "not discarded" in stderr
    assert str(missing) in stderr
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None
    assert closed.state == "discarded"


@pytest.mark.integration
async def test_discard_by_ids_processes_more_than_the_backend_default_limit(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every explicit id is targeted, including ids beyond the backend's default 100."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    entries = [(await _failed_episode(backend, worker_id))[1] for _ in range(101)]
    _point_at(monkeypatch, module_pg_schema)

    result = await _run(
        "discard",
        *(str(entry.dead_letter_id) for entry in entries),
        "--reason-text",
        "obsolete",
        "--json",
    )

    assert result.exit_code == 0, result.stderr
    assert set(_document(result)["dead_letter_ids"]) == {
        str(entry.dead_letter_id) for entry in entries
    }
    assert (await backend.list_dead_letters(DeadLetterFilter())).entries == []


@pytest.mark.integration
async def test_show_bounds_a_discard_reason_from_the_command_line(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stored operator reason cannot add lines or terminal escapes to ``show``."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)
    _point_at(monkeypatch, module_pg_schema)
    discarded = await _run(
        "discard",
        str(entry.dead_letter_id),
        "--reason-text",
        "obsolete\n\x1b[31mred\x1b[0m",
    )
    assert discarded.exit_code == 0, discarded.stderr

    shown = await _run("show", str(entry.dead_letter_id))

    assert shown.exit_code == 0, shown.stderr
    assert [line for line in shown.stdout.splitlines() if line.startswith("close_reason:")] == [
        "close_reason: obsolete red"
    ]
    assert "\x1b" not in shown.stdout


@pytest.mark.integration
async def test_discard_by_filter_previews_with_dry_run_then_writes(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id, error_class="PayloadValidationError")
    _point_at(monkeypatch, module_pg_schema)

    preview = await _run(
        "discard", "--error-class", "PayloadValidationError", "--reason-text", "poison", "--dry-run"
    )
    assert preview.exit_code == 0, preview.stderr
    assert "nothing written" in plain_cli_output(preview.stdout)
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None
    assert still_open.state == "open"

    result = await _run(
        "discard", "--error-class", "PayloadValidationError", "--reason-text", "poison", "--json"
    )

    assert result.exit_code == 0, result.stderr
    assert _document(result)["dead_letter_ids"] == [str(entry.dead_letter_id)]
    discarded = await backend.get_dead_letter(entry.dead_letter_id)
    assert discarded is not None
    assert discarded.state == "discarded"


@pytest.mark.integration
async def test_discard_reports_an_id_that_could_not_be_discarded(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Naming an id twice, or an id that never existed, must not read as a
    clean discard: the missing target is named and the exit code is non-zero."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)
    _point_at(monkeypatch, module_pg_schema)
    assert (await _run("discard", str(entry.dead_letter_id), "--reason-text", "x")).exit_code == 0

    again = await _run("discard", str(entry.dead_letter_id), "--reason-text", "x")

    assert again.exit_code == 1
    stderr = plain_cli_output(again.stderr)
    assert "not discarded" in stderr
    assert str(entry.dead_letter_id) in stderr

    # The machine-readable form still answers: an empty result plus exit 1.
    as_json = await _run("discard", str(entry.dead_letter_id), "--reason-text", "x", "--json")
    assert as_json.exit_code == 1
    assert _document(as_json) == {"dry_run": False, "dead_letter_ids": []}


@pytest.mark.integration
async def test_discard_all_on_an_empty_queue_says_so(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert (await clean_jobs_app.backend.list_dead_letters(DeadLetterFilter())).entries == []
    _point_at(monkeypatch, module_pg_schema)

    result = await _run("discard", "--all", "--reason-text", "cleanup")

    assert result.exit_code == 0, result.stderr
    assert "no open dead letters match" in plain_cli_output(result.stdout)


# ── client lifetime ────────────────────────────────────────────────────


async def test_cli_client_closes_the_client_when_open_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client that acquired resources before failing to open is still closed."""

    class _OpenFails:
        def __init__(self, *, dsn: str, schema: str, pg_provider: object = None) -> None:
            del pg_provider
            self.closed = False
            clients.append(self)

        async def open(self) -> None:
            raise RuntimeError("open failed after acquiring a resource")

        async def close(self) -> None:
            self.closed = True

    clients: list[_OpenFails] = []
    settings = TaskQSettings.load_from_dict({"TASKQ_PG_DSN": "postgresql://u:p@localhost:1/taskq"})
    monkeypatch.setattr("taskq._cli_common.TaskQ", _OpenFails)

    with pytest.raises(RuntimeError, match="open failed"):
        async with cli_client(settings):
            pass

    (client,) = clients
    assert client.closed


@pytest.mark.integration
async def test_cli_client_closes_the_pool_after_the_command_block(
    settings: TaskQSettings,
) -> None:
    """The shared scope releases the pool on the way out: the client is closed,
    so a later call on it refuses instead of reusing a dead pool."""
    async with cli_client(settings) as tq:
        await tq.list_dead_letters()
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        await tq.list_dead_letters()


@pytest.mark.integration
async def test_cli_client_closes_the_pool_when_the_command_exits(
    settings: TaskQSettings,
) -> None:
    """A refusal exits through the same ``finally``: the ``typer.Exit`` that
    ends a blocked command must not strand the pool."""
    opened: list[TaskQ] = []
    with contextlib.suppress(typer.Exit):
        async with cli_client(settings) as tq:
            opened.append(tq)
            raise typer.Exit(code=1)
    (tq,) = opened
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        await tq.list_dead_letters()


@pytest.mark.integration
async def test_cli_client_closes_the_pool_when_the_backend_fails(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A backend error is the third exit: it must free the pool too.

    The trigger is the realistic one — a deployment that has not run the
    migration yet, so the first statement fails on a missing relation.
    """
    unmigrated = f"tq_unmigrated_{new_base62()}".lower()
    await _execute_ddl(pg_dsn, f'CREATE SCHEMA "{unmigrated}"')
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", unmigrated)
    settings = TaskQSettings.load()
    opened: list[TaskQ] = []
    try:
        with pytest.raises(SchemaNotMigratedError):
            async with cli_client(settings) as tq:
                opened.append(tq)
                await tq.list_dead_letters()
        (tq,) = opened
        with pytest.raises(RuntimeError, match=r"tq\.open"):
            await tq.list_dead_letters()
    finally:
        await _execute_ddl(pg_dsn, f'DROP SCHEMA IF EXISTS "{unmigrated}" CASCADE')


# ── Split-DSN resolution on pooled CLI client surface ──────────────────


@pytest.mark.integration
@pytest.mark.parametrize(
    ("direct_mode", "pooled_mode"),
    [
        ("unreachable", "real"),
        ("unset", "real"),
        ("real", "unset"),
    ],
    ids=["split_dials_pooled", "pooled_only", "direct_only_fallback"],
)
async def test_dlq_list_uses_resolved_pooled_dsn_across_split_topologies(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    direct_mode: str,
    pooled_mode: str,
) -> None:
    """``taskq dlq list`` dials TASKQ_PG_DSN_POOLED when split (never the unreachable direct
    port or localhost default), works in pooled-only pods, and falls back to DIRECT when
    only TASKQ_PG_DSN_DIRECT is configured."""
    backend = clean_jobs_app.backend
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    _, entry = await _failed_episode(backend, worker_id)

    unreachable = "postgresql://taskq:taskq@127.0.0.1:1/unreachable"
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", module_pg_schema.schema_name)

    if direct_mode == "real":
        monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", module_pg_schema.pg_dsn)
    elif direct_mode == "unreachable":
        monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", unreachable)

    if pooled_mode == "real":
        monkeypatch.setenv("TASKQ_PG_DSN_POOLED", module_pg_schema.pg_dsn)

    result = await _run("list", "--json")

    assert result.exit_code == 0, f"stdout: {result.stdout!r}\nstderr: {result.stderr!r}"
    entries = _document(result)["entries"]
    assert [item["dead_letter_id"] for item in entries] == [str(entry.dead_letter_id)]
