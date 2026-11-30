# ruff: noqa: S608  # Why: the schema interpolation is the fixture-validated per-module identifier; every caller value is $N-bound.
"""The operator's generic-cancel surfaces, executed against the migrated schema.

``taskq job cancel-where --dry-run`` is the only preview an operator gets before a
bulk cancel. It composes its own count statement inside
``taskq.cli._cancel_where_dry_run`` and submits it through a raw
``asyncpg.connect``, and until this file no test had ever *executed* that
statement: ``tests/test_cli_job_ops.py`` fakes ``asyncpg.connect`` and only asserts
the ownership fragment appears in the text it captured, so the number the operator
reads ("N matching job(s)") shipped unrun.

Two claims are pinned here, through the shipped surfaces rather than around them:

* the preview's count is exactly the set the bulk write touches, on a schema that
  carries both exempt (vanilla) and excluded (workflow node / ``__flow__`` root)
  rows; and
* the CLI's single-job refusal is the *backend's* refusal end to end — real
  client, real ``cancel_request`` statement — not a fake that raises the exception
  the test just constructed, which is all ``tests/test_cli_job_ops.py`` can show.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID

import pytest
from typer.testing import CliRunner

from taskq import WorkflowCancellationRequiredError
from taskq._ids import new_uuid
from taskq.backend._protocol import JobFilter, JobId
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.cli import app
from taskq.testing.assertions import plain_cli_output
from taskq.testing.settings import make_integration_settings

if TYPE_CHECKING:
    import asyncpg

    from taskq.testing.fixtures import ModulePgSchema
else:
    ModulePgSchema = object

pytestmark = pytest.mark.integration

runner = CliRunner()

_QUEUE = "surface-parity"
"""A queue only these tests seed, so the preview and the write match exactly these
rows whatever else the module's schema happens to hold."""

_GRACE = timedelta(seconds=0)


class _BackendDeps:
    """Minimal pool/settings holder for ``PostgresBackend``'s cancel surface."""

    def __init__(self, settings: Any, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.dispatcher_pool = pool
        self.heartbeat_pool = pool


def _backend(pool: asyncpg.Pool, dsn: str, schema: str) -> PostgresBackend:
    return PostgresBackend(
        deps=_BackendDeps(make_integration_settings(dsn, SCHEMA_NAME=schema), pool),  # pyright: ignore[reportArgumentType]  # Why: satisfies the pool/settings surface the cancel statements read.
        clock=SystemClock(),
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )


async def _insert(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    step_key: str | None,
    metadata: dict[str, Any],
    fairness_key: str | None,
    job_id: str | None = None,
) -> str:
    """One job row in the partition's queue.

    ``fairness_key`` is the cohort stamp ``jobs_wf_fairness_cohort_check`` requires
    of a linked row: a row carrying ``metadata.flow_id`` must stamp the same value.
    """
    jid = job_id or str(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key) "
        "VALUES ($1, 'surface-actor', $2, '{}'::jsonb, $3, 3, 'transient', $4, $5::jsonb, $6)",
        UUID(jid),
        _QUEUE,
        status,
        step_key,
        json.dumps(metadata),
        fairness_key,
    )
    return jid


def _set_env(monkeypatch: pytest.MonkeyPatch, pg_dsn: str, schema: str) -> None:
    """Point the CLI at the module's real schema (the ``test_cli_doctor`` seam)."""
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)


def _preview() -> Any:
    """Run ``taskq job cancel-where --dry-run`` for the partition's queue."""
    return runner.invoke(app, ["job", "cancel-where", "--queue", _QUEUE, "--dry-run"])


async def test_the_dry_run_preview_counts_exactly_what_the_bulk_cancel_touches(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The preview's count is the write's affected set, on a real schema.

    ``cancel_where`` excludes workflow graph nodes and ``__flow__`` roots from both
    its window and its target, so the preview must exclude them too — the operator
    reads the preview *instead of* the write. Both sides splice
    ``WORKFLOW_CANCEL_EXCLUDED_ROW_SQL``, and this test is what proves the spliced
    statement the CLI submits actually parses, resolves its unqualified
    ``step_key``/``metadata`` references against its own ``jobs`` relation, and
    returns the count it claims: the fragment's text appearing in a captured string
    (the existing pin) cannot show any of that.
    """
    schema = module_pg_schema.schema_name
    run_id = str(new_uuid())

    vanilla = await _insert(
        wf_conn, schema, status="pending", step_key=None, metadata={}, fairness_key=None
    )
    vanilla_linked = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key=None,
        metadata={"flow_id": "user-cohort-1"},
        fairness_key="user-cohort-1",
    )
    # A RUNNING vanilla row, so the preview is held to the cooperative arm too: the
    # bulk cancel's second statement stamps cancel_phase on it and reports it as a
    # request, not a cancel, and the count must still add up.
    vanilla_running = await _insert(
        wf_conn, schema, status="running", step_key=None, metadata={}, fairness_key=None
    )
    node = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="source",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
    )
    running_node = await _insert(
        wf_conn,
        schema,
        status="running",
        step_key="worker_step",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
    )
    root = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="__flow__",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
        job_id=run_id,
    )

    _set_env(monkeypatch, module_pg_schema.pg_dsn, schema)
    preview = await asyncio.to_thread(_preview)
    assert preview.exit_code == 0, f"the preview must run: {preview.stderr}"
    output = plain_cli_output(preview.output)
    assert "3 matching job(s)" in output, (
        "the preview must count only the three vanilla rows — the workflow node (pending "
        "and running) and the `__flow__` root are the workflow door's, not the bulk "
        f"cancel's: {output!r}"
    )

    result = await _backend(wf_pool, module_pg_schema.pg_dsn, schema).cancel_where(
        JobFilter(queue=_QUEUE), "operator stop"
    )

    assert set(result.cancelled_ids) == {UUID(vanilla), UUID(vanilla_linked)}, (
        f"the write and the preview disagree about the match set: {result!r}"
    )
    assert result.cancel_requested == 1, (
        f"exactly one running vanilla row is a cooperative request: {result!r}"
    )
    assert set(result.cancel_requested_ids) == {UUID(vanilla_running)}, (
        f"an excluded running row was stamped with a cancel phase: {result!r}"
    )
    affected = len(result.cancelled_ids) + result.cancel_requested
    assert f"{affected} matching job(s)" in output, (
        "the preview's count is not the write's affected count: the operator's only "
        "preview over-reports or under-reports the cancel they are about to run"
    )

    for excluded, expected_status in (
        (node, "pending"),
        (running_node, "running"),
        (root, "pending"),
    ):
        row = await wf_conn.fetchrow(
            f'SELECT status::text AS status, cancel_phase FROM "{schema}".jobs WHERE id = $1',
            UUID(excluded),
        )
        assert row is not None
        assert row["status"] == expected_status, (
            f"the bulk cancel touched a workflow row: {dict(row)!r}"
        )
        assert row["cancel_phase"] == 0


async def test_the_cli_single_job_refusal_is_the_backends_own_refusal(
    wf_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq job cancel`` on a workflow node refuses through the real backend.

    The unit pin in ``tests/test_cli_job_ops.py`` hands the CLI a fake client that
    raises the exception, so it holds the *formatting* contract and nothing about
    the wiring: which statement produced the refusal, whether the refusal reached
    the operator with a non-zero status, and whether the row was left alone. Here
    the CLI opens its real client against the real schema.
    """
    schema = module_pg_schema.schema_name
    run_id = str(new_uuid())
    node = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="source",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
    )

    _set_env(monkeypatch, module_pg_schema.pg_dsn, schema)
    result = await asyncio.to_thread(lambda: runner.invoke(app, ["job", "cancel", node]))

    assert result.exit_code == 1, (
        "a refused cancel must exit non-zero, or a scripted cancel reads it as done: "
        f"{result.stdout!r}"
    )
    stderr = plain_cli_output(result.stderr)
    assert run_id in stderr, f"the refusal must name the run that owns the node: {stderr!r}"
    assert "taskq flows cancel" in stderr, (
        f"the refusal must name the verb that owns the row: {stderr!r}"
    )
    assert result.exception is None or isinstance(result.exception, SystemExit), (
        f"the refusal must not surface as a traceback: {result.exception!r}"
    )

    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, cancel_phase FROM "{schema}".jobs WHERE id = $1',
        UUID(node),
    )
    assert row is not None
    assert row["status"] == "pending", "the refused generic cancel mutated the node's row"
    assert row["cancel_phase"] == 0
    events = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1', UUID(node)
    )
    assert events == 0, "a refused cancel must write no job_events row"


async def test_the_refusal_names_the_run_the_operator_must_cancel(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The refusal names the run, and a ``__flow__`` root names itself.

    The admin page and the CLI both hand the operator the run id they must act on,
    so the id has to be the run — not the node in front of them, and not an empty
    string when the root's own metadata carries no link.
    """
    schema = module_pg_schema.schema_name
    run_id = str(new_uuid())
    node = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="source",
        metadata={"flow_id": run_id},
        fairness_key=run_id,
    )
    bare_root = await _insert(
        wf_conn,
        schema,
        status="pending",
        step_key="__flow__",
        metadata={},
        fairness_key=None,
    )
    backend = _backend(wf_pool, module_pg_schema.pg_dsn, schema)

    with pytest.raises(WorkflowCancellationRequiredError) as node_exc:
        await backend.write_cancel_request(JobId(UUID(node)), "operator stop")
    assert node_exc.value.flow_id == run_id, (
        f"the node's refusal names {node_exc.value.flow_id!r}, not its run {run_id!r}"
    )

    with pytest.raises(WorkflowCancellationRequiredError) as root_exc:
        await backend.write_cancel_request(JobId(UUID(bare_root)), "operator stop")
    assert root_exc.value.flow_id == bare_root, (
        "a `__flow__` root owns itself: with no metadata link the refusal must name "
        f"the root's own id, got {root_exc.value.flow_id!r}"
    )
    assert bare_root in str(root_exc.value)
