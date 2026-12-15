# Why: schema is a fixture-derived test identifier, not user input; the
# rendered statements are $-bound and never interpolate caller data.
"""The scaling-operator SQL contract, pinned and versioned.

The ``fetch_*`` functions in :mod:`taskq.insights` are the IN-DATABASE
path a future dynamic worker-scaling operator builds its queries on, so
their surface is a versioned contract, not an implementation detail:
``INSIGHTS_CONTRACT_VERSION`` names it, and this file pins all three
layers of it.

* **The function set** — ``taskq.insights.__all__``'s fetch surface is
  exactly the set the docs guide documents. A removal or a rename reds here.
* **The signatures** — every function's parameter names, kinds and
  defaults, because an operator calls them keyword-only from a pinned
  script. A renamed keyword, a changed default, a parameter demoted to
  positional reds here.
* **The return-row shapes** — every statement's column names and Postgres
  types, prepared against a real migrated schema (the columns are what an
  operator's ``row["eta_seconds"]``-style read indexes into; the types are
  what its driver deserializes). A removed, renamed, retyped or reordered
  column reds here.

All three are STABLE promises: a change that breaks any of them is a
breaking change and must bump ``INSIGHTS_CONTRACT_VERSION`` — the version
test refuses to let the constant drift silently. Additive changes (a new
function, a new column appended at the END of a row) do not break a
positional ``row[i]``-free consumer, so they ship without a major bump;
the contract test still sees them, because it asserts the shapes EQUAL
this file's tables rather than merely contain them — an added column is
itself a deliberate contract amendment to record here.
"""

from __future__ import annotations

import inspect
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import asyncpg
import pytest

import taskq.insights as insights_mod  # pyright: ignore[reportPrivateUsage]  # Why: the contract renders the module's own SQL templates, never a restated copy.
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.insights import (
    QUEUE_PARTITIONS_DEFAULT_LIMIT,
    QUEUE_STATUS_COUNTS_LIMIT_CEILING,
    _build_cron_ledger_sql,
    _build_wait_sql,
)
from taskq.migrate import apply_pending
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)

#: The contract version this file documents. Bump with
#: ``INSIGHTS_CONTRACT_VERSION`` in the same commit as the breaking change.
_CONTRACT_VERSION = 1

_PG_IMAGE = os.environ.get("TASKQ_TEST_PG_IMAGE") or "postgres:18-alpine"

#: The function set: ``__all__``'s exact contents, order-insensitive (the
#: ordering is presentation; the set is the contract).
_FUNCTION_SET = {
    "INSIGHTS_CONTRACT_VERSION",
    "INSIGHTS_TREND_BUCKETS",
    "INSIGHTS_WINDOWS",
    "QUEUE_PARTITIONS_DEFAULT_LIMIT",
    "QUEUE_PARTITIONS_LIMIT_CEILING",
    "QUEUE_STATUS_COUNTS_LIMIT_CEILING",
    "QueuePartitionOccupancy",
    "QueuePartitionPage",
    "StrandedActorJobs",
    "fetch_actor_backlog",
    "fetch_cron_ledger",
    "fetch_drain_estimates",
    "fetch_failure_summary",
    "fetch_failure_trend",
    "fetch_open_dead_letter_summary",
    "fetch_overprovisioning",
    "fetch_queue_imbalance",
    "fetch_queue_partitions",
    "fetch_queue_status_counts",
    "fetch_stranded_jobs",
    "fetch_wait_distribution",
    "fetch_worker_busy_ratio",
}

#: Per function: the positional parameters in order, then the keyword-only
#: parameters in order with their defaults (``_NO_DEFAULT`` = no default).
#: The ``conn`` parameter is positional-or-keyword in the source; the rest
#: are keyword-only.
_NO_DEFAULT: Any = inspect.Parameter.empty
_FUNCTION_CONTRACTS: dict[str, tuple[tuple[str, ...], dict[str, Any]]] = {
    "fetch_wait_distribution": (
        ("conn",),
        {"schema": _NO_DEFAULT, "window": _NO_DEFAULT, "per_actor": False},
    ),
    "fetch_queue_imbalance": (
        ("conn",),
        {"schema": _NO_DEFAULT, "worker_liveness_seconds": 30},
    ),
    "fetch_actor_backlog": (("conn",), {"schema": _NO_DEFAULT}),
    "fetch_overprovisioning": (
        ("conn",),
        {"schema": _NO_DEFAULT, "window": _NO_DEFAULT, "worker_liveness_seconds": 30},
    ),
    "fetch_worker_busy_ratio": (
        ("conn",),
        {"schema": _NO_DEFAULT, "window": _NO_DEFAULT, "worker_id": None},
    ),
    "fetch_drain_estimates": (("conn",), {"schema": _NO_DEFAULT, "window": _NO_DEFAULT}),
    "fetch_cron_ledger": (("conn",), {"schema": _NO_DEFAULT, "window": _NO_DEFAULT}),
    "fetch_queue_partitions": (
        ("conn",),
        {
            "schema": _NO_DEFAULT,
            "queue": _NO_DEFAULT,
            "limit": QUEUE_PARTITIONS_DEFAULT_LIMIT,
            "after": None,
        },
    ),
    "fetch_stranded_jobs": (
        ("conn",),
        {
            "schema": _NO_DEFAULT,
            "worker_liveness_seconds": _NO_DEFAULT,
            "workflows_enabled": True,
        },
    ),
    "fetch_queue_status_counts": (
        ("conn",),
        {"schema": _NO_DEFAULT, "limit": QUEUE_STATUS_COUNTS_LIMIT_CEILING},
    ),
    "fetch_failure_summary": (("conn",), {"schema": _NO_DEFAULT, "window": _NO_DEFAULT}),
    "fetch_failure_trend": (
        ("conn",),
        {"schema": _NO_DEFAULT, "window": _NO_DEFAULT, "bucket": _NO_DEFAULT},
    ),
    "fetch_open_dead_letter_summary": (
        ("conn",),
        {"schema": _NO_DEFAULT, "sample_cap": DEAD_LETTER_DEPTH_SAMPLE_CAP},
    ),
}

#: The return-row shapes: per statement, the column names in order with
#: their Postgres type names as asyncpg reports them
#: (``prepare(...).get_attributes()``). Rendered from the module's own
#: templates against a migrated schema — the production text, never a copy.
_ROW_CONTRACTS: dict[str, list[tuple[str, str]]] = {
    "fetch_wait_distribution(per_queue)": [
        ("queue", "text"),
        ("segment", "text"),
        ("count", "int8"),
        ("p50_wait_s", "float8"),
        ("p95_wait_s", "float8"),
        ("max_wait_s", "float8"),
    ],
    "fetch_wait_distribution(per_actor)": [
        ("queue", "text"),
        ("actor", "text"),
        ("segment", "text"),
        ("count", "int8"),
        ("p50_wait_s", "float8"),
        ("p95_wait_s", "float8"),
        ("max_wait_s", "float8"),
    ],
    "fetch_queue_imbalance": [
        ("queue", "text"),
        ("depth", "int4"),
        ("oldest_due_at", "timestamptz"),
        ("oldest_due_age_s", "float8"),
        ("scheduled_depth", "int4"),
        ("wave_min_scheduled_at", "timestamptz"),
        ("wave_max_scheduled_at", "timestamptz"),
        ("live_workers", "int4"),
        ("actor_capacity", "int4"),
        ("effective_capacity", "int4"),
        ("utilization", "float8"),
        # The additive fleet-verdict facts: appended, never reordered.
        ("routed_actor_count", "int4"),
        ("uncapped_actor_count", "int4"),
        ("paused_at", "timestamptz"),
        ("due_scheduled_count", "int4"),
        ("oldest_due_scheduled_age_s", "float8"),
    ],
    "fetch_queue_status_counts": [
        ("queue", "text"),
        ("pending_count", "int4"),
        ("due_pending_count", "int4"),
        ("oldest_due_pending_age_s", "float8"),
        ("scheduled_count", "int4"),
        ("due_scheduled_count", "int4"),
        ("oldest_due_scheduled_age_s", "float8"),
        ("running_count", "int4"),
        ("mode", "text"),
        ("paused_at", "timestamptz"),
        ("paused_age_s", "float8"),
        ("max_concurrent", "int4"),
        ("max_concurrent_per_key", "int4"),
        ("held_slots", "int4"),
        ("draining_slots", "int4"),
    ],
    "fetch_failure_summary": [
        ("as_of", "timestamptz"),
        ("current_failed", "int8"),
        ("current_crashed", "int8"),
        ("prior_failed", "int8"),
        ("prior_crashed", "int8"),
    ],
    "fetch_failure_trend": [
        ("bucket_start", "timestamptz"),
        ("failed_count", "int8"),
        ("crashed_count", "int8"),
    ],
    # The open-episode sample: the fetcher derives open_count/depth_capped
    # from this capped depth plus its own sample_cap, and publishes the age
    # it selects here rather than recomputing on an app clock.
    "fetch_open_dead_letter_summary": [
        ("depth", "int8"),
        ("oldest_open_at", "timestamptz"),
        ("oldest_age_seconds", "float8"),
    ],
    "fetch_actor_backlog": [
        ("actor", "text"),
        ("queue", "text"),
        ("backlog", "int4"),
        ("running", "int4"),
        ("max_concurrent", "int4"),
        ("saturation", "float8"),
        ("unservable_backlog", "int4"),
    ],
    "fetch_overprovisioning": [
        ("queue", "text"),
        ("live_workers", "int4"),
        ("depth", "int4"),
        ("terminalisations", "int4"),
        ("overprovisioned", "bool"),
    ],
    "fetch_worker_busy_ratio": [
        ("worker_id", "uuid"),
        ("hostname", "text"),
        ("pid", "int4"),
        ("queues", "text[]"),
        ("started_at", "timestamptz"),
        ("last_seen_at", "timestamptz"),
        ("busy_ms", "int8"),
        ("observed_ms", "float8"),
        ("busy_ratio", "float8"),
    ],
    "fetch_drain_estimates": [
        ("queue", "text"),
        ("depth", "int4"),
        ("terminalisations", "int4"),
        ("completions_per_second", "float8"),
        ("has_traffic", "bool"),
        ("eta_seconds", "float8"),
        ("scheduled_depth", "int4"),
        ("wave_min_scheduled_at", "timestamptz"),
        ("wave_max_scheduled_at", "timestamptz"),
    ],
    "fetch_cron_ledger": [
        ("schedule_id", "uuid"),
        ("actor", "text"),
        ("cron_expr", "text"),
        ("timezone", "text"),
        ("dst_strategy", "text"),
        ("enabled", "bool"),
        ("fires_window", "int4"),
        ("cleared_window", "int4"),
        ("fires_prior", "int4"),
        ("cleared_prior", "int4"),
        ("outstanding", "int4"),
        ("runaway_trending", "bool"),
    ],
    "fetch_stranded_jobs": [
        ("actor", "text"),
        ("cnt", "int8"),
        ("no_actor_config_cnt", "int8"),
        ("unserved_queue_cnt", "int8"),
        ("unserved_queues", "text[]"),
        ("workflow_root_missing_cnt", "int8"),
        ("root_missing_flow_ids", "text[]"),
        ("stamp_unresolved_cnt", "int8"),
        ("stamp_unresolved_flow_ids", "text[]"),
    ],
    "fetch_stranded_jobs(workflows_enabled=False)": [
        ("actor", "text"),
        ("cnt", "int8"),
        ("no_actor_config_cnt", "int8"),
        ("unserved_queue_cnt", "int8"),
        ("unserved_queues", "text[]"),
        ("workflow_root_missing_cnt", "int8"),
        ("root_missing_flow_ids", "text[]"),
        ("stamp_unresolved_cnt", "int8"),
        ("stamp_unresolved_flow_ids", "text[]"),
    ],
    # The partition page's cursor rides as its raw bucket name: the fetcher
    # derives ``next_after`` from the last kept row, and the statement's
    # keyset condition compares against it. The digest column is the row's
    # operator-facing identity; log lines carry its bounded prefix.
    "fetch_queue_partitions": [
        ("bucket_name", "text"),
        ("partition_digest", "text"),
        ("held_slots", "int4"),
        ("occupied_in_cap", "int4"),
        ("max_concurrent_per_key", "int4"),
    ],
}


def _render_statements(schema: str) -> dict[str, str]:
    """Render every contracted statement from the module's own templates."""
    m = insights_mod
    return {
        "fetch_wait_distribution(per_queue)": _build_wait_sql(schema, per_actor=False),
        "fetch_wait_distribution(per_actor)": _build_wait_sql(schema, per_actor=True),
        "fetch_queue_imbalance": m._build_queue_imbalance_sql(schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_actor_backlog": m._ACTOR_BACKLOG_SQL.format(schema=schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_overprovisioning": m._build_overprovisioning_sql(schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_worker_busy_ratio": m._WORKER_BUSY_SQL.format(schema=schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_drain_estimates": m._build_drain_sql(schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_cron_ledger": _build_cron_ledger_sql(schema),
        "fetch_stranded_jobs": m._STRANDED_JOBS_SQL.format(schema=schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_stranded_jobs(workflows_enabled=False)": m._STRANDED_JOBS_CORE_SQL.format(
            schema=schema
        ),  # pyright: ignore[reportPrivateUsage]
        "fetch_queue_partitions": m._build_partition_occupancy_sql(schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_queue_status_counts": m._build_queue_status_counts_sql(schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_failure_summary": m._build_failure_summary_sql(schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_failure_trend": m._build_failure_trend_sql(schema),  # pyright: ignore[reportPrivateUsage]
        "fetch_open_dead_letter_summary": m._QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE.format(  # pyright: ignore[reportPrivateUsage]
            schema=schema
        ),
    }


# ── The static pins (no container needed) ───────────────────────────────


def test_contract_version_is_pinned() -> None:
    """The version constant and this file's documented version move
    together. An unsynced bump is exactly the silent drift the version
    exists to prevent."""
    assert insights_mod.INSIGHTS_CONTRACT_VERSION == _CONTRACT_VERSION, (
        "INSIGHTS_CONTRACT_VERSION changed: the SQL contract broke backwards "
        "compatibility for operator queries. Update "
        "tests/test_insights_contract.py's pins in the same commit and "
        "document the break in the docs guide's contract section."
    )


def test_the_function_set_is_pinned() -> None:
    assert set(insights_mod.__all__) == _FUNCTION_SET, (
        "taskq.insights's exported surface changed: the fetch_* set is the "
        "scaling operator's in-database contract. Additions are amendments "
        "(update _FUNCTION_SET and the docs guide); removals or renames are "
        "breaking (bump INSIGHTS_CONTRACT_VERSION)."
    )


def test_the_window_selector_set_is_pinned() -> None:
    assert set(insights_mod.INSIGHTS_WINDOWS) == {"1h", "6h", "24h", "7d"}


def test_the_window_selector_durations_are_pinned() -> None:
    """The windows are operator-facing selectors (an operator's dashboard
    pins one by NAME and reads the aggregate under the duration the
    contract documents): a duration change under a stable name silently
    re-bases every windowed comparison an operator trends across
    upgrades. Changing one is a deliberate contract amendment — record it
    here and in the docs guide."""
    from datetime import timedelta

    assert {
        "1h": timedelta(hours=1),
        "6h": timedelta(hours=6),
        "24h": timedelta(hours=24),
        "7d": timedelta(days=7),
    } == insights_mod.INSIGHTS_WINDOWS


@pytest.mark.parametrize("function_name", sorted(_FUNCTION_CONTRACTS))
def test_signatures_are_pinned(function_name: str) -> None:
    positional, kwonly = _FUNCTION_CONTRACTS[function_name]
    sig = inspect.signature(getattr(insights_mod, function_name))
    params = list(sig.parameters.values())
    assert [p.name for p in params] == [*positional, *kwonly], (
        f"{function_name}'s parameter list changed — an operator calls these "
        "by name from pinned scripts"
    )
    for param in params[: len(positional)]:
        assert param.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD, function_name
    for param in params[len(positional) :]:
        assert param.kind is inspect.Parameter.KEYWORD_ONLY, function_name
    for name, default in kwonly.items():
        param = sig.parameters[name]
        assert param.default == default, (
            f"{function_name}'s {name} default changed (contract: {default!r})"
        )


def test_the_trend_bucket_map_is_pinned() -> None:
    """The bucket preset per named window: an operator's dashboard pairs a
    window selector with its bucket size, and a silent change re-bases every
    trend it has stored. Changing one is a deliberate contract amendment.
    """
    from datetime import timedelta

    assert {
        "1h": timedelta(minutes=5),
        "6h": timedelta(minutes=30),
        "24h": timedelta(hours=2),
        "7d": timedelta(hours=12),
    } == insights_mod.INSIGHTS_TREND_BUCKETS


def test_the_module_imports_without_the_driver_or_the_web_framework() -> None:
    """The import invariant, proven in a clean interpreter: importing
    ``taskq.insights`` pulls in neither ``asyncpg`` nor FastAPI, so deploy
    steps, scripts and notebooks can use this surface outside a PG or web
    context.  An accidental driver-backed or web-backed import (a helper
    dragged in for convenience) fails here rather than in a user's job image.
    """
    env = dict(os.environ)
    source = os.fspath(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = os.pathsep.join(part for part in (source, env.get("PYTHONPATH")) if part)
    code = (
        "import sys; import taskq.insights; "
        "leaked = sorted(name for name in ('asyncpg', 'fastapi') if name in sys.modules); "
        "assert not leaked, leaked"
    )
    proc = subprocess.run(  # noqa: S603  # Why: a fixed literal argv running this interpreter's -c snippet; no user input reaches it.
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )
    assert proc.returncode == 0, proc.stderr


# ── The return-row pins (a real migrated schema) ────────────────────────


@pytest.fixture(scope="module")
def plain_dsn() -> Iterator[str]:
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_PG_IMAGE, username="taskq", password="taskq", dbname="taskq"
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest.fixture(scope="module")
async def plain_env(plain_dsn: str) -> AsyncIterator[tuple[asyncpg.Connection, str]]:
    """A migrated schema, EMPTY: the pins prepare each statement, which
    resolves every column's name and type without any row data — the
    shapes are schema facts, not population facts."""
    conn = await asyncpg.connect(plain_dsn)
    schema = "insights_contract"
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
        yield conn, schema
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


@pytest.mark.integration
async def test_return_row_columns_and_types_are_pinned(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    conn, schema = plain_env
    rendered = _render_statements(schema)
    assert set(rendered) == set(_ROW_CONTRACTS), "a statement lost its shape pin"
    for name, expected in _ROW_CONTRACTS.items():
        statement = await conn.prepare(rendered[name])
        actual = [(attribute.name, attribute.type.name) for attribute in statement.get_attributes()]
        assert actual == expected, (
            f"{name}'s return-row shape changed — operator queries read "
            f"these columns by name and type"
        )
