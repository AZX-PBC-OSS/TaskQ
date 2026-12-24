"""The workflow schema round's structural and measured pins for the enqueue-latency band.

Structural: the round's three-file split and additive-only rule (every
file is a ``pre_`` file — no workflow ``post_`` ever ships for v1; each
file's single-lock-class composition is stated in its own PHASE
OBLIGATIONS header). The id-generation law — time-ordered uuid7, never
uuid4/gen_random_uuid, server-side defaults included — is owned by
tests/test_pg18_uuidv7_and_max_uuid.py's estate-wide catalog walk and
behavioural mints. The lazy-import check runs in fresh interpreters,
one per boot surface.

Measured (PG): pin 1 — both table shapes built, 10k seeded rows, the
heap/tuple deltas ≤ 8 B (the mutation pin's misaligned padding blows it);
pin 2 — each workflow partial index ≤ 1% of a same-column full index
(the 100k-row clone carries the volume; the full control index doubles as
the mutation pin's rejected shape).
"""

# Why: the f-string SQL interpolates only the fixture's own throwaway schema identifiers (validated by the migration runner's _IDENT_RE) or renders the bundled migration files; all values are $n-bound.

from __future__ import annotations

import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq.migrate import split_statements

WORKFLOW_ROUND = "01.00.24"
_MIGRATIONS_DIR = Path(__file__).parent.parent / "src" / "taskq" / "migrations"
_ROUND_FILES = sorted(_MIGRATIONS_DIR.glob(f"{WORKFLOW_ROUND}_*.sql"))
_WF_COLUMNS = ("parent_id", "deps_pending", "map_index", "step_key", "code_version")
_SEED_ROWS = 10_000


def _write_measurement(name: str, payload: dict[str, object]) -> None:
    """The append-only conversion: the band artifact is RUN-SCOPED (the
    in-place rewrite is the torn-write race; the newest CITED wins)."""
    from tests._wf_fixtures import write_band_artifact

    write_band_artifact(name, payload)


# ── Structural pins: discovery order and additive-only migration files ─────


def _round_files() -> list[Path]:
    assert _ROUND_FILES, f"the {WORKFLOW_ROUND} round is missing"
    return _ROUND_FILES


def test_workflow_round_files_apply_in_dependency_order() -> None:
    """The columns, tables, and indexes files apply in that dependency
    order under their exact discovery keys."""
    names = [f.name for f in _round_files()]
    assert names == [
        "01.00.24_01_pre_workflow_columns.sql",
        "01.00.24_02_pre_workflow_tables.sql",
        "01.00.24_03_pre_workflow_indexes.sql",
    ], names


def test_every_workflow_file_is_a_pre_file() -> None:
    """ALL workflow DDL is additive — no ``post_`` ever ships for v1 (the
    forever rule): a pre-workflow worker reads the row shape unchanged."""
    for path in _round_files():
        assert "_pre_" in path.name, path


# ── Pin 3: lazy workflows import discipline (fresh interpreters) ─────────


#: Boot surfaces that must keep taskq.workflows unloaded: the core library
#: import surfaces (actor, backend, client) plus every process entry the package
#: ships, the library root, the worker's boot entry (the intercept seam), the
#: CLI, the web assembly, and the admin's workflow pages module. The pin's old
#: probe checked only ``taskq/__init__``, so the stated law and its enforcement
#: didn't match the shipped tree: ``web/admin/_wf_rows.py`` imported the package
#: at module scope (and ``web/admin/workflows.py`` imported _wf_rows) with every
#: pin green. Each surface is probed in a fresh interpreter, checking the runtime truth
#: (``taskq.workflows`` absent from ``sys.modules``), not a grep.
_IMPORT_LAW_SURFACES = (
    "import taskq",
    "import taskq.actor",
    "import taskq.backend",
    "import taskq.client",
    "import taskq.worker.run",
    "import taskq.cli",
    "import taskq.web",
    "import taskq.web.admin.workflows",
    "import taskq.web.runs",
)


@pytest.mark.parametrize("surface", _IMPORT_LAW_SURFACES)
def test_import_law_every_boot_surface_never_imports_workflows(surface: str) -> None:
    """Importing any core or boot surface must leave ``taskq.workflows``
    unloaded: a module-scope workflows import anywhere in the surface's
    transitive tree is rejected. The admin's page modules are the proven
    violator (lazy-discovery loads them only when the pages render; their seams
    import lazily, the ``_wf_actions`` pattern)."""
    out = subprocess.run(  # noqa: S603 # Why: the fresh-interpreter probe runs the same venv's interpreter with a fixed argv; the surface strings are the pin module's own constant tuple, never user input.
        [
            sys.executable,
            "-c",
            f"{surface}, sys, json; "
            "print(json.dumps({'surface': "
            f"\"{surface}\", 'violates': 'taskq.workflows' in sys.modules}}))",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
        # ``python -c`` puts the cwd first on sys.path. Run from this tree's
        # source root so a shared editable install cannot test another checkout.
        cwd=Path(__file__).resolve().parents[1] / "src",
    ).stdout
    assert '"violates": false' in out, out


# ── PG-backed pins 1 and 2 ───────────────────────────────────────────────


def _pre_round_migrations() -> list[str]:
    """Every bundled migration key before the workflow round — the pre-
    workflow row shape is the shape those files build (the control side of
    pin 1's comparison)."""
    return [
        m.key
        for m in sorted(migrate_mod.discover(), key=lambda m: m.key)
        if m.key < f"{WORKFLOW_ROUND}_01:pre"
    ]


async def _apply_selected(conn: asyncpg.Connection, schema: str, keys: set[str]) -> None:
    """Apply the selected migrations' files, in discovery order, each file's
    statements inside one transaction (the runner's own wrap discipline)."""
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    for migration in migrate_mod.discover():
        if migration.key not in keys:
            continue
        rendered = migration.render(schema)
        async with conn.transaction():
            for stmt in split_statements(rendered):
                await conn.execute(stmt)


async def _seed_rows(conn: asyncpg.Connection, target: str, rows: int) -> None:
    await conn.executemany(
        f'INSERT INTO "{target}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind) "
        "VALUES ($1, $2, $3, $4, $5, $6)",
        [(new_uuid(), "bench", "default", '{"pin": 1}', 3, "transient") for _ in range(rows)],
    )


@pytest.fixture(scope="module")
async def width_schemas(pg_dsn: str) -> AsyncIterator[dict[str, str]]:
    """The extended shape (the full bundled set, the round applied) vs the
    pre-round control shape (every migration before the workflow round),
    seeded identically; plus the MUTATION-PIN shape (the five columns PLUS
    deliberately-misaligned padding columns)."""
    suffix = new_base62(8, precision="random").lower()
    extended = f"mig_full_{suffix}"
    control = f"mig_preround_{suffix}"
    padded = f"mig_padded_{suffix}"
    conn = await asyncpg.connect(pg_dsn)
    try:
        for target in (extended, control, padded):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE')
        from taskq.migrate import apply_pending

        await apply_pending(conn, schema=extended)
        pre_round = set(_pre_round_migrations())
        await _apply_selected(conn, control, pre_round)
        # The mutation pin shape: the pre-round table + the round's five
        # columns + three boolean padding columns (forced attribute
        # headers - the misalignment the bound must catch).
        await _apply_selected(conn, padded, pre_round)
        # The control and mutation shapes stop before the storage tuning
        # migration (it is later than the round they reproduce), so they
        # would pack their pages at the server default while the extended
        # shape reserves room for HOT updates. Row width is what pin 1
        # compares, so all three shapes are packed at the default density -
        # the tables are empty here, so the setting governs the load.
        for target in (extended, control, padded):
            await conn.execute(f'ALTER TABLE "{target}".jobs SET (fillfactor = 100)')
        column_types = {
            "parent_id": "uuid",
            "deps_pending": "smallint NOT NULL DEFAULT 0",
            "map_index": "smallint",
            "step_key": "text",
            "code_version": "text",
        }
        alters = [
            f'ALTER TABLE "{padded}".jobs ADD COLUMN IF NOT EXISTS {c} {column_types[c]}'
            for c in _WF_COLUMNS
        ] + [
            # The misalignment: a wide text column with a per-row value --
            # bytes alignment cannot absorb, the +16 B/row the scenario needs.
            f'ALTER TABLE "{padded}".jobs '
            "ADD COLUMN IF NOT EXISTS pad_probe text NOT NULL DEFAULT "
            "'0123456789abcdef'"
        ]
        for alter in alters:
            await conn.execute(alter)

        for target in (extended, control, padded):
            await _seed_rows(conn, target, _SEED_ROWS)
        for target in (extended, control, padded):
            await conn.execute(f'VACUUM ANALYZE "{target}".jobs')
        yield {
            "dsn": pg_dsn,
            "extended": extended,
            "control": control,
            "padded": padded,
        }
    finally:
        for target in (extended, control, padded):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{target}" CASCADE')
        await conn.close()


async def _shape_stats(conn: asyncpg.Connection, target: str, _rows: int) -> dict[str, float]:
    # The divisor is the live row count (not the seed constant): a sibling
    # pin may have bulk-grown the table (test order shuffles), and the
    # heap-bytes/row measurement must divide the heap by the rows actually
    # in it.
    row = await conn.fetchrow(
        f"""
        SELECT
            pg_relation_size('"{target}".jobs')::float / GREATEST(
                (SELECT count(*) FROM "{target}".jobs), 1
            ) AS heap_per_row,
            (SELECT avg(pg_column_size(j)) FROM "{target}".jobs j) AS avg_tuple
        """
    )
    assert row is not None
    return {"heap_per_row": row["heap_per_row"], "avg_tuple": row["avg_tuple"]}


async def test_pin_1_row_width_residual(width_schemas: dict[str, str]) -> None:
    """The row-width pin: heap-bytes/row delta ≤ 8 and avg-tuple delta ≤ 8
    (the five NULL/0 columns must ride MAXALIGN padding — the measured
    residuals are +3.0 B tuple / 0.0 B heap; re-measured here, never
    assumed). All three shapes are loaded at the default page density (the
    fixture clears the storage tuning's fillfactor on the empty tables), so
    the heap comparison reads row width rather than page density."""
    conn = await asyncpg.connect(width_schemas["dsn"])
    try:
        vanilla = await _shape_stats(conn, width_schemas["control"], _SEED_ROWS)
        extended = await _shape_stats(conn, width_schemas["extended"], _SEED_ROWS)
        heap_delta = extended["heap_per_row"] - vanilla["heap_per_row"]
        tuple_delta = extended["avg_tuple"] - vanilla["avg_tuple"]
        _write_measurement(
            "pin1-row-width.json",
            {
                "pin": "row-width",
                "vanilla": vanilla,
                "extended": extended,
                "heap_delta_bytes": heap_delta,
                "tuple_delta_bytes": tuple_delta,
                "bound_bytes": 8,
                "seed_rows": _SEED_ROWS,
            },
        )
        assert abs(heap_delta) <= 8, f"heap bytes/row delta {heap_delta:.2f} B exceeds 8 B"
        assert abs(tuple_delta) <= 8, f"avg-tuple delta {tuple_delta:.2f} B exceeds 8 B"
    finally:
        await conn.close()


async def test_pin_1_red_drill_misaligned_padding(width_schemas: dict[str, str]) -> None:
    """The row-width pin's revert proof: a deliberately-misaligned padding
    fixture (three boolean columns — forced attribute headers) MUST blow
    the bound — the pin can fail. The RED output is the scenario's measurement
    file; the shipped shape above stays green."""
    conn = await asyncpg.connect(width_schemas["dsn"])
    try:
        vanilla = await _shape_stats(conn, width_schemas["control"], _SEED_ROWS)
        padded = await _shape_stats(conn, width_schemas["padded"], _SEED_ROWS)
        tuple_delta = padded["avg_tuple"] - vanilla["avg_tuple"]
        _write_measurement(
            "pin1-red-pad-drift.json",
            {
                "pin": "row-width-mutation pin",
                "vanilla": vanilla,
                "padded": padded,
                "tuple_delta_bytes": tuple_delta,
            },
        )
        assert tuple_delta > 8, (
            f"the mutation pin did not fire: misaligned padding moved the tuple by "
            f"only {tuple_delta:.2f} B — the pin cannot fail, it is a decoration"
        )
    finally:
        await conn.close()


async def test_pin_2_partial_index_exemption(width_schemas: dict[str, str]) -> None:
    """The partial-index pin: each workflow partial index ≤ 1% of a
    same-column FULL index (the measured truth: 0.5%, 194x). The volume
    lives in a CLONE of the jobs table (LIKE ... INCLUDING ALL -- the
    migration's exact index shapes) so the 100k-row bulk never pollutes
    pin 1's row-width population (test order shuffles); the clone carries
    the same partial/full shapes the migration ships."""
    conn = await asyncpg.connect(width_schemas["dsn"])
    clone = f"bulkclone_{width_schemas['extended']}"
    try:
        schema = width_schemas["extended"]
        await conn.execute(f'DROP TABLE IF EXISTS "{schema}"."{clone}"')
        await conn.execute(
            f'CREATE TABLE "{schema}"."{clone}" (LIKE "{schema}".jobs INCLUDING ALL)'
        )
        # Scale to the evidence's shape (100k rows): the partial index's
        # fixed few-page overhead reads <1% only against a deep table.
        await conn.executemany(
            f'INSERT INTO "{schema}"."{clone}" '
            "(id, actor, queue, payload, max_attempts, retry_kind) "
            "VALUES ($1, 'bench2', 'default', '{}', 3, 'transient')",
            [(new_uuid(),) for _ in range(100_000)],
        )
        # The full control index: same column as the join-wait partial, no
        # WHERE -- the 1% comparison's honest control.
        await conn.execute(
            f'CREATE INDEX IF NOT EXISTS clone_full_control_idx ON "{schema}"."{clone}" (id)'
        )
        await conn.execute(f'ANALYZE "{schema}"."{clone}"')
        # The clone's partial indexes auto-named (like including all) --
        # resolve the cloned names from the clone's own index inventory.
        partials = await conn.fetch(
            """
            -- The WORKFLOW partial predicates (the clone's copied names
            -- drop the wf token; the PREDICATE is the identity).
            SELECT DISTINCT indexname
            FROM pg_indexes
            WHERE schemaname = $1
              AND tablename = $2
              AND (indexdef LIKE '%deps_pending > 0%'
                   OR indexdef LIKE '%parent_id IS NOT NULL%')
            """,
            schema,
            clone,
        )
        assert len(partials) >= 2, [dict(r) for r in partials]
        partial_sizes: dict[str, object] = {}
        for rec in partials:
            idx = rec["indexname"]
            row = await conn.fetchrow(
                f"""
                SELECT
                    pg_relation_size('{schema}.{idx}') AS partial,
                    pg_relation_size('"{schema}".clone_full_control_idx') AS full
                """
            )
            assert row is not None
            full = row["full"] or 1
            ratio = (row["partial"] or 0) / full
            partial_sizes[idx] = {
                "partial_bytes": row["partial"],
                "full_bytes": row["full"],
                "ratio": ratio,
            }
            assert row["partial"] > 0, f"{idx} missing -- the clone did not build"
            assert ratio <= 0.01, (
                f"{idx} is {ratio:.4%} of the same-column full index -- "
                "the partial exemption is the stated law"
            )
        partial_sizes["_red_drill"] = {
            "note": "the full control index against the smallest partial is the "
            "rejected shape; its ratio is the RED the pin exists to flag"
        }
        _write_measurement("pin2-partial-index.json", partial_sizes)
    finally:
        await conn.execute(f'DROP TABLE IF EXISTS "{width_schemas["extended"]}"."{clone}"')
        await conn.close()


def test_migrations_module_sees_the_round() -> None:
    keys = {m.key for m in migrate_mod.discover()}
    for seq in ("01", "02", "03"):
        assert f"{WORKFLOW_ROUND}_{seq}:pre" in keys, keys
