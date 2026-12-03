"""The D4 capability-preflight negative controls: the catalog preflight
validates exact index and constraint shapes structurally via ``pg_catalog``
(``pg_index``, ``pg_class``, ``pg_am``, ``pg_attribute``, ``pg_constraint``,
``pg_namespace``) and cast-/quote-agnostic expression checks — never substrings.

The defect this control pins: the preflight's arbiter check was a
five-NAME substring scan and the park-index check a three-token
substring scan, so a WRONG same-name index — a five-expression arbiter
whose claim then fails 42P10 at the ON CONFLICT insert, or a
wrong-column park index whose probe then plans a Seq Scan on jobs —
was accepted by the preflight and failed only later, at feature use,
in the claim's or the probe's own path. A same-name wrong object is
exactly the shape ``CREATE INDEX IF NOT EXISTS`` cannot detect; the
preflight's structured catalog verification is the enforcement point.

The constraint class (any CHECK at all was the wrong question):
the capacity table's CHECK check was a bare COUNT of ``contype='c'``
rows — it accepted at least-two CHECK constraints of ANY body. The
executed exploit on real PostgreSQL 18.7: drop both shipped CHECKs and
recreate them under their ORIGINAL names as ``CHECK (true)`` — the
preflight accepted, and PostgreSQL then accepted ``bound = 0`` and
``wake_generation = 0, handled_generation = 1``. The preflight now
validates each required constraint by NAME, contype, validated state,
constrained columns, and normalized body expression, and the rotation
singleton's whole shape the same way; a missing, renamed, wrong-contype,
unvalidated, unparseable, or same-name wrong-body constraint is a refusal,
never a pass.

The park guard is the same class one level up: the ``wf_emit_park_guard``
function and trigger were checked by NAME only, so a disabled, replica-only,
rebound-to-noop, AFTER/STATEMENT, wrong-column, or wrong-``WHEN`` guard was
certified while permitting the ``scheduled -> pending`` promotion a bounded
emit must never perform unreserved. The preflight now binds the trigger to
the schema's own zero-argument guard function and validates enablement,
timing, granularity, column event, and ``WHEN`` qualifier against the frozen
migration.

Each control: apply the real folded migration to a fresh schema,
replace one object with a plausible wrong definition, reset the
capability cache (the connection-scoped verdict is a cached fact about
the catalog's SHAPE — a replaced object must re-verify), and
assert the REAL ``verify_emit_capacity_objects`` refuses with the
typed capability error. The positive arm re-asserts the migrated
schema's own definitions pass, so the structured checks cannot drift away
from PostgreSQL's real catalog representation without a red.

The cache's own law is pinned here too: a schema verified at the
irreversible terminal ``bigint`` width serves every later preflight with
no catalog read at all, a schema still in the transitional pre-POST
``smallint`` state re-reads the five carriers on EVERY call, a verdict
belongs to the connection scope that earned it (never to a second pool
or database that shares the schema name), a closed pool leaves no
verdict behind, and the park adoption and marker sweep each preflight
at most once per call.
"""

from __future__ import annotations

import gc
import weakref
from typing import Any, ClassVar
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

from taskq import _json
from taskq._ids import new_base62, new_uuid
from taskq.constants import SMALLINT_MAX
from taskq.migrate import apply_pending
from taskq.workflows._capability import (
    WorkflowWorkerCapabilityError,
    reset_emit_capability_cache,
    verify_emit_capacity_objects,
)
from taskq.workflows._types import (  # Why: the shipped five-carrier statement is the filter, so the read count cannot drift from a reworded copy.
    _MAP_INDEX_SCHEMA_SQL,
    resolve_map_index_domain,
)
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration


async def _fresh_migrated(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    await apply_pending(conn, schema=schema)


async def test_preflight_accepts_the_real_migrated_definitions_exactly(
    pg_dsn: str,
) -> None:
    """The positive arm: the real migration's own object set satisfies the
    structured catalog preflight — any drift against PostgreSQL's real
    catalog representation reds here."""
    schema = "cap4_positive_probe"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        reset_emit_capability_cache(schema)
        wsql = render_workflow_sql(schema)
        await verify_emit_capacity_objects(conn, schema)
        # The cache took the verdict (a second check is the cached path).
        await verify_emit_capacity_objects(conn, schema)
        assert wsql is not None
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.parametrize("target", ["capacity", "rotation"])
async def test_preflight_refuses_a_same_named_non_builtin_column_type(
    pg_dsn: str, target: str
) -> None:
    """A caller schema can define a domain whose catalog name is ``uuid``.

    Capacity and rotation columns must be the built-in types, not merely types
    with matching names. A domain can add its own constraint (here, refusing
    one otherwise valid flow/cursor id), so accepting it certifies a schema
    whose next write can fail after the preflight declared it capable. One
    target per catalog query keeps each namespace guard deletion-sensitive.
    """
    table, column = (
        ("wf_emit_capacity", "flow_id")
        if target == "capacity"
        else ("wf_emit_intent_rotation", "after_flow_id")
    )
    schema = f"cap4_same_named_domain_{target}"
    decoy = f"cap4_same_named_domain_types_{target}"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'CREATE SCHEMA "{decoy}"')
        await conn.execute(
            f'CREATE DOMAIN "{decoy}".uuid AS pg_catalog.uuid '
            "CHECK (VALUE <> '11111111-1111-1111-1111-111111111111'::pg_catalog.uuid)"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".{table} '
            f'ALTER COLUMN {column} TYPE "{decoy}".uuid '
            f'USING {column}::pg_catalog.uuid::"{decoy}".uuid'
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match=rf"{table}\.{column}"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_wrong_same_name_arbiter(pg_dsn: str) -> None:
    """A five-expression arbiter that carries every arbiter NAME but
    drops ``claim_epoch``'s unique enforcement (a COALESCE-wrapped
    ``claim_epoch + 0``) must refuse BEFORE any feature use: the real
    claim's ON CONFLICT would fail 42P10 against it."""
    schema = "cap4_wrong_arbiter"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'DROP INDEX "{schema}".wf_step_ledger_claim_uniq')
        # The COALESCE leg is spelled exactly as the widened arbiter renders
        # it, so the mutant isolates the (claim_epoch + 0) leg alone.
        await conn.execute(
            f'CREATE UNIQUE INDEX wf_step_ledger_claim_uniq ON "{schema}".wf_step_ledger '
            "USING btree (flow_id, step_key, COALESCE(map_index, -1), "
            "attempt, (claim_epoch + 0))"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_step_ledger_claim_uniq"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_the_stale_int4_arbiter_on_a_bigint_identity(
    pg_dsn: str,
) -> None:
    """The botched-widening state: a bigint ``map_index`` whose claim arbiter
    still renders the OLD int4 coercion (a hand-run ALTER that never recreated
    the index). PostgreSQL preserves that expression across ``ALTER TYPE``, so
    the real claim's ON CONFLICT fails 42P10 against it. The width-aware
    preflight must refuse and name the POST file that recreates the arbiter."""
    schema = "cap4_stale_int4_arbiter"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'DROP INDEX "{schema}".wf_step_ledger_claim_uniq')
        await conn.execute(
            f'CREATE UNIQUE INDEX wf_step_ledger_claim_uniq ON "{schema}".wf_step_ledger '
            "USING btree (flow_id, step_key, COALESCE((map_index)::integer, '-1'::integer), "
            "attempt, claim_epoch)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match=r"01\.00\.42_02"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_wrong_same_name_park_index(pg_dsn: str) -> None:
    """A same-name park index over the wrong key columns (every
    substring token present) must refuse — its probe planned a Seq Scan
    on jobs and its candidate fell back to the flow-nodes index."""
    schema = "cap4_wrong_park_idx"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'DROP INDEX "{schema}".jobs_wf_emit_park_idx')
        await conn.execute(
            f'CREATE INDEX jobs_wf_emit_park_idx ON "{schema}".jobs '
            "USING btree (((metadata->>'flow_id')::uuid), created_at, id, step_key) "
            f"WHERE status = 'scheduled'::\"{schema}\".job_status "
            'AND (metadata @> \'{"blocking_reason": "backpressure"}\'::jsonb) '
            'AND (metadata @> \'{"wf_deferral": {"signal": "EmitBackpressure", '
            '"attempt": 0, "consume_budget": false}}\'::jsonb) '
            'AND (metadata @> \'{"wf_emit_backpressure": {"version": 1}}\'::jsonb) '
            "AND (step_key IS NOT NULL) AND (step_key <> '__flow__'::text) "
            "AND (metadata ? 'flow_id'::text)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_wrong_same_name_pending_index(pg_dsn: str) -> None:
    """A same-name pending index over the wrong predicate must refuse."""
    schema = "cap4_wrong_pending_idx"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'DROP INDEX "{schema}".wf_emit_capacity_pending_idx')
        await conn.execute(
            f'CREATE INDEX wf_emit_capacity_pending_idx ON "{schema}".wf_emit_capacity '
            "USING btree (flow_id) WHERE (wake_generation >= 0)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_emit_capacity_pending_idx"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_both_capacity_checks_recreated_as_check_true(
    pg_dsn: str,
) -> None:
    """The executed exploit, on real PostgreSQL: drop both shipped CHECK
    constraints and recreate them under their ORIGINAL names as ``CHECK
    (true)``. A count-of-CHECKs preflight accepted this (two CHECK
    constraints exist), and PostgreSQL then accepted ``bound = 0`` and
    ``wake_generation = 0, handled_generation = 1`` — the
    promotion-ordering invariant gone. The preflight must refuse by name
    and body."""
    schema = "cap4_check_true_pair"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        for name in (
            "wf_emit_capacity_bound_positive",
            "wf_emit_capacity_generations_monotonic",
        ):
            await conn.execute(f'ALTER TABLE "{schema}".wf_emit_capacity DROP CONSTRAINT {name}')
            await conn.execute(
                f'ALTER TABLE "{schema}".wf_emit_capacity ADD CONSTRAINT {name} CHECK (true)'
            )
        # The corruption is real, not hypothetical: the emptied bodies
        # accept exactly the rows the invariants forbid.
        await conn.execute(
            f'INSERT INTO "{schema}".wf_emit_capacity '  # noqa: S608  # Why: fixed test schema identifier; every remaining value is a fixed literal probe of the emptied invariants.
            "(flow_id, bound, wake_generation, handled_generation) "
            "VALUES (gen_random_uuid(), 0, 0, 1)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_emit_capacity_bound_positive"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_semantically_inverted_generation_check(
    pg_dsn: str,
) -> None:
    """The monotonic constraint's body INVERTED (``<=`` — which legalises
    ``handled_generation`` overtaking ``wake_generation``, the exact
    corruption the real constraint forbids) under its own original name
    must refuse: the preflight compares the body, never the count."""
    schema = "cap4_inverted_check"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "DROP CONSTRAINT wf_emit_capacity_generations_monotonic"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_generations_monotonic "
            "CHECK (wake_generation <= handled_generation)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(
            WorkflowWorkerCapabilityError, match="wf_emit_capacity_generations_monotonic"
        ):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_near_miss_bound_check(pg_dsn: str) -> None:
    """The bound constraint's near-miss body (``bound >= 0`` — the one
    difference being the admitted ``bound = 0`` row) must refuse."""
    schema = "cap4_nearmiss_bound"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "DROP CONSTRAINT wf_emit_capacity_bound_positive"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_bound_positive CHECK (bound >= 0)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_emit_capacity_bound_positive"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_renamed_but_correct_bodied_check(pg_dsn: str) -> None:
    """The bound constraint's EXACT body under a DIFFERENT name must
    refuse too — the migration's own object set is named, and a renamed
    constraint is exactly what ``IF NOT EXISTS``-shaped re-application
    would produce against a drifted schema."""
    schema = "cap4_renamed_check"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "DROP CONSTRAINT wf_emit_capacity_bound_positive"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_bound_positive_v2 CHECK (bound > 0)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_emit_capacity_bound_positive"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_unique_constraint_shadowing_a_check_name(
    pg_dsn: str,
) -> None:
    """A dropped CHECK's name is FREE (PostgreSQL requires constraint-name
    uniqueness per table, across types): a UNIQUE constraint reusing
    ``wf_emit_capacity_generations_monotonic`` carries the name, and a
    decoy third CHECK keeps the contype='c' COUNT at two — the count
    preflight accepted exactly this shape (the name matched, the count
    matched) while the invariant was gone. The name-matched body
    comparison refuses it (wrong contype)."""
    schema = "cap4_unique_shadow"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "DROP CONSTRAINT wf_emit_capacity_generations_monotonic"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_generations_monotonic "
            "UNIQUE (wake_generation)"
        )
        # The decoy keeps the CHECK count at two — the count law must
        # not be this control's refuser; the name/contype/body rigour is.
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_decoy CHECK (true)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(
            WorkflowWorkerCapabilityError, match="wf_emit_capacity_generations_monotonic"
        ):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_dropped_capacity_check(pg_dsn: str) -> None:
    """A CHECK dropped and NOT recreated must refuse by name. The decoy
    third CHECK keeps the contype='c' COUNT at two — the count law must
    not be this control's refuser; the missing NAME is."""
    schema = "cap4_dropped_check"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "DROP CONSTRAINT wf_emit_capacity_bound_positive"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_decoy CHECK (true)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_emit_capacity_bound_positive"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_the_rotation_singleton_check_true(pg_dsn: str) -> None:
    """The rotation singleton's own CHECK recreated as ``CHECK (true)``
    admits a second ``id = false`` row beside the singleton — the
    'never grows with run cardinality' law's enforcement gone. The
    singleton shape is validated with the same name+body rigour."""
    schema = "cap4_rotation_check_true"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_intent_rotation '
            "DROP CONSTRAINT wf_emit_intent_rotation_singleton"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_intent_rotation '
            "ADD CONSTRAINT wf_emit_intent_rotation_singleton CHECK (true)"
        )
        # The corruption is real: a second row fits beside the singleton.
        await conn.execute(
            f'INSERT INTO "{schema}".wf_emit_intent_rotation (id) VALUES (false)'  # noqa: S608  # Why: fixed test schema identifier; the remaining value is a fixed literal probe of the emptied singleton invariant.
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(
            WorkflowWorkerCapabilityError, match="wf_emit_intent_rotation_singleton"
        ):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_missing_park_index_with_the_typed_error(
    pg_dsn: str,
) -> None:
    """A schema whose park index is absent (a dropped object / a drifted or
    partially migrated schema) must refuse through the typed capability
    error that names the migration — not leak a raw ``UndefinedTableError``
    from the catalog read: the ``pg_index``/``pg_class``/``pg_namespace``
    lookup's empty row must stay a fail-closed refusal."""
    schema = "cap4_missing_park_idx"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'DROP INDEX "{schema}".jobs_wf_emit_park_idx')
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
            await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_not_valid_capacity_check(pg_dsn: str) -> None:
    """A correctly spelled but unvalidated CHECK does not prove existing rows."""
    schema = "cap4_not_valid_check"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "DROP CONSTRAINT wf_emit_capacity_bound_positive"
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_bound_positive CHECK (bound > 0) NOT VALID"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="not validated"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_primary_key_with_an_extra_column(pg_dsn: str) -> None:
    """The capacity identity is exactly flow_id, not a wider composite key."""
    schema = "cap4_wrong_primary_key"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity DROP CONSTRAINT wf_emit_capacity_pkey'
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_pkey PRIMARY KEY (flow_id, bound)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="PRIMARY KEY"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_deferrable_capacity_primary_key(pg_dsn: str) -> None:
    """A same-column but deferrable PK cannot arbitrate the capacity upsert."""
    schema = "cap4_deferrable_primary_key"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity DROP CONSTRAINT wf_emit_capacity_pkey'
        )
        await conn.execute(
            f'ALTER TABLE "{schema}".wf_emit_capacity '
            "ADD CONSTRAINT wf_emit_capacity_pkey PRIMARY KEY (flow_id) DEFERRABLE"
        )
        with pytest.raises(asyncpg.PostgresError) as excinfo:
            await conn.execute(
                f'INSERT INTO "{schema}".wf_emit_capacity (flow_id, bound) '  # noqa: S608  # Why: fixed test schema identifier; the values are fixed literals.
                "VALUES (gen_random_uuid(), 1) ON CONFLICT (flow_id) DO NOTHING"
            )
        assert excinfo.value.sqlstate == "55000", str(excinfo.value)

        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="deferrable"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_same_key_park_index_with_a_broader_predicate(
    pg_dsn: str,
) -> None:
    """The right keys do not make an over-broad partial index the exact-park index."""
    schema = "cap4_broad_park_predicate"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'DROP INDEX "{schema}".jobs_wf_emit_park_idx')
        await conn.execute(
            f'CREATE INDEX jobs_wf_emit_park_idx ON "{schema}".jobs '
            "USING btree (((metadata->>'flow_id')::uuid), created_at, id) "
            f"WHERE status = 'scheduled'::\"{schema}\".job_status"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_accepts_the_real_definitions_on_the_schema_search_path(
    pg_dsn: str,
) -> None:
    """A correct, fully migrated schema must pass the preflight regardless of
    the connection's ``search_path``. The park index's deparsed predicate casts
    the status literal to the schema's enum type; PostgreSQL renders that cast
    unqualified when the type is visible on ``search_path``
    (``'scheduled'::job_status``) and qualified otherwise
    (``'scheduled'::"<schema>".job_status``), so the exact-definition equality
    refused a schema that has every object. A deployment whose TaskQ schema is
    visible on its connection's search_path — ``TASKQ_SCHEMA_NAME=public`` on
    the default ``"$user", public``, or a role/DSN-level ``search_path``
    naming the schema — hit this on every bounded emit, with a message telling
    the operator to apply a migration they had already applied."""
    schema = "cap4_search_path_visible"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'SET search_path TO "{schema}", public')
        reset_emit_capability_cache(schema)
        await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_accepts_public_schema_on_default_search_path_and_refuses_wrong_park_index(
    pg_dsn: str,
) -> None:
    """A stock ``TASKQ_SCHEMA_NAME=public`` install (no explicit ``SET
    search_path``; PostgreSQL's default ``"$user", public`` makes
    ``public.job_status`` visible) and an empty ``search_path`` must both pass
    the exact preflight, and a wrong same-name park index on ``public`` must
    still be refused while ``public`` is visible on ``search_path``."""
    schema = "public"
    conn = await asyncpg.connect(pg_dsn)
    try:
        default_search_path = await conn.fetchval("SHOW search_path")
        assert "public" in str(default_search_path), (
            f"expected stock search_path to include public, got {default_search_path!r}"
        )
        await _fresh_migrated(conn, schema)

        # Stock default search_path: public.job_status is visible -> unqualified cast.
        reset_emit_capability_cache(schema)
        await verify_emit_capacity_objects(conn, schema)
        assert await conn.fetchval("SHOW search_path") == default_search_path

        # Empty search_path: public.job_status is not visible -> qualified cast.
        await conn.execute("SET search_path TO ''")
        empty_search_path = await conn.fetchval("SHOW search_path")
        reset_emit_capability_cache(schema)
        await verify_emit_capacity_objects(conn, schema)
        assert await conn.fetchval("SHOW search_path") == empty_search_path

        # Strictness under visible search_path: a wrong same-name park index
        # must still be refused when status_visible is true.
        await conn.execute("RESET search_path")
        await conn.execute('DROP INDEX "public".jobs_wf_emit_park_idx')
        await conn.execute(
            'CREATE INDEX jobs_wf_emit_park_idx ON "public".jobs '
            "USING btree (((metadata->>'flow_id')::uuid), created_at, id, step_key) "
            "WHERE status = 'scheduled'::\"public\".job_status "
            'AND (metadata @> \'{"blocking_reason": "backpressure"}\'::jsonb) '
            'AND (metadata @> \'{"wf_deferral": {"signal": "EmitBackpressure", '
            '"attempt": 0, "consume_budget": false}}\'::jsonb) '
            'AND (metadata @> \'{"wf_emit_backpressure": {"version": 1}}\'::jsonb) '
            "AND (step_key IS NOT NULL) AND (step_key <> '__flow__'::text) "
            "AND (metadata ? 'flow_id'::text)"
        )
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute("RESET search_path")
        await conn.execute('DROP SCHEMA IF EXISTS "public" CASCADE')
        await conn.execute('CREATE SCHEMA "public"')
        await conn.close()


async def test_preflight_accepts_a_quoted_schema_and_every_visibility_state(
    pg_dsn: str,
) -> None:
    """Every ``search_path`` visibility state: a mixed-case schema (every schema
    token in the expected deparse needs quoting), reached through a
    ``search_path`` where it is NOT first (``public`` has no ``job_status``,
    so the type is still visible and deparse drops the qualifier), and then a
    same-name type in an earlier schema SHADOWS it (not visible, so deparse
    qualifies). Both are valid migrated installs the exact comparison must
    not falsely refuse."""
    schema = "CapQuotedProbe"
    shadow = "cap_quoted_shadow"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'CREATE SCHEMA "{shadow}"')
        await conn.execute(f"CREATE TYPE \"{shadow}\".job_status AS ENUM ('x')")

        # Visible, but not first on search_path: public has no job_status.
        await conn.execute(f'SET search_path TO public, "{schema}"')
        reset_emit_capability_cache(schema)
        await verify_emit_capacity_objects(conn, schema)

        # Shadowed by the earlier same-name type: not visible -> qualified.
        await conn.execute(f'SET search_path TO "{shadow}", "{schema}", public')
        reset_emit_capability_cache(schema)
        await verify_emit_capacity_objects(conn, schema)
        reset_emit_capability_cache(schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute("RESET search_path")
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'DROP SCHEMA IF EXISTS "{shadow}" CASCADE')
        await conn.close()


#: Every catalog relation the preflight's object-set checks read.
_CAPABILITY_CATALOG_READS: tuple[str, ...] = (
    "information_schema.columns",
    "pg_attribute",
    "pg_constraint",
    "pg_index",
    "pg_proc",
    "pg_trigger",
)


class _RecordingConnection(asyncpg.Connection):
    """A real connection that records every statement executed on it.

    The pins below count actual catalog round trips through the shipped call
    path, so a cache regression reds on server work rather than on an
    implementation detail.
    """

    statements: ClassVar[list[str]] = []

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> str:
        type(self).statements.append(query)
        return await super().execute(query, *args, **kwargs)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        type(self).statements.append(query)
        return await super().fetch(query, *args, **kwargs)

    async def fetchval(self, query: str, *args: Any, **kwargs: Any) -> Any:
        type(self).statements.append(query)
        return await super().fetchval(query, *args, **kwargs)

    async def fetchrow(self, query: str, *args: Any, **kwargs: Any) -> Any:
        type(self).statements.append(query)
        return await super().fetchrow(query, *args, **kwargs)

    @classmethod
    def carrier_reads(cls) -> int:
        """How many five-carrier ``map_index`` catalog reads ran."""
        wanted = _MAP_INDEX_SCHEMA_SQL.strip()
        return sum(1 for statement in cls.statements if statement.strip() == wanted)

    @classmethod
    def capability_reads(cls) -> int:
        """How many catalog reads the capability preflight's object-set checks
        executed (the pool's own connection-reset preamble is not one)."""
        return sum(
            1
            for statement in cls.statements
            if any(read in statement for read in _CAPABILITY_CATALOG_READS)
        )


async def _fresh_pre_post(conn: asyncpg.Connection, schema: str) -> None:
    """A throwaway schema carrying the folded object set at the transitional
    pre-POST (``smallint``) width."""
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    await apply_pending(conn, schema=schema, phase="pre")


async def _map_index_width(conn: asyncpg.Connection, schema: str) -> str:
    return str(
        await conn.fetchval(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = ($1 || '.jobs')::regclass AND attname = 'map_index'",
            f'"{schema}"',
        )
    )


async def test_a_terminal_bigint_schema_serves_repeated_preflights_without_catalog_reads(
    pg_dsn: str,
) -> None:
    """Once a schema is verified at the irreversible terminal ``bigint`` width,
    every later preflight on the same connection is served from the cache: the
    bounded run's step terminals and emit pages pay no catalog read at all.

    The width premise is asserted first: the short-circuit is legal only
    because no further widening of an all-``bigint`` carrier set exists.
    """
    schema = "cap_cache_bigint_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    conn: _RecordingConnection | None = None
    try:
        await _fresh_migrated(admin, schema)
        assert await _map_index_width(admin, schema) == "bigint"
        reset_emit_capability_cache(schema)
        _RecordingConnection.statements.clear()
        conn = await asyncpg.connect(pg_dsn, connection_class=_RecordingConnection)

        await verify_emit_capacity_objects(conn, schema)
        assert _RecordingConnection.carrier_reads() == 1, (
            "the five map_index carriers were read more than once"
        )
        first_call = _RecordingConnection.capability_reads()
        for _ in range(4):
            await verify_emit_capacity_objects(conn, schema)
        assert _RecordingConnection.carrier_reads() == 1, (
            "the five map_index carriers were read more than once"
        )
        assert _RecordingConnection.capability_reads() == first_call, (
            "a later preflight on a terminal-bigint schema executed catalog work "
            "instead of being served from the cache"
        )
    finally:
        reset_emit_capability_cache(schema)
        if conn is not None:
            await conn.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


async def test_a_pre_post_schema_rechecks_the_five_carriers_on_every_preflight(
    pg_dsn: str,
) -> None:
    """A transitional pre-POST (``smallint``) schema keeps its live widening
    detection: every preflight re-reads the five carriers, so an external
    widening or a partial widening refuses immediately (the refusal itself is
    pinned by ``test_wf_identity_717_capability_activation``)."""
    schema = "cap_cache_smallint_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    conn: _RecordingConnection | None = None
    try:
        await _fresh_pre_post(admin, schema)
        assert await _map_index_width(admin, schema) == "smallint"
        reset_emit_capability_cache(schema)
        _RecordingConnection.statements.clear()
        conn = await asyncpg.connect(pg_dsn, connection_class=_RecordingConnection)

        for _ in range(3):
            await verify_emit_capacity_objects(conn, schema)
        assert _RecordingConnection.carrier_reads() == 3, (
            "a pre-POST schema served a preflight without re-reading the five map_index carriers"
        )
    finally:
        reset_emit_capability_cache(schema)
        if conn is not None:
            await conn.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


async def test_a_verified_scope_never_answers_for_another_database_with_the_same_schema_name(
    pg_dsn: str,
) -> None:
    """A verdict belongs to the connection scope that earned it.

    Two separate databases carry the identical migrated schema under the same
    name (a plausible test/prod pairing: ``public``). Verifying one — and
    serving its repeat check from the cache — must not let the other bypass
    its own check: a dropped emit object there still fails closed with the
    typed capability refusal before any write.
    """
    schema = "cap_scope_probe"
    suffix = new_base62(10, precision="random").lower()
    db_a = f"taskq_cap_scope_a_{suffix}"
    db_b = f"taskq_cap_scope_b_{suffix}"
    parts = urlsplit(pg_dsn)
    dsn_a = urlunsplit(parts._replace(path=f"/{db_a}"))
    dsn_b = urlunsplit(parts._replace(path=f"/{db_b}"))
    admin = await asyncpg.connect(pg_dsn)
    pool_a: asyncpg.Pool | None = None
    conn_b: _RecordingConnection | None = None
    setup: asyncpg.Connection | None = None
    try:
        await admin.execute(f'CREATE DATABASE "{db_a}" TEMPLATE template0')
        setup = await asyncpg.connect(dsn_a)
        await setup.execute(f'CREATE SCHEMA "{schema}"')
        await apply_pending(setup, schema=schema)
        await setup.close()
        setup = None
        # Cloning guarantees both databases carry the byte-identical schema.
        await admin.execute(f'CREATE DATABASE "{db_b}" TEMPLATE "{db_a}"')
        reset_emit_capability_cache(schema)

        pool_a = await asyncpg.create_pool(
            dsn_a, min_size=1, max_size=1, connection_class=_RecordingConnection
        )
        _RecordingConnection.statements.clear()
        async with pool_a.acquire() as conn_a:
            await verify_emit_capacity_objects(conn_a, schema)
            first_call = _RecordingConnection.capability_reads()
            # Premise: the repeat check is served from THIS pool's scope.
            await verify_emit_capacity_objects(conn_a, schema)
        assert _RecordingConnection.carrier_reads() == 1, (
            "the five map_index carriers were read more than once"
        )
        assert _RecordingConnection.capability_reads() == first_call

        conn_b = await asyncpg.connect(dsn_b, connection_class=_RecordingConnection)
        await conn_b.execute(f'DROP INDEX "{schema}".jobs_wf_emit_park_idx')
        _RecordingConnection.statements.clear()
        with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
            await verify_emit_capacity_objects(conn_b, schema)
        assert _RecordingConnection.carrier_reads() == 1, (
            "the five map_index carriers were read more than once"
        )
    finally:
        reset_emit_capability_cache(schema)
        if setup is not None:
            await setup.close()
        if conn_b is not None:
            await conn_b.close()
        if pool_a is not None:
            await pool_a.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{db_b}" WITH (FORCE)')
        await admin.execute(f'DROP DATABASE IF EXISTS "{db_a}" WITH (FORCE)')
        await admin.close()


async def test_a_closed_pool_leaves_no_cached_verdict_behind(pg_dsn: str) -> None:
    """The cache is not a leak: a verdict is keyed on the physical connection
    behind a pool checkout, and closing the pool releases the entry instead of
    retaining a dead scope across credential reloads."""
    from taskq.workflows import _capability

    schema = "cap_cache_release_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    pool: asyncpg.Pool | None = None
    try:
        await _fresh_migrated(admin, schema)
        reset_emit_capability_cache(schema)
        pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)
        async with pool.acquire() as conn:
            await verify_emit_capacity_objects(conn, schema)
            # The scope the entry is keyed on: the pool's physical connection.
            scope = conn._con  # pyright: ignore[reportPrivateUsage]  # Why: asyncpg exposes no public handle on the connection a pool proxy wraps.
        assert scope in _capability._EMIT_OBJECTS_OK, (  # pyright: ignore[reportPrivateUsage]
            "the verified pool cached no verdict for its connection scope"
        )
        released = weakref.ref(scope)
        del conn, scope
        await pool.close()
        pool = None
        gc.collect()
        assert released() is None, (
            "the closed pool's physical connection is still referenced, so its "
            "cached capability verdict can never be released"
        )
        assert not any(
            schema in verdicts
            for verdicts in _capability._EMIT_OBJECTS_OK.values()  # pyright: ignore[reportPrivateUsage]
        ), "a closed pool's cached capability verdict outlived its scope"
    finally:
        reset_emit_capability_cache(schema)
        if pool is not None:
            await pool.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


async def test_the_park_adoption_preflights_once_per_call(pg_dsn: str) -> None:
    """The park seat's ADOPT/LOCK phase preflights at most once per call.

    On a pre-POST schema every preflight really is a five-carrier catalog read,
    so a duplicated back-to-back check is visible instead of hiding behind the
    cache: the call performs exactly one.
    """
    from taskq.workflows._emit import adopt_and_lock_emit_intent
    from tests._wf_fixtures import seed_flow

    schema = "cap_park_once_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    conn: _RecordingConnection | None = None
    try:
        await _fresh_pre_post(admin, schema)
        reset_emit_capability_cache(schema)
        flow = await seed_flow(admin, schema)
        _RecordingConnection.statements.clear()
        conn = await asyncpg.connect(pg_dsn, connection_class=_RecordingConnection)

        facts = await adopt_and_lock_emit_intent(
            conn, render_workflow_sql(schema), flow_id=flow, bound=4
        )
        assert facts == (4, 0, 0), facts
        assert (
            await admin.fetchval(
                f'SELECT bound FROM "{schema}".wf_emit_capacity WHERE bound = 4'  # noqa: S608  # Why: test-generated schema identifier; the bound is a fixed literal.
            )
            == 4
        )
        assert _RecordingConnection.carrier_reads() == 1, (
            "the park adoption ran the capability preflight more than once"
        )
    finally:
        reset_emit_capability_cache(schema)
        if conn is not None:
            await conn.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


async def test_the_marker_sweep_preflights_once_per_repaired_flow(pg_dsn: str) -> None:
    """A marker repair preflights once: the bound adoption's check is the one
    the threshold event that follows in the same transaction reuses.

    On a pre-POST schema both verifications would each cost a five-carrier
    catalog read, so the duplicate is observable rather than masked by the
    cache.
    """
    from taskq.workflows._emit import _SWEEP_CURSORS, sweep_emit_markers
    from tests.test_wf_capacity_retention_and_reads import (  # pyright: ignore[reportPrivateUsage]  # Why: one marker seeder for the sweep's own selection shape; a second copy would drift from the sweep's fixtures.
        _seed_marked_flow,
    )

    schema = "cap_sweep_once_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    pool: asyncpg.Pool | None = None
    try:
        await _fresh_pre_post(admin, schema)
        reset_emit_capability_cache(schema)
        await _seed_marked_flow(admin, schema)
        _SWEEP_CURSORS.pop(schema, None)
        _RecordingConnection.statements.clear()
        pool = await asyncpg.create_pool(
            pg_dsn, min_size=1, max_size=1, connection_class=_RecordingConnection
        )

        repaired = await sweep_emit_markers(pool, render_workflow_sql(schema))
        assert repaired == 1, repaired
        assert _RecordingConnection.carrier_reads() == 1, (
            "the marker sweep ran the capability preflight more than once for one repaired flow"
        )
    finally:
        reset_emit_capability_cache(schema)
        _SWEEP_CURSORS.pop(schema, None)
        if pool is not None:
            await pool.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


@pytest.mark.parametrize("reset_mode", ["schema", "all"])
async def test_resetting_a_cached_terminal_verdict_forces_a_catalog_reread(
    pg_dsn: str, reset_mode: str
) -> None:
    """The reset hook keeps its meaning now that a terminal-``bigint`` schema
    is served from the cache: after a cached verdict and an object replaced
    underneath it, the next preflight must re-read the catalogs and refuse.

    Without the reset the stale OK stands (the cache is a fact about the
    catalog's SHAPE, invalidated by this hook); with it — the maintenance and
    migration paths' own re-check — the dropped object is found.
    """
    schema = "cap_reset_" + new_base62(8, precision="random").lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await verify_emit_capacity_objects(conn, schema)
        await conn.execute(f'DROP INDEX "{schema}".jobs_wf_emit_park_idx')
        if reset_mode == "all":
            reset_emit_capability_cache(None)
        else:
            reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_repeated_bounded_emit_pages_read_the_catalog_once_per_connection_scope(
    pg_dsn: str,
) -> None:
    """The headline cost the cache removes: a bounded source's pages each run
    the bounded-emit capability preflight, and on a migrated (``bigint``) schema
    only the first page of a connection scope touches the catalogs.

    The pages are real ``emit_batch`` calls against real PostgreSQL; three
    pages commit six children through one pooled connection.
    """
    from taskq.workflows._emit import emit_batch
    from taskq.workflows._types import EmitChild
    from tests._wf_fixtures import claim_view, seed_flow, seed_running_node

    schema = "cap_cache_pages_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    pool: asyncpg.Pool | None = None
    try:
        await _fresh_migrated(admin, schema)
        assert await _map_index_width(admin, schema) == "bigint"
        reset_emit_capability_cache(schema)
        wsql = render_workflow_sql(schema)
        flow = await seed_flow(admin, schema)
        source = await seed_running_node(admin, schema, flow, step_key="source")
        worker, attempt, epoch = await claim_view(admin, schema, source)
        pool = await asyncpg.create_pool(
            pg_dsn, min_size=1, max_size=1, connection_class=_RecordingConnection
        )
        _RecordingConnection.statements.clear()

        for page in range(3):
            children = [
                EmitChild(
                    step_key="record",
                    actor="wf",
                    queue="default",
                    payload={"record": page * 2 + index},
                    trace_id=f"page{page}-record{index}",
                    map_index=page * 2 + index,
                )
                for index in range(2)
            ]
            await emit_batch(
                pool,
                wsql,
                flow_id=flow,
                source_id=source,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=children,
                cursor={"page": page},
                max_in_flight=8,
            )
            assert _RecordingConnection.carrier_reads() == 1, (
                f"page {page} re-read the five map_index carriers"
            )
        assert (
            await admin.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE parent_id = $1',  # noqa: S608  # Why: test-generated schema identifier; the parent id is $1-bound.
                source,
            )
            == 6
        )
    finally:
        reset_emit_capability_cache(schema)
        if pool is not None:
            await pool.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


async def test_repeated_bounded_terminal_events_read_the_catalog_once_per_connection_scope(
    pg_dsn: str,
) -> None:
    """The terminal path, not just a direct preflight call, reuses the verdict.

    Two real bounded terminal transactions share one pooled physical
    connection. The first terminal pays the five-carrier read; the second must
    not pay it again, while both terminal writes still commit.
    """
    from taskq.workflows._emit import ensure_emit_capacity
    from taskq.workflows.engine import finalize_node
    from tests._wf_fixtures import (
        claim_view,
        seed_flow,
        seed_ledger_claim,
        seed_running_node,
    )

    schema = "cap_cache_terminals_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    pool: asyncpg.Pool | None = None
    try:
        await _fresh_migrated(admin, schema)
        reset_emit_capability_cache(schema)
        wsql = render_workflow_sql(schema)
        flow = await seed_flow(admin, schema)
        await ensure_emit_capacity(admin, wsql, flow_id=flow, bound=8)
        nodes = [
            await seed_running_node(admin, schema, flow, step_key=step_key)
            for step_key in ("first", "second")
        ]
        claims = [await claim_view(admin, schema, node) for node in nodes]
        ledger = [
            await seed_ledger_claim(
                admin,
                schema,
                flow_id=flow,
                job_id=node,
                step_key=step_key,
                attempt=claim[1],
                epoch=claim[2],
            )
            for node, step_key, claim in zip(nodes, ("first", "second"), claims, strict=True)
        ]
        pool = await asyncpg.create_pool(
            pg_dsn, min_size=1, max_size=1, connection_class=_RecordingConnection
        )
        _RecordingConnection.statements.clear()

        for node, step_key, claim, claim_ledger in zip(
            nodes, ("first", "second"), claims, ledger, strict=True
        ):
            worker, attempt, epoch = claim
            ledger_id, claimed_at = claim_ledger
            result = await finalize_node(
                pool,
                wsql,
                flow_id=flow,
                job_id=node,
                step_key=step_key,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                outcome="succeeded",
                result={"step": step_key},
                ledger_id=ledger_id,
                ledger_claimed_at=claimed_at,
                emit_capacity=True,
            )
            assert result.applied is True
            assert _RecordingConnection.carrier_reads() == 1, (
                f"terminal {step_key} re-read the five map_index carriers"
            )
        assert (
            await admin.fetchval(
                f"SELECT count(*) FROM \"{schema}\".jobs WHERE id = ANY($1) AND status = 'succeeded'",  # noqa: S608  # Why: test-generated schema identifier; node ids are $1-bound and status is a fixed literal.
                nodes,
            )
            == 2
        )
    finally:
        reset_emit_capability_cache(schema)
        if pool is not None:
            await pool.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


async def test_carrier_width_note_invalidates_a_verdict_on_another_database(
    pg_dsn: str,
) -> None:
    """A live width note invalidates matching verdicts on every scope.

    The two databases legitimately have different carrier widths. The live
    smallint read on the second database must invalidate the first database's
    cached bigint verdict; otherwise dropping an object on the first database
    would be hidden by its terminal fast path.
    """
    schema = "cap_note_scope"
    suffix = new_base62(10, precision="random").lower()
    db_a = f"taskq_cap_note_a_{suffix}"
    db_b = f"taskq_cap_note_b_{suffix}"
    parts = urlsplit(pg_dsn)
    dsn_a = urlunsplit(parts._replace(path=f"/{db_a}"))
    dsn_b = urlunsplit(parts._replace(path=f"/{db_b}"))
    admin = await asyncpg.connect(pg_dsn)
    first: _RecordingConnection | None = None
    second: asyncpg.Connection | None = None
    setup: asyncpg.Connection | None = None
    try:
        await admin.execute(f'CREATE DATABASE "{db_a}" TEMPLATE template0')
        setup = await asyncpg.connect(dsn_a)
        await setup.execute(f'CREATE SCHEMA "{schema}"')
        await apply_pending(setup, schema=schema)
        await setup.close()
        setup = None
        await admin.execute(f'CREATE DATABASE "{db_b}" TEMPLATE template0')
        setup = await asyncpg.connect(dsn_b)
        await setup.execute(f'CREATE SCHEMA "{schema}"')
        await apply_pending(setup, schema=schema, phase="pre")
        await setup.close()
        setup = None

        reset_emit_capability_cache(schema)
        first = await asyncpg.connect(dsn_a, connection_class=_RecordingConnection)
        await verify_emit_capacity_objects(first, schema)
        second = await asyncpg.connect(dsn_b)
        assert await resolve_map_index_domain(second, schema) == SMALLINT_MAX

        await first.execute(f'DROP INDEX "{schema}".jobs_wf_emit_park_idx')
        _RecordingConnection.statements.clear()
        with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
            await verify_emit_capacity_objects(first, schema)
        assert _RecordingConnection.carrier_reads() == 1, (
            "the cross-scope width note left the terminal verdict cached"
        )
    finally:
        reset_emit_capability_cache(schema)
        if setup is not None:
            await setup.close()
        if second is not None:
            await second.close()
        if first is not None:
            await first.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{db_b}" WITH (FORCE)')
        await admin.execute(f'DROP DATABASE IF EXISTS "{db_a}" WITH (FORCE)')
        await admin.close()


async def test_schema_reset_invalidates_every_connection_scope(pg_dsn: str) -> None:
    """A schema reset reaches every physical connection that cached it.

    Both connections first prove that their terminal verdicts are cached. After
    an object is dropped, one schema-scoped reset must make both connections
    re-read and refuse; clearing only the most recently used scope would leave
    the other one fail-open.
    """
    schema = "cap_reset_scopes_" + new_base62(8, precision="random").lower()
    admin = await asyncpg.connect(pg_dsn)
    first: _RecordingConnection | None = None
    second: _RecordingConnection | None = None
    try:
        await _fresh_migrated(admin, schema)
        reset_emit_capability_cache(schema)
        first = await asyncpg.connect(pg_dsn, connection_class=_RecordingConnection)
        second = await asyncpg.connect(pg_dsn, connection_class=_RecordingConnection)
        await verify_emit_capacity_objects(first, schema)
        await verify_emit_capacity_objects(second, schema)
        _RecordingConnection.statements.clear()
        await verify_emit_capacity_objects(first, schema)
        await verify_emit_capacity_objects(second, schema)
        assert _RecordingConnection.carrier_reads() == 0, (
            "the two connection scopes did not both retain their terminal verdict"
        )

        await admin.execute(f'DROP INDEX "{schema}".jobs_wf_emit_park_idx')
        reset_emit_capability_cache(schema)
        for conn in (first, second):
            with pytest.raises(WorkflowWorkerCapabilityError, match="jobs_wf_emit_park_idx"):
                await verify_emit_capacity_objects(conn, schema)
        assert _RecordingConnection.carrier_reads() == 2, (
            "schema reset did not force both connection scopes to re-read the carriers"
        )
    finally:
        reset_emit_capability_cache(schema)
        if first is not None:
            await first.close()
        if second is not None:
            await second.close()
        await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin.close()


async def _seed_exact_parked_job(conn: asyncpg.Connection, schema: str) -> str:
    """Insert an exact-parked ``scheduled`` workflow source row and return its id."""
    park_id = str(new_uuid())
    flow_id = str(new_uuid())
    metadata = _json.dumps_str(
        {
            "flow_id": flow_id,
            "blocking_reason": "backpressure",
            "wf_deferral": {
                "signal": "EmitBackpressure",
                "consume_budget": False,
                "attempt": 0,
            },
            "wf_emit_backpressure": {"version": 1, "page_width": 1, "bound": 2},
        }
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: test-local schema identifier; all row values are $N-bound or fixed literals.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, "
        "step_key, metadata, scheduled_at, fairness_key) "
        "VALUES ($1, 'a', 'q', '{}', 'scheduled', 3, 'transient', 'src', "
        "$2::jsonb, clock_timestamp(), $3)",
        park_id,
        metadata,
        flow_id,
    )
    return park_id


async def test_preflight_refuses_a_disabled_park_guard_trigger(pg_dsn: str) -> None:
    """A disabled ``wf_emit_park_guard`` trigger still exists in ``pg_trigger``
    under the expected name, yet allows a bare ``scheduled -> pending`` update
    on an exact parked source without a winning reservation. Preflight must
    refuse rather than certify a disabled guard."""
    schema = "cap4_disabled_park_guard"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        park_id = await _seed_exact_parked_job(conn, schema)

        # Premise: the migrated trigger actively blocks an unreserved transition.
        with pytest.raises(asyncpg.PostgresError) as excinfo:
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET status = 'pending' WHERE id = $1",  # noqa: S608  # Why: fixed test schema identifier; row id is $1-bound.
                park_id,
            )
        assert excinfo.value.sqlstate == "WF002"

        await conn.execute(f'ALTER TABLE "{schema}".jobs DISABLE TRIGGER wf_emit_park_guard')
        # The corruption is real: disabling the guard allows the forbidden transition.
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'pending' WHERE id = $1",  # noqa: S608  # Why: fixed test schema identifier; row id is $1-bound.
            park_id,
        )
        assert (
            await conn.fetchval(
                f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixed test schema identifier; row id is $1-bound.
                park_id,
            )
            == "pending"
        )

        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_emit_park_guard"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_refuses_a_park_guard_trigger_rebound_to_noop(
    pg_dsn: str,
) -> None:
    """Recreating ``wf_emit_park_guard`` with the same trigger name and event
    clauses but bound to a no-op function (while leaving ``wf_emit_park_guard()``
    present in ``pg_proc``) satisfies independent name-only queries yet permits
    the forbidden ``scheduled -> pending`` update. Preflight must verify
    ``tgfoid`` binds directly to the schema's checked ``wf_emit_park_guard()``."""
    schema = "cap4_rebound_park_guard"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        park_id = await _seed_exact_parked_job(conn, schema)

        await conn.execute(
            f'CREATE FUNCTION "{schema}".wf_emit_park_noop() RETURNS pg_catalog.trigger '
            "LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$"
        )
        await conn.execute(f'DROP TRIGGER wf_emit_park_guard ON "{schema}".jobs')
        await conn.execute(
            f'CREATE TRIGGER wf_emit_park_guard BEFORE UPDATE OF status ON "{schema}".jobs '
            "FOR EACH ROW WHEN (OLD.status = 'scheduled' AND NEW.status = 'pending') "
            f'EXECUTE FUNCTION "{schema}".wf_emit_park_noop()'
        )
        # The corruption is real: the rebound trigger lets the bare promotion through.
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'pending' WHERE id = $1",  # noqa: S608  # Why: fixed test schema identifier; row id is $1-bound.
            park_id,
        )
        assert (
            await conn.fetchval(
                f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixed test schema identifier; row id is $1-bound.
                park_id,
            )
            == "pending"
        )

        reset_emit_capability_cache(schema)
        with pytest.raises(
            WorkflowWorkerCapabilityError, match=r"wf_emit_park_guard.*wf_emit_park_noop"
        ):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.parametrize(
    ("variant", "ddl_template"),
    [
        pytest.param(
            "enable_replica",
            'ALTER TABLE "{schema}".jobs ENABLE REPLICA TRIGGER wf_emit_park_guard',
            id="enable_replica",
        ),
        pytest.param(
            "enable_always",
            'ALTER TABLE "{schema}".jobs ENABLE ALWAYS TRIGGER wf_emit_park_guard',
            id="enable_always",
        ),
        pytest.param(
            "after_update",
            'CREATE TRIGGER wf_emit_park_guard AFTER UPDATE OF status ON "{schema}".jobs '
            "FOR EACH ROW WHEN (OLD.status = 'scheduled' AND NEW.status = 'pending') "
            'EXECUTE FUNCTION "{schema}".wf_emit_park_guard()',
            id="after_update",
        ),
        pytest.param(
            "for_each_statement",
            'CREATE TRIGGER wf_emit_park_guard BEFORE UPDATE OF status ON "{schema}".jobs '
            'FOR EACH STATEMENT EXECUTE FUNCTION "{schema}".wf_emit_park_guard()',
            id="for_each_statement",
        ),
        pytest.param(
            "wrong_column",
            'CREATE TRIGGER wf_emit_park_guard BEFORE UPDATE OF queue ON "{schema}".jobs '
            "FOR EACH ROW WHEN (OLD.status = 'scheduled' AND NEW.status = 'pending') "
            'EXECUTE FUNCTION "{schema}".wf_emit_park_guard()',
            id="wrong_column",
        ),
        pytest.param(
            "unscoped_update",
            'CREATE TRIGGER wf_emit_park_guard BEFORE UPDATE ON "{schema}".jobs '
            "FOR EACH ROW WHEN (OLD.status = 'scheduled' AND NEW.status = 'pending') "
            'EXECUTE FUNCTION "{schema}".wf_emit_park_guard()',
            id="unscoped_update",
        ),
        pytest.param(
            "wrong_when_qual",
            'CREATE TRIGGER wf_emit_park_guard BEFORE UPDATE OF status ON "{schema}".jobs '
            "FOR EACH ROW WHEN (OLD.status = 'pending' AND NEW.status = 'scheduled') "
            'EXECUTE FUNCTION "{schema}".wf_emit_park_guard()',
            id="wrong_when_qual",
        ),
        pytest.param(
            "no_when_qual",
            'CREATE TRIGGER wf_emit_park_guard BEFORE UPDATE OF status ON "{schema}".jobs '
            'FOR EACH ROW EXECUTE FUNCTION "{schema}".wf_emit_park_guard()',
            id="no_when_qual",
        ),
    ],
)
async def test_preflight_refuses_a_park_guard_trigger_with_wrong_contract(
    pg_dsn: str, variant: str, ddl_template: str
) -> None:
    """Every clause of the frozen ``wf_emit_park_guard`` trigger contract —
    origin-enabled state, BEFORE/ROW/UPDATE timing and granularity, ``OF status``
    column event, and ``OLD.status = 'scheduled' AND NEW.status = 'pending'``
    qualifier — must be validated structurally by preflight."""
    schema = f"cap4_park_guard_{variant}"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        if variant not in {"enable_replica", "enable_always"}:
            await conn.execute(f'DROP TRIGGER wf_emit_park_guard ON "{schema}".jobs')
        await conn.execute(ddl_template.format(schema=schema))
        reset_emit_capability_cache(schema)
        with pytest.raises(WorkflowWorkerCapabilityError, match="wf_emit_park_guard"):
            await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_preflight_accepts_park_guard_with_commuted_when_operands(pg_dsn: str) -> None:
    """Equivalent operand and conjunction ordering must not false-refuse a guard."""
    schema = "cap4_park_guard_commuted_when"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _fresh_migrated(conn, schema)
        await conn.execute(f'DROP TRIGGER wf_emit_park_guard ON "{schema}".jobs')
        await conn.execute(
            f'CREATE TRIGGER wf_emit_park_guard BEFORE UPDATE OF status ON "{schema}".jobs '
            "FOR EACH ROW WHEN ('pending' = NEW.status AND 'scheduled' = OLD.status) "
            f'EXECUTE FUNCTION "{schema}".wf_emit_park_guard()'
        )
        park_id = await _seed_exact_parked_job(conn, schema)
        with pytest.raises(asyncpg.PostgresError) as excinfo:
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET status = 'pending' WHERE id = $1",  # noqa: S608  # Why: fixed test schema identifier; row id is $1-bound.
                park_id,
            )
        assert excinfo.value.sqlstate == "WF002"

        reset_emit_capability_cache(schema)
        await verify_emit_capacity_objects(conn, schema)
    finally:
        reset_emit_capability_cache(schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
