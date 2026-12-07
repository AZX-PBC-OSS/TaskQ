"""Behaviour of the public template-database helper against real PostgreSQL.

The suite drives ``taskq.testing.template`` through its public entry points
against real engines: a shared PostgreSQL 18 container for the lifecycle,
fingerprint, concurrency, crash-recovery, DSN and guard contracts; dedicated
disposable containers for cluster-level role changes and for TimescaleDB.

Databases created on the shared cluster are registered with the ``templates``
fixture and dropped at module teardown, so an externally provisioned cluster
(``TASKQ_TEST_PG_DSN``) does not accumulate them. Their names carry the
suite's run token, so concurrent invocations and parallel workers sharing one
cluster can never derive, clone from, or drop each other's databases - and
never a persistent downstream ``tq_tpl_*`` template.

The role and TimescaleDB tests keep fixed names: each runs against a
container this module creates and owns, which no other process can reach.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import re
import subprocess
import sys
import textwrap
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import pytest
import pytest_asyncio
import structlog

from taskq.migrate import Phase
from taskq.testing import pg as testing_pg
from taskq.testing import template as template_module
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.fixtures import RUN_TOKEN_ENV_VAR, run_isolation_token
from taskq.testing.template import (
    DEFAULT_TEMPLATE_PREFIX,
    clone_scratch_db,
    create_migrated_scratch_db,
    drop_scratch_db,
    drop_template_db,
    ensure_migrated_template_db,
    migration_fingerprint,
    template_db_name,
)
from tests._ns_patch import patch_ns

pytestmark = pytest.mark.integration

_REPO_ROOT = Path(__file__).resolve().parent.parent

_POSTGRES_IMAGE = "postgres:18-alpine"
_TIMESCALE_IMAGE_DEFAULT = "timescale/timescaledb:2.32.1-pg18"
_TIMESCALE_IMAGE = os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or _TIMESCALE_IMAGE_DEFAULT

#: A syntactically valid URI that nothing ever dials: validation tests
#: monkeypatch ``asyncpg.connect`` to fail if a connection is attempted.
_NEVER_DIALED_DSN = "postgresql://taskq:taskq@127.0.0.1:1/taskq"

_HEX_64 = re.compile(r"\A[0-9a-f]{64}\Z")
_PG_IDENTIFIER = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")

#: Hex chars of the run token qualifying every database name built here.
_RUN_TOKEN_CHARS = 8


# ── Run-scoped database names ────────────────────────────────────────────


def _run_token() -> str:
    """Short hex label of this invocation's and xdist worker's namespace.

    ``run_isolation_token`` is the suite's established seam: the invocation's
    basetemp path, which is distinct per concurrent invocation and per worker.
    """
    return hashlib.sha256(run_isolation_token().encode("utf-8")).hexdigest()[:_RUN_TOKEN_CHARS]


def _template_prefix() -> str:
    """Prefix of every template this module builds on a shared cluster."""
    return f"tq_tmpl_{_run_token()}_"


def _template_name(
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    extra_fingerprint: str = "",
    phase: Phase | None = None,
    base_template: str = "template0",
) -> str:
    """Run-scoped name of the template for these inputs."""
    return template_db_name(
        schema=schema,
        seed_default_actors=seed_default_actors,
        prefix=_template_prefix(),
        extra_fingerprint=extra_fingerprint,
        phase=phase,
        base_template=base_template,
    )


def _scratch_name(label: str) -> str:
    """Run-scoped scratch database name for *label*."""
    return f"tq_scratch_{_run_token()}_{label}"


async def _ensure_template(admin_dsn: str, **kwargs: Any) -> str:
    """Ensure this run's template for these inputs, never a persistent one."""
    return await ensure_migrated_template_db(admin_dsn, prefix=_template_prefix(), **kwargs)


async def _clone_scratch(admin_dsn: str, db_name: str, **kwargs: Any) -> str:
    """Clone this run's template into ``db_name`` and return its DSN."""
    return await create_migrated_scratch_db(
        admin_dsn, db_name, template_prefix=_template_prefix(), **kwargs
    )


async def _drop_template(admin_dsn: str, tpl_db: str) -> None:
    """Drop one of this run's templates, refusing any other prefix."""
    await drop_template_db(admin_dsn, tpl_db, expected_prefix=_template_prefix())


# ── Fixtures and helpers ─────────────────────────────────────────────────


@dataclass
class _TemplateHarness:
    """Creates template/scratch databases and guarantees their teardown."""

    admin_dsn: str
    templates: list[str] = field(default_factory=list)
    scratch: list[str] = field(default_factory=list)

    async def ensure(self, **kwargs: Any) -> str:
        name = await _ensure_template(self.admin_dsn, **kwargs)
        if name not in self.templates:
            self.templates.append(name)
        return name

    async def clone(self, db_name: str, **kwargs: Any) -> str:
        # Why: the harness owns this name, so a leftover from a crashed run on
        # an externally provisioned cluster is cleared before the create; the
        # helper's fail-closed duplicate refusal stays covered by the test that
        # creates a target twice through the public API.
        await drop_scratch_db(self.admin_dsn, db_name)
        dsn = await _clone_scratch(self.admin_dsn, db_name, **kwargs)
        self.scratch.append(db_name)
        return dsn

    async def clone_from_template(self, db_name: str, *, template_db: str, **kwargs: Any) -> str:
        """Clone an already-sealed template directly, registering its teardown."""
        await drop_scratch_db(self.admin_dsn, db_name)
        dsn = await clone_scratch_db(
            self.admin_dsn,
            db_name,
            template_db=template_db,
            template_prefix=_template_prefix(),
            **kwargs,
        )
        self.scratch.append(db_name)
        return dsn

    async def drop_scratch(self, db_name: str) -> None:
        await drop_scratch_db(self.admin_dsn, db_name)
        with contextlib.suppress(ValueError):
            self.scratch.remove(db_name)

    async def cleanup(self) -> None:
        for db_name in reversed(self.scratch):
            await drop_scratch_db(self.admin_dsn, db_name)
        for tpl_db in reversed(self.templates):
            await _drop_template(self.admin_dsn, tpl_db)


@pytest_asyncio.fixture(scope="module")
async def templates(pg_dsn: str) -> AsyncIterator[_TemplateHarness]:
    harness = _TemplateHarness(admin_dsn=pg_dsn)
    try:
        yield harness
    finally:
        await harness.cleanup()


@pytest.fixture
def forbid_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the test if validation opens a database connection."""

    async def _refuse(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("validation must fail before a database connection is opened")

    monkeypatch.setattr(asyncpg, "connect", _refuse)


async def _execute(admin_dsn: str, *statements: str) -> None:
    conn = await asyncpg.connect(admin_dsn)
    try:
        for statement in statements:
            await conn.execute(statement)
    finally:
        await conn.close()


async def _create_database(admin_dsn: str, db_name: str, *, template: str = "template0") -> None:
    statement = f'CREATE DATABASE "{db_name}" WITH TEMPLATE "{template}"'
    await _execute(admin_dsn, statement)


async def _fetchval(admin_dsn: str, query: str, *args: object) -> Any:
    conn = await asyncpg.connect(admin_dsn)
    try:
        return await conn.fetchval(query, *args)
    finally:
        await conn.close()


async def _session_count(dsn: str) -> int:
    """Sessions attached to ``dsn``'s own database, including this query's."""
    conn = await asyncpg.connect(dsn)
    try:
        return int(
            await conn.fetchval(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity "
                "WHERE datname = current_database()"
            )
        )
    finally:
        await conn.close()


async def _template_state(admin_dsn: str, db_name: str) -> asyncpg.Record | None:
    conn = await asyncpg.connect(admin_dsn)
    try:
        return await conn.fetchrow(
            "SELECT oid, datistemplate, datallowconn FROM pg_database WHERE datname = $1",
            db_name,
        )
    finally:
        await conn.close()


async def _migration_keys(dsn: str, schema: str) -> set[str]:
    """Ledger keys recorded in ``{schema}.schema_migrations`` of ``dsn``."""
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(
            f'SELECT version FROM "{schema}".schema_migrations'  # noqa: S608  # Why: schema is a fixture-owned validated identifier, no external input.
        )
        return {str(row["version"]) for row in rows}
    finally:
        await conn.close()


async def _actor_rows(admin_dsn: str, schema: str) -> list[str]:
    conn = await asyncpg.connect(admin_dsn)
    try:
        rows = await conn.fetch(
            f'SELECT actor FROM "{schema}".actor_config'  # noqa: S608  # Why: schema is a fixture-owned validated identifier, no external input.
        )
        # Why sorted here, not ORDER BY: the cluster's collation (e.g.
        # en_US.utf8) may order identifiers differently from Python's
        # codepoint order, and callers compare against sorted() output.
        return sorted(str(row["actor"]) for row in rows)
    finally:
        await conn.close()


async def _schema_owners(dsn: str, schema: str) -> tuple[set[str], set[str], str]:
    """Owner roles of every relation, every function, and ``schema`` itself."""
    conn = await asyncpg.connect(dsn)
    try:
        relations = await conn.fetch(
            """
            SELECT DISTINCT pg_catalog.pg_get_userbyid(c.relowner) AS owner
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
            """,
            schema,
        )
        functions = await conn.fetch(
            """
            SELECT DISTINCT pg_catalog.pg_get_userbyid(p.proowner) AS owner
            FROM pg_catalog.pg_proc AS p
            JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
            WHERE n.nspname = $1
            """,
            schema,
        )
        schema_owner = await conn.fetchval(
            "SELECT pg_catalog.pg_get_userbyid(nspowner) "
            "FROM pg_catalog.pg_namespace WHERE nspname = $1",
            schema,
        )
    finally:
        await conn.close()
    return (
        {str(row["owner"]) for row in relations},
        {str(row["owner"]) for row in functions},
        str(schema_owner),
    )


async def _database_owner(admin_dsn: str, db_name: str) -> str:
    return str(
        await _fetchval(
            admin_dsn,
            "SELECT pg_catalog.pg_get_userbyid(datdba) FROM pg_database WHERE datname = $1",
            db_name,
        )
    )


def _dsn_for_role(base_dsn: str, role: str, password: str) -> str:
    parts = urlsplit(base_dsn)
    host_and_port = parts.netloc.rpartition("@")[2]
    return parts._replace(netloc=f"{role}:{password}@{host_and_port}").geturl()


async def _connection_identity(conn: asyncpg.Connection) -> tuple[str, int]:
    """The authenticated role and backend PID of ``conn``."""
    return (
        str(await conn.fetchval("SELECT current_user")),
        int(await conn.fetchval("SELECT pg_backend_pid()")),
    )


async def _drop_quietly(admin_dsn: str, db_name: str) -> None:
    """Best-effort teardown for databases the harness does not own."""
    with contextlib.suppress(Exception):
        await drop_scratch_db(admin_dsn, db_name)


# ── Fingerprint and name derivation ──────────────────────────────────────


def test_migration_fingerprint_is_a_full_sha256_digest() -> None:
    fingerprint = migration_fingerprint()
    assert _HEX_64.match(fingerprint), fingerprint
    assert migration_fingerprint() == fingerprint


_GOLDEN_DEFAULT_FINGERPRINT = "ea54b7694517e34331b03fa7336de6dcfbd0c89636471cc927196b7bafd5d2de"
_GOLDEN_DEFAULT_TEMPLATE_NAME = "tq_tpl_ea54b7694517e34331b03fa7336de6dc"


def test_default_fingerprint_and_name_match_the_published_golden_values() -> None:
    """The default payload is a compatibility contract, not an implementation detail.

    Every downstream suite's persistent template is named from these values,
    and a template already built on a shared cluster is only reused while its
    name still matches: a default call must never derive a different one. Both
    literals are re-pinned in the change that adds a bundled migration, which
    legitimately changes what the default fingerprint covers.
    """
    assert migration_fingerprint() == _GOLDEN_DEFAULT_FINGERPRINT
    assert template_db_name() == _GOLDEN_DEFAULT_TEMPLATE_NAME


def test_owner_and_migrate_role_derive_distinct_fingerprints_and_names() -> None:
    default = migration_fingerprint()
    owned = migration_fingerprint(owner="tq_app_owner")
    migrating = migration_fingerprint(migrate_role="tq_app_migrate")
    both = migration_fingerprint(owner="tq_app_owner", migrate_role="tq_app_migrate")

    assert len({default, owned, migrating, both}) == 4, (
        "the database owner and migration role decide who owns the template's objects, "
        "so neither may share a name with a differently-owned build"
    )
    assert migration_fingerprint(owner=None, migrate_role=None) == default
    assert (
        template_db_name(owner="tq_app_owner", migrate_role="tq_app_migrate")
        == f"{DEFAULT_TEMPLATE_PREFIX}{both[:32]}"
    )


def test_migrate_role_accepts_any_postgresql_role_name() -> None:
    """The role is hashed and compared against current_user, never SQL text."""
    baseline = migration_fingerprint(migrate_role="tq_app_migrate")
    for role in ("rôle.migrate", "migrate-role", "Migrate Role"):
        assert migration_fingerprint(migrate_role=role) != baseline


def test_derivation_rejects_invalid_owner_and_migrate_role() -> None:
    with pytest.raises(ValueError, match="owner must be"):
        template_db_name(owner="owner-name")
    with pytest.raises(ValueError, match="non-empty PostgreSQL role name"):
        migration_fingerprint(migrate_role="   ")


def test_phase_and_base_template_derive_distinct_fingerprints_and_names() -> None:
    default = migration_fingerprint()
    pre = migration_fingerprint(phase="pre")
    chained = migration_fingerprint(phase="post", base_template="tq_chain_base")
    rebased = migration_fingerprint(base_template="tq_chain_base")

    assert len({default, pre, chained, rebased}) == 4, (
        "a non-default phase or base_template must never share a template with another build"
    )
    assert template_db_name(phase="pre") == f"{DEFAULT_TEMPLATE_PREFIX}{pre[:32]}"
    assert (
        template_db_name(phase="post", base_template="tq_chain_base")
        == f"{DEFAULT_TEMPLATE_PREFIX}{chained[:32]}"
    )
    assert template_db_name(base_template="tq_chain_base") == (
        f"{DEFAULT_TEMPLATE_PREFIX}{rebased[:32]}"
    )


def test_each_phase_fingerprint_tracks_only_its_own_migrations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A phase selector narrows the migration set, it does not just label it."""
    from taskq import migrate

    pre_baseline = migration_fingerprint(phase="pre")
    post_baseline = migration_fingerprint(phase="post", base_template="tq_chain_base")
    bundled = migrate.discover()

    def _changed_sql(migration: migrate.Migration) -> migrate.Migration:
        return replace(migration, sql_template=migration.sql_template + "\n-- changed\n")

    def _with_changed(phase: str) -> list[migrate.Migration]:
        return [
            _changed_sql(migration) if migration.phase == phase else migration
            for migration in bundled
        ]

    monkeypatch.setattr(migrate, "discover", lambda: _with_changed("post"))
    assert migration_fingerprint(phase="pre") == pre_baseline, (
        "a pre-phase template's contents must not change with a post migration"
    )
    assert migration_fingerprint(phase="post", base_template="tq_chain_base") != post_baseline

    monkeypatch.setattr(migrate, "discover", lambda: _with_changed("pre"))
    assert migration_fingerprint(phase="pre") != pre_baseline
    assert migration_fingerprint(phase="post", base_template="tq_chain_base") == post_baseline


def test_template_db_name_rejects_a_post_phase_template_on_template0() -> None:
    with pytest.raises(ValueError, match="already carries the pre-phase"):
        template_db_name(phase="post")


@pytest.mark.parametrize(
    "field",
    ["sql_template", "version", "phase", "filename"],
    ids=["sql-template", "version", "phase", "filename"],
)
def test_migration_fingerprint_tracks_migration_contents(
    monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    from taskq import migrate

    migrations = migrate.discover()
    first = migrations[0]
    if field == "sql_template":
        mutated = replace(
            first,
            sql_template=first.sql_template + "\n-- content included in the fingerprint\n",
        )
    elif field == "version":
        mutated = replace(first, version=f"{first.version}_alt")
    elif field == "phase":
        # Toggle rather than hardcode: the first migration's phase is free to
        # change without silently reverting this mutation to a no-op.
        mutated = replace(first, phase="post" if first.phase == "pre" else "pre")
    else:
        mutated = replace(first, filename=f"{first.version}_alt.sql")

    baseline = migration_fingerprint()
    changed = migrations.copy()
    changed[0] = mutated
    monkeypatch.setattr(migrate, "discover", lambda: changed)

    assert migration_fingerprint() != baseline, (
        f"a changed migration {field} must change the fingerprint"
    )


def test_migration_fingerprint_changes_with_every_content_input() -> None:
    baseline = migration_fingerprint()
    assert migration_fingerprint(schema="tq_other") != baseline
    assert migration_fingerprint(seed_default_actors=True) != baseline
    assert migration_fingerprint(extra_fingerprint="variant-a") != baseline
    assert migration_fingerprint(extra_fingerprint="variant-a") != migration_fingerprint(
        extra_fingerprint="variant-b"
    )


def test_migration_fingerprint_tracks_the_default_actor_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = migration_fingerprint(seed_default_actors=True)
    unseeded = migration_fingerprint(seed_default_actors=False)
    monkeypatch.setattr(testing_pg, "DEFAULT_ACTORS", ("actor_a",))
    reduced = migration_fingerprint(seed_default_actors=True)
    assert reduced != original, (
        "a changed DEFAULT_ACTORS must invalidate a template that seeds actors, "
        "or clones silently carry the old actor set"
    )
    # The unseeded fingerprint does not depend on the actor set at all.
    assert migration_fingerprint(seed_default_actors=False) == unseeded


def test_template_db_name_embeds_the_fingerprint_after_the_prefix() -> None:
    name = template_db_name(prefix="tq_unit_", extra_fingerprint="name-contract")
    assert name == "tq_unit_" + migration_fingerprint(extra_fingerprint="name-contract")[:32]
    assert _PG_IDENTIFIER.match(name)
    assert len(name.encode("utf-8")) <= 63


def test_template_db_name_defaults_to_the_persistent_prefix() -> None:
    """Without a prefix, the name is the reusable downstream template's."""
    assert template_db_name() == f"{DEFAULT_TEMPLATE_PREFIX}{migration_fingerprint()[:32]}"


def test_run_scoped_names_separate_concurrent_invocations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fixed names would collide across invocations sharing one cluster."""
    template_name = _template_name()
    scratch_name = _scratch_name("shared_label")

    monkeypatch.setenv(RUN_TOKEN_ENV_VAR, f"{run_isolation_token()}-second-invocation")

    assert _template_name() != template_name
    assert _scratch_name("shared_label") != scratch_name


def test_template_db_name_accepts_the_identifier_length_boundary() -> None:
    # 31-byte prefix + 32 hex characters is exactly PostgreSQL's 63-byte limit.
    prefix = "t" * 31
    name = template_db_name(prefix=prefix)
    assert len(name.encode("utf-8")) == 63
    assert _PG_IDENTIFIER.match(name)


def test_template_db_name_rejects_an_overlong_prefix() -> None:
    with pytest.raises(ValueError, match="at most 63 bytes"):
        template_db_name(prefix="t" * 32)


@pytest.mark.parametrize("prefix", ["", "tq-tpl-", "1tq", "tq tpl", "tq_tpl_\n"])
def test_template_db_name_rejects_non_identifier_prefixes(prefix: str) -> None:
    with pytest.raises(ValueError, match="must be a PostgreSQL identifier"):
        template_db_name(prefix=prefix)


def test_template_db_name_rejects_invalid_schemas() -> None:
    with pytest.raises(ValueError, match="invalid schema identifier"):
        template_db_name(schema="not a schema")


# ── Fail-closed validation (no database touched) ─────────────────────────


async def _rejecting_extra_setup(conn: object, schema: str) -> None:
    raise AssertionError("extra_setup must not run when validation rejects the call")


async def _rejecting_pre_migrate_setup(conn: object, schema: str) -> None:
    raise AssertionError("pre_migrate_setup must not run when validation rejects the call")


async def test_extra_setup_requires_an_extra_fingerprint(
    forbid_connections: None,
) -> None:
    for suffix in ("", "   ", "\n"):
        with pytest.raises(ValueError, match="requires a non-empty extra_fingerprint"):
            await ensure_migrated_template_db(
                _NEVER_DIALED_DSN,
                extra_setup=_rejecting_extra_setup,
                extra_fingerprint=suffix,
            )


async def test_pre_migrate_setup_requires_an_extra_fingerprint(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="requires a non-empty extra_fingerprint"):
        await ensure_migrated_template_db(
            _NEVER_DIALED_DSN, pre_migrate_setup=_rejecting_pre_migrate_setup
        )


@pytest.mark.parametrize(
    "owner",
    ["", "1owner", "owner-name", "owner name", 'owner"quote', "x" * 64],
    ids=["empty", "leading-digit", "hyphen", "space", "quote", "overlong"],
)
async def test_ensure_rejects_invalid_owners_before_connecting(
    forbid_connections: None, owner: str
) -> None:
    with pytest.raises(ValueError, match="owner must be"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, owner=owner)


async def test_ensure_rejects_a_non_string_owner_before_connecting(
    forbid_connections: None,
) -> None:
    with pytest.raises(TypeError, match="owner must be a PostgreSQL role name"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, owner=7)


async def test_create_rejects_an_invalid_template_owner_before_connecting(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="template_owner must be"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", template_owner="owner-name"
        )


@pytest.mark.parametrize(
    "scratch_owner",
    ["", "1owner", "owner-name", "owner name", 'owner"quote', "x" * 64],
    ids=["empty", "leading-digit", "hyphen", "space", "quote", "overlong"],
)
async def test_create_rejects_invalid_scratch_owners_before_connecting(
    forbid_connections: None, scratch_owner: str
) -> None:
    with pytest.raises(ValueError, match="scratch_owner must be"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", scratch_owner=scratch_owner
        )


async def test_create_rejects_a_non_string_scratch_owner_before_connecting(
    forbid_connections: None,
) -> None:
    with pytest.raises(TypeError, match="scratch_owner must be a PostgreSQL role name"):
        await create_migrated_scratch_db(_NEVER_DIALED_DSN, "tq_valid_scratch", scratch_owner=7)


@pytest.mark.parametrize(
    "migrate_role",
    [1, 1.5, ["role"], object()],
    ids=["int", "float", "list", "object"],
)
async def test_ensure_rejects_non_string_migrate_roles_before_connecting(
    forbid_connections: None, migrate_role: object
) -> None:
    with pytest.raises(TypeError, match="migrate_role must be a PostgreSQL role name"):
        await ensure_migrated_template_db(
            _NEVER_DIALED_DSN, migrate_dsn=_NEVER_DIALED_DSN, migrate_role=migrate_role
        )


@pytest.mark.parametrize("migrate_role", ["", "   ", "\n\t"])
async def test_ensure_rejects_blank_migrate_roles_before_connecting(
    forbid_connections: None, migrate_role: str
) -> None:
    with pytest.raises(ValueError, match="non-empty PostgreSQL role name"):
        await ensure_migrated_template_db(
            _NEVER_DIALED_DSN, migrate_dsn=_NEVER_DIALED_DSN, migrate_role=migrate_role
        )


async def test_ensure_rejects_a_migrate_role_without_a_migrate_dsn(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="requires migrate_dsn"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, migrate_role="tq_app_migrate")


async def test_create_rejects_a_migrate_role_without_a_migrate_dsn(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="requires migrate_dsn"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", migrate_role="tq_app_migrate"
        )


@pytest.mark.parametrize(
    "migrate_dsn",
    [
        "taskq",
        "postgresql:///taskq",
        "postgresql://taskq@%2Fvar%2Frun%2Fpostgresql/taskq",
        "postgresql://taskq@127.0.0.1:5432/taskq?password%3Dx",
        "postgresql://taskq@127.0.0.1:5432,127.0.0.2:notaport/taskq",
    ],
    ids=["not-a-uri", "hostless", "socket-host", "malformed-query", "malformed-port"],
)
async def test_ensure_rejects_invalid_migrate_dsns_before_connecting(
    forbid_connections: None, migrate_dsn: str
) -> None:
    with pytest.raises(ValueError, match="migrate_dsn must be a PostgreSQL URI"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, migrate_dsn=migrate_dsn)


async def test_migrate_dsn_is_validated_even_when_the_role_is_explicit(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="migrate_dsn must be a PostgreSQL URI"):
        await ensure_migrated_template_db(
            _NEVER_DIALED_DSN,
            migrate_dsn="postgresql:///taskq",
            migrate_role="tq_app_migrate",
        )


@pytest.mark.parametrize(
    ("migrate_dsn", "reason"),
    [
        ("postgresql://127.0.0.1:5432/taskq", "requires migrate_role or a username"),
        ("postgresql://%20@127.0.0.1:5432/taskq", "username is empty"),
        ("postgresql://%FF@127.0.0.1:5432/taskq", "not valid percent-encoded UTF-8"),
    ],
    ids=["missing-username", "blank-username", "undecodable-username"],
)
async def test_ensure_rejects_a_migrate_dsn_without_a_usable_role_before_connecting(
    forbid_connections: None, migrate_dsn: str, reason: str
) -> None:
    with pytest.raises(ValueError, match=reason):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, migrate_dsn=migrate_dsn)


async def test_migrate_dsn_errors_never_echo_their_credentials() -> None:
    password = "do-not-echo-migrate-password"
    for dsn in (
        f"postgresql://app:{password}@%2Fvar%2Frun%2Fpostgresql/taskq",
        f"postgresql://:{password}@127.0.0.1:5432/taskq",
    ):
        with pytest.raises(ValueError) as excinfo:
            await ensure_migrated_template_db(_NEVER_DIALED_DSN, migrate_dsn=dsn)
        assert password not in str(excinfo.value)


@pytest.mark.parametrize(
    "phase",
    [1, 1.5, ["pre"], object()],
    ids=["int", "float", "list", "object"],
)
async def test_ensure_rejects_non_string_phases_before_connecting(
    forbid_connections: None, phase: object
) -> None:
    with pytest.raises(TypeError, match="phase must be None, 'pre', or 'post'"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, phase=phase)


@pytest.mark.parametrize("phase", ["", "PRE", "pre ", "all", "both"])
async def test_ensure_rejects_unknown_phases_before_connecting(
    forbid_connections: None, phase: str
) -> None:
    with pytest.raises(ValueError, match="phase must be None, 'pre', or 'post'"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, phase=phase)


@pytest.mark.parametrize(
    "base_template",
    ["template1", "postgres"],
    ids=["site-mutable-template1", "cluster-postgres"],
)
async def test_ensure_rejects_builtin_base_templates_before_connecting(
    forbid_connections: None, base_template: str
) -> None:
    with pytest.raises(ValueError, match="built-in"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, base_template=base_template)


@pytest.mark.parametrize(
    ("base_template", "reason"),
    [
        ("", "a PostgreSQL identifier"),
        ("not a name", "a PostgreSQL identifier"),
        ('has"quote', "a PostgreSQL identifier"),
        ("x" * 64, "at most 63 bytes"),
    ],
    ids=["empty", "space", "quote", "overlong"],
)
async def test_ensure_rejects_invalid_base_template_names_before_connecting(
    forbid_connections: None, base_template: str, reason: str
) -> None:
    with pytest.raises(ValueError, match=f"base_template must be {reason}"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, base_template=base_template)


async def test_ensure_rejects_a_non_string_base_template_before_connecting(
    forbid_connections: None,
) -> None:
    with pytest.raises(TypeError, match="base_template must be a PostgreSQL database name"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, base_template=7)


async def test_post_phase_template_requires_a_chained_base(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="already carries the pre-phase"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, phase="post")


async def test_create_rejects_a_post_phase_template_on_template0(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="already carries the pre-phase"):
        await create_migrated_scratch_db(_NEVER_DIALED_DSN, "tq_valid_scratch", phase="post")


@pytest.mark.parametrize(
    "value",
    [0, 0.0, -1.0, float("nan"), float("inf"), float("-inf"), True, "1.0", None],
    ids=["zero", "zero-float", "negative", "nan", "inf", "neg-inf", "bool", "string", "none"],
)
async def test_ensure_rejects_invalid_lock_timeouts(
    forbid_connections: None, value: object
) -> None:
    with pytest.raises(ValueError, match="lock_timeout_secs"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, lock_timeout_secs=value)


@pytest.mark.parametrize(
    "value",
    [0, -0.5, float("nan"), float("inf"), True, None],
    ids=["zero", "negative", "nan", "inf", "bool", "none"],
)
async def test_ensure_rejects_invalid_operation_timeouts(
    forbid_connections: None, value: object
) -> None:
    with pytest.raises(ValueError, match="operation_timeout_secs"):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, operation_timeout_secs=value)


@pytest.mark.parametrize(
    "value",
    [0, -3, True, 1.5, "2", None],
    ids=["zero", "negative", "bool", "float", "string", "none"],
)
async def test_create_rejects_invalid_clone_attempts(
    forbid_connections: None, value: object
) -> None:
    with pytest.raises(ValueError, match="clone_attempts"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", clone_attempts=value
        )


@pytest.mark.parametrize(
    "value",
    [0, 0.0, -1.0, float("nan"), float("inf"), True, "1.0", None],
    ids=["zero", "zero-float", "negative", "nan", "inf", "bool", "string", "none"],
)
async def test_create_rejects_invalid_lock_timeouts(
    forbid_connections: None, value: object
) -> None:
    with pytest.raises(ValueError, match="lock_timeout_secs"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", lock_timeout_secs=value
        )


async def test_create_rejects_invalid_operation_timeouts(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="operation_timeout_secs"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", operation_timeout_secs=0
        )


async def test_create_rejects_an_invalid_template_prefix(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="template_prefix"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", template_prefix="bad-prefix"
        )


@pytest.mark.parametrize(
    "db_name",
    [
        "",
        "1leading_digit",
        "has space",
        'has"quote',
        "has\ttab",
        "x" * 64,
        "postgres",
        "template0",
        "template1",
        DEFAULT_TEMPLATE_PREFIX + "0123456789abcdef0123456789abcdef",
    ],
    ids=[
        "empty",
        "leading-digit",
        "space",
        "quote",
        "tab",
        "overlong",
        "postgres",
        "template0",
        "template1",
        "template-prefix",
    ],
)
async def test_create_rejects_invalid_or_protected_scratch_names(
    forbid_connections: None, db_name: str
) -> None:
    with pytest.raises(ValueError):
        await create_migrated_scratch_db(_NEVER_DIALED_DSN, db_name)


async def test_create_rejects_persistent_template_namespace_names_under_a_custom_prefix(
    forbid_connections: None,
) -> None:
    persistent_template = f"{DEFAULT_TEMPLATE_PREFIX}0123456789abcdef0123456789abcdef"
    with pytest.raises(ValueError, match="protected template prefix"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN,
            persistent_template,
            template_prefix="tq_recipe_deadbeef_w0_",
        )


@pytest.mark.parametrize(
    "db_name",
    [
        "",
        "1leading_digit",
        "has space",
        'has"quote',
        "has\ttab",
        "x" * 64,
        "postgres",
        "template0",
        "template1",
        DEFAULT_TEMPLATE_PREFIX + "0123456789abcdef0123456789abcdef",
    ],
    ids=[
        "empty",
        "leading-digit",
        "space",
        "quote",
        "tab",
        "overlong",
        "postgres",
        "template0",
        "template1",
        "template-prefix",
    ],
)
async def test_clone_rejects_invalid_or_protected_scratch_names(
    forbid_connections: None, db_name: str
) -> None:
    with pytest.raises(ValueError):
        await clone_scratch_db(_NEVER_DIALED_DSN, db_name, template_db="tq_sealed_template")


@pytest.mark.parametrize(
    "template_db",
    ["", "not a name", "1leading", "x" * 64, "postgres", "template0", "template1"],
    ids=[
        "empty",
        "space",
        "leading-digit",
        "overlong",
        "postgres",
        "template0",
        "template1",
    ],
)
async def test_clone_rejects_invalid_and_builtin_template_databases(
    forbid_connections: None, template_db: str
) -> None:
    with pytest.raises(ValueError, match="template_db"):
        await clone_scratch_db(_NEVER_DIALED_DSN, "tq_valid_scratch", template_db=template_db)


async def test_clone_rejects_a_non_string_template_database(
    forbid_connections: None,
) -> None:
    with pytest.raises(TypeError, match="template_db must be a PostgreSQL database name"):
        await clone_scratch_db(_NEVER_DIALED_DSN, "tq_valid_scratch", template_db=7)


async def test_clone_refuses_to_clone_onto_its_own_template(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="must not be the scratch database itself"):
        await clone_scratch_db(_NEVER_DIALED_DSN, "tq_self_clone", template_db="tq_self_clone")


@pytest.mark.parametrize(
    "owner",
    ["", "1owner", "owner-name", "owner name", 'owner"quote', "x" * 64],
    ids=["empty", "leading-digit", "hyphen", "space", "quote", "overlong"],
)
async def test_clone_rejects_invalid_owners_before_connecting(
    forbid_connections: None, owner: str
) -> None:
    with pytest.raises(ValueError, match="owner must be"):
        await clone_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", template_db="tq_sealed_template", owner=owner
        )


async def test_clone_rejects_a_non_string_owner_before_connecting(
    forbid_connections: None,
) -> None:
    with pytest.raises(TypeError, match="owner must be a PostgreSQL role name"):
        await clone_scratch_db(
            _NEVER_DIALED_DSN, "tq_valid_scratch", template_db="tq_sealed_template", owner=7
        )


@pytest.mark.parametrize(
    "value",
    [0, -3, True, 1.5, "2", None],
    ids=["zero", "negative", "bool", "float", "string", "none"],
)
async def test_clone_rejects_invalid_clone_attempts(
    forbid_connections: None, value: object
) -> None:
    with pytest.raises(ValueError, match="clone_attempts"):
        await clone_scratch_db(
            _NEVER_DIALED_DSN,
            "tq_valid_scratch",
            template_db="tq_sealed_template",
            clone_attempts=value,
        )


@pytest.mark.parametrize(
    "value",
    [0, 0.0, -1.0, float("nan"), float("inf"), True, "1.0", None],
    ids=["zero", "zero-float", "negative", "nan", "inf", "bool", "string", "none"],
)
async def test_clone_rejects_invalid_operation_timeouts(
    forbid_connections: None, value: object
) -> None:
    with pytest.raises(ValueError, match="operation_timeout_secs"):
        await clone_scratch_db(
            _NEVER_DIALED_DSN,
            "tq_valid_scratch",
            template_db="tq_sealed_template",
            operation_timeout_secs=value,
        )


async def test_clone_rejects_an_invalid_template_prefix(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="template_prefix"):
        await clone_scratch_db(
            _NEVER_DIALED_DSN,
            "tq_valid_scratch",
            template_db="tq_sealed_template",
            template_prefix="bad-prefix",
        )


async def test_clone_rejects_a_non_uri_admin_dsn_without_echoing_credentials(
    forbid_connections: None,
) -> None:
    secret = "do-not-echo-this-password"
    dsn = f"host=127.0.0.1 user=taskq password={secret} dbname=taskq"

    with pytest.raises(ValueError) as excinfo:
        await clone_scratch_db(dsn, "tq_valid_scratch", template_db="tq_sealed_template")

    assert "PostgreSQL URI" in str(excinfo.value)
    assert secret not in str(excinfo.value)


@pytest.mark.parametrize(
    "db_name",
    ["", "not a name", "x" * 64, "postgres", "template0", "template1", "tq_tpl_abc"],
    ids=["empty", "space", "overlong", "postgres", "template0", "template1", "template-prefix"],
)
async def test_drop_scratch_rejects_invalid_or_protected_names(
    forbid_connections: None, db_name: str
) -> None:
    with pytest.raises(ValueError):
        await drop_scratch_db(_NEVER_DIALED_DSN, db_name)


@pytest.mark.parametrize(
    "protected_prefixes",
    [("tq_inv_deadbeef_",), ()],
    ids=["custom-prefix", "empty"],
)
async def test_drop_scratch_custom_protected_prefixes_still_protects_default_template_prefix(
    forbid_connections: None,
    protected_prefixes: tuple[str, ...],
) -> None:
    persistent_template = f"{DEFAULT_TEMPLATE_PREFIX}0123456789abcdef0123456789abcdef"
    with pytest.raises(ValueError, match="protected database"):
        await drop_scratch_db(
            _NEVER_DIALED_DSN,
            persistent_template,
            protected_prefixes=protected_prefixes,
        )


@pytest.mark.parametrize(
    "db_name",
    ["app_scratch", "tq_scratch"],
    ids=["disjoint-initial-char", "overlapping-initial-char"],
)
async def test_drop_scratch_rejects_bare_string_protected_prefixes(
    forbid_connections: None,
    db_name: str,
) -> None:
    with pytest.raises(TypeError, match="protected_prefixes"):
        await drop_scratch_db(
            _NEVER_DIALED_DSN,
            db_name,
            protected_prefixes="tq_inv_",
        )


async def test_drop_scratch_refusal_deduplicates_protected_prefixes(
    forbid_connections: None,
) -> None:
    persistent_template = f"{DEFAULT_TEMPLATE_PREFIX}0123456789abcdef0123456789abcdef"
    with pytest.raises(ValueError, match="protected database") as excinfo:
        await drop_scratch_db(
            _NEVER_DIALED_DSN,
            persistent_template,
            protected_prefixes=(DEFAULT_TEMPLATE_PREFIX, "tq_inv_deadbeef_"),
        )

    # The message embeds the database name too, and it starts with the same
    # prefix, so count the quoted prefix (the tuple's entry) rather than the
    # raw prefix text.
    message = str(excinfo.value)
    assert message.count(f"{DEFAULT_TEMPLATE_PREFIX!r}") == 1, (
        "a caller repeating DEFAULT_TEMPLATE_PREFIX must see it listed once"
    )
    assert message.count("'tq_inv_deadbeef_'") == 1


async def test_drop_scratch_rejects_invalid_operation_timeouts(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="operation_timeout_secs"):
        await drop_scratch_db(_NEVER_DIALED_DSN, "tq_valid_scratch", operation_timeout_secs=0)


async def test_drop_template_rejects_builtins_and_foreign_prefixes(
    forbid_connections: None,
) -> None:
    with pytest.raises(ValueError, match="built-in"):
        await drop_template_db(_NEVER_DIALED_DSN, "postgres")
    with pytest.raises(ValueError, match="expected template prefix"):
        await drop_template_db(_NEVER_DIALED_DSN, template_db_name(), expected_prefix="tq_other_")
    with pytest.raises(ValueError, match="must be a PostgreSQL identifier"):
        await drop_template_db(_NEVER_DIALED_DSN, "not a name")
    with pytest.raises(ValueError, match="expected_prefix"):
        await drop_template_db(_NEVER_DIALED_DSN, "tq_unrelated", expected_prefix="")


async def test_drop_template_rejects_invalid_timeouts(
    forbid_connections: None,
) -> None:
    tpl_db = template_db_name()
    with pytest.raises(ValueError, match="lock_timeout_secs"):
        await drop_template_db(_NEVER_DIALED_DSN, tpl_db, lock_timeout_secs=0)
    with pytest.raises(ValueError, match="operation_timeout_secs"):
        await drop_template_db(_NEVER_DIALED_DSN, tpl_db, operation_timeout_secs=float("nan"))


async def test_non_uri_admin_dsn_is_rejected_without_echoing_credentials() -> None:
    secret = "do-not-echo-this-password"
    dsn = f"host=127.0.0.1 user=taskq password={secret} dbname=taskq"

    with pytest.raises(ValueError) as excinfo:
        await ensure_migrated_template_db(dsn)
    assert "PostgreSQL URI" in str(excinfo.value)
    assert secret not in str(excinfo.value)


async def test_hostless_uri_with_userinfo_is_rejected_before_connecting(
    forbid_connections: None,
) -> None:
    dsn = "postgresql://taskq@/taskq?host=/var/run/postgresql"

    with pytest.raises(ValueError, match="PostgreSQL URI"):
        await ensure_migrated_template_db(dsn)


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://taskq@%2Fvar%2Frun%2Fpostgresql/taskq",
        "postgresql://taskq@%2Fvar%2Frun%2Fpostgresql,127.0.0.1:5432/taskq",
        "postgresql://taskq@127.0.0.1:5432,%2Fvar%2Frun%2Fpostgresql/taskq",
    ],
    ids=["sole-host", "first-of-two", "later-host"],
)
async def test_percent_encoded_socket_host_is_rejected_before_connecting(
    forbid_connections: None,
    dsn: str,
) -> None:
    # asyncpg percent-decodes and dials every host in the list, so a socket in
    # any position - not only the one urlsplit reports as the hostname - must be
    # refused before a connection is attempted.
    with pytest.raises(ValueError, match="PostgreSQL URI"):
        await ensure_migrated_template_db(dsn)


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://taskq@[::1]:5432/taskq",
        "postgresql://taskq@[::1]:5432,127.0.0.1:5432/taskq",
    ],
    ids=["ipv6", "ipv6-with-ipv4-fallback"],
)
async def test_ipv6_network_hosts_pass_validation_before_connecting(
    monkeypatch: pytest.MonkeyPatch,
    dsn: str,
) -> None:
    async def _stop_at_connection(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("connection reached")

    monkeypatch.setattr(asyncpg, "connect", _stop_at_connection)

    with pytest.raises(RuntimeError, match=r"^connection reached$"):
        await ensure_migrated_template_db(dsn)


async def test_malformed_uri_query_is_rejected_without_echoing_credentials() -> None:
    userinfo_secret = "do-not-echo-userinfo-password"
    query_secret = "do-not-echo-query-password"
    dsn = f"postgresql://taskq:{userinfo_secret}@127.0.0.1:1/taskq?password%3D{query_secret}"

    with pytest.raises(ValueError) as excinfo:
        await ensure_migrated_template_db(dsn)

    assert "PostgreSQL URI" in str(excinfo.value)
    assert userinfo_secret not in str(excinfo.value)
    assert query_secret not in str(excinfo.value)


# ── Template lifecycle against real PostgreSQL ───────────────────────────


async def test_ensure_builds_seals_and_reuses_one_template(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_lifecycle", "extra_fingerprint": "reuse"}
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)

    first = await templates.ensure(**params)
    assert first == tpl_db
    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True
    assert bool(state["datallowconn"]) is False, "a template must not be connectable"
    oid = int(state["oid"])

    second = await _ensure_template(pg_dsn, **params)
    assert second == first
    reused = await _template_state(pg_dsn, tpl_db)
    assert reused is not None
    assert int(reused["oid"]) == oid, "a repeated call must reuse the existing template"


async def test_single_dsn_build_runs_both_hooks_on_one_admin_connection(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    """The default caller pays no extra connection for its two hooks."""
    schema = "tq_single_dsn_hooks"
    identities: dict[str, tuple[str, int]] = {}

    async def _pre_migrate_setup(conn: asyncpg.Connection, _schema: str) -> None:
        identities["pre_migrate_setup"] = await _connection_identity(conn)

    async def _extra_setup(conn: asyncpg.Connection, _schema: str) -> None:
        identities["extra_setup"] = await _connection_identity(conn)

    params: dict[str, Any] = {
        "schema": schema,
        "extra_fingerprint": "single-dsn-hooks",
        "pre_migrate_setup": _pre_migrate_setup,
        "extra_setup": _extra_setup,
    }
    tpl_db = await templates.ensure(**params)

    admin_role = str(await _fetchval(pg_dsn, "SELECT current_user"))
    assert identities["pre_migrate_setup"][0] == admin_role
    assert identities["extra_setup"][0] == admin_role
    assert identities["pre_migrate_setup"][1] == identities["extra_setup"][1], (
        "a single-DSN build must run pre_migrate_setup, migrations and extra_setup "
        "on one connection"
    )
    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True


async def test_concurrent_ensure_tasks_converge_on_one_sealed_template(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_converge_tasks",
        "extra_fingerprint": "concurrent-tasks",
    }
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)

    build_count = 0

    async def _record_build(conn: asyncpg.Connection, schema: str) -> None:
        nonlocal build_count
        build_count += 1
        await conn.fetchval("SELECT 1")

    results = await asyncio.gather(
        *(_ensure_template(pg_dsn, extra_setup=_record_build, **params) for _ in range(4))
    )
    assert set(results) == {tpl_db}, "every concurrent caller must converge on one template"
    assert build_count == 1, "waiters must reuse the sealed build, not each rebuild it"

    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True
    assert bool(state["datallowconn"]) is False

    # A clone made by a caller of the concurrent group is complete, never
    # partial: a waiter that cloned before the seal would see an empty schema.
    scratch_dsn = await templates.clone(
        _scratch_name("converge_tasks_clone"),
        schema=params["schema"],
        extra_fingerprint=params["extra_fingerprint"],
    )
    conn = await asyncpg.connect(scratch_dsn)
    try:
        assert await conn.fetchval("SELECT to_regclass($1)", "tq_converge_tasks.jobs") is not None
        ledger_rows = await conn.fetchval(
            "SELECT count(*) FROM tq_converge_tasks.schema_migrations"
        )
        assert int(ledger_rows) > 0
    finally:
        await conn.close()
    await templates.drop_scratch(_scratch_name("converge_tasks_clone"))


async def test_lock_timeout_reports_the_shorter_operation_bound(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_lock_timeout",
        "extra_fingerprint": "effective-timeout",
    }
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)
    build_started = asyncio.Event()
    finish_build = asyncio.Event()

    async def _block_setup(conn: asyncpg.Connection, schema: str) -> None:
        build_started.set()
        await finish_build.wait()

    build = asyncio.create_task(_ensure_template(pg_dsn, extra_setup=_block_setup, **params))
    try:
        await asyncio.wait_for(build_started.wait(), timeout=10)
        with pytest.raises(TimeoutError) as excinfo:
            await _ensure_template(
                pg_dsn,
                extra_setup=_block_setup,
                lock_timeout_secs=30,
                operation_timeout_secs=0.5,
                **params,
            )
        assert "timed out after 0.5s" in str(excinfo.value)
    finally:
        finish_build.set()
        await build


async def test_create_scratch_db_honors_lock_timeout_under_contention(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_clone_lock_timeout",
        "extra_fingerprint": "clone-lock-bound",
    }
    tpl_db = _template_name(**params)
    scratch_name = _scratch_name("lock_timeout_scratch")
    await _drop_template(pg_dsn, tpl_db)
    await _drop_quietly(pg_dsn, scratch_name)
    templates.templates.append(tpl_db)
    build_started = asyncio.Event()
    finish_build = asyncio.Event()

    async def _block_setup(conn: asyncpg.Connection, schema: str) -> None:
        build_started.set()
        await finish_build.wait()

    build = asyncio.create_task(_ensure_template(pg_dsn, extra_setup=_block_setup, **params))
    try:
        await asyncio.wait_for(build_started.wait(), timeout=10)
        with pytest.raises(TimeoutError) as excinfo:
            await _clone_scratch(
                pg_dsn,
                scratch_name,
                extra_setup=_block_setup,
                lock_timeout_secs=0.5,
                operation_timeout_secs=30,
                **params,
            )
        assert "timed out after 0.5s" in str(excinfo.value)
        assert await _template_state(pg_dsn, scratch_name) is None
    finally:
        finish_build.set()
        await build


_CONVERGENCE_SCRIPT = textwrap.dedent(
    """
    import asyncio
    import sys

    import asyncpg

    from taskq.testing.template import (
        create_migrated_scratch_db,
        drop_scratch_db,
        template_db_name,
    )


    async def main() -> None:
        admin_dsn, schema, extra_fingerprint, template_prefix, scratch_name = sys.argv[1:6]
        tpl_db = template_db_name(
            schema=schema, prefix=template_prefix, extra_fingerprint=extra_fingerprint
        )
        scratch_dsn = await create_migrated_scratch_db(
            admin_dsn,
            scratch_name,
            schema=schema,
            template_prefix=template_prefix,
            extra_fingerprint=extra_fingerprint,
        )
        try:
            conn = await asyncpg.connect(scratch_dsn)
            try:
                jobs = await conn.fetchval("SELECT to_regclass($1)", f"{schema}.jobs")
                ledger = await conn.fetchval(
                    "SELECT to_regclass($1)", f"{schema}.schema_migrations"
                )
                template_oid = await conn.fetchval(
                    "SELECT oid FROM pg_database WHERE datname = $1", tpl_db
                )
            finally:
                await conn.close()
            print(tpl_db, template_oid, jobs is not None, ledger is not None)
        finally:
            await drop_scratch_db(admin_dsn, scratch_name)


    asyncio.run(main())
    """
)


def _run_convergence_child(
    admin_dsn: str,
    schema: str,
    extra_fingerprint: str,
    template_prefix: str,
    scratch_name: str,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603  # Why: fixed interpreter and a static script; arguments are test-owned values, no shell.
        [
            sys.executable,
            "-c",
            _CONVERGENCE_SCRIPT,
            admin_dsn,
            schema,
            extra_fingerprint,
            template_prefix,
            scratch_name,
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=240,
        check=False,
    )


async def test_concurrent_ensure_processes_converge_and_clone_complete_databases(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    schema = "tq_converge_procs"
    extra_fingerprint = "concurrent-processes"
    tpl_db = _template_name(schema=schema, extra_fingerprint=extra_fingerprint)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)

    scratch_names = [_scratch_name(f"process_clone_{index}") for index in range(3)]
    for scratch_name in scratch_names:
        await _drop_quietly(pg_dsn, scratch_name)
    try:
        results = await asyncio.gather(
            *(
                asyncio.to_thread(
                    _run_convergence_child,
                    pg_dsn,
                    schema,
                    extra_fingerprint,
                    _template_prefix(),
                    scratch_name,
                )
                for scratch_name in scratch_names
            )
        )
        outputs: list[tuple[str, int, bool, bool]] = []
        for result in results:
            assert result.returncode == 0, (
                f"concurrent child failed: {result.stdout}\n{result.stderr}"
            )
            name, oid, jobs, ledger = result.stdout.strip().split()
            outputs.append((name, int(oid), jobs == "True", ledger == "True"))
    finally:
        for scratch_name in scratch_names:
            await _drop_quietly(pg_dsn, scratch_name)

    assert {name for name, _, _, _ in outputs} == {tpl_db}
    assert len({oid for _, oid, _, _ in outputs}) == 1, (
        "every process must observe the same build, not rebuild the template in turn"
    )
    assert all(jobs and ledger for _, _, jobs, ledger in outputs), (
        "a concurrent process cloned an incomplete template"
    )
    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True
    assert bool(state["datallowconn"]) is False


async def test_fingerprint_inputs_invalidate_the_template(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = "tq_invalidation"
    original_actors = testing_pg.DEFAULT_ACTORS
    names: set[str] = set()

    default_name = await templates.ensure(schema=schema)
    names.add(default_name)
    default_state = await _template_state(pg_dsn, default_name)
    assert default_state is not None

    other_schema = await templates.ensure(schema=schema + "_alt")
    names.add(other_schema)

    seeded = await templates.ensure(schema=schema, seed_default_actors=True)
    names.add(seeded)

    # The fingerprint is not just a name: the seeded contents differ exactly
    # as the fingerprints promised. A clone of the unseeded template has no
    # actor rows; the full seed carries DEFAULT_ACTORS (cloned before the
    # actor set changes below); the reduced seed carries only the injected
    # actors.
    unseeded_clone = await templates.clone(_scratch_name("invalidation_unseeded"), schema=schema)
    assert await _actor_rows(unseeded_clone, schema) == []
    seeded_clone = await templates.clone(
        _scratch_name("invalidation_seeded"), schema=schema, seed_default_actors=True
    )
    assert await _actor_rows(seeded_clone, schema) == sorted(original_actors)

    monkeypatch.setattr(testing_pg, "DEFAULT_ACTORS", ("actor_a", "actor_b"))
    reduced_seed = await templates.ensure(schema=schema, seed_default_actors=True)
    names.add(reduced_seed)

    variant = await templates.ensure(schema=schema, extra_fingerprint="variant")
    names.add(variant)

    assert len(names) == 5, "every fingerprint input must derive a distinct template"
    oids = set()
    for name in names:
        state = await _template_state(pg_dsn, name)
        assert state is not None
        oids.add(int(state["oid"]))
    assert len(oids) == 5, "distinct fingerprints must build distinct databases"

    reduced_clone = await templates.clone(
        _scratch_name("invalidation_reduced"), schema=schema, seed_default_actors=True
    )
    assert await _actor_rows(reduced_clone, schema) == ["actor_a", "actor_b"]
    # The reduced-seed clone is the template built after the actor change.
    assert reduced_seed != seeded


async def test_concurrent_clones_from_one_template_succeed(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_clones", "extra_fingerprint": "concurrent-clones"}
    tpl_db = await templates.ensure(**params)
    before = await _template_state(pg_dsn, tpl_db)
    assert before is not None

    names = [_scratch_name(f"concurrent_clone_{index}") for index in range(4)]
    dsns = await asyncio.gather(*(templates.clone(name, **params) for name in names))
    try:
        assert len(set(dsns)) == len(names)
        for dsn, name in zip(dsns, names, strict=True):
            conn = await asyncpg.connect(dsn)
            try:
                assert await conn.fetchval("SELECT current_database()") == name
                assert await conn.fetchval("SELECT to_regclass($1)", "tq_clones.jobs") is not None
            finally:
                await conn.close()
    finally:
        for name in names:
            await templates.drop_scratch(name)

    after = await _template_state(pg_dsn, tpl_db)
    assert after is not None
    assert int(after["oid"]) == int(before["oid"]), "cloning must never rebuild the template"


# ── Phase-filtered and chained templates ──────────────────────────────


def _bundled_keys(*, phase: Phase | None = None) -> set[str]:
    """Ledger keys the bundled migration set contains for one phase."""
    from taskq import migrate

    return {m.key for m in migrate.discover() if phase is None or m.phase == phase}


async def test_phase_pre_template_records_only_pre_migrations(
    templates: _TemplateHarness,
) -> None:
    schema = "tq_phase_pre"
    tpl_db = await templates.ensure(schema=schema, phase="pre")
    assert tpl_db == _template_name(schema=schema, phase="pre")

    scratch_name = _scratch_name("phase_pre")
    scratch_dsn = await templates.clone(scratch_name, schema=schema, phase="pre")
    recorded = await _migration_keys(scratch_dsn, schema)
    await templates.drop_scratch(scratch_name)

    assert recorded == _bundled_keys(phase="pre"), (
        "a pre-phase template must hold exactly the pre migrations"
    )
    assert all(key.endswith(":pre") for key in recorded), (
        "a pre-phase template must record no post migration at all"
    )


async def test_phase_post_template_chained_on_a_pre_base_completes_the_set(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    schema = "tq_phase_chain"
    pre_db = await templates.ensure(schema=schema, phase="pre")
    post_db = await templates.ensure(schema=schema, phase="post", base_template=pre_db)

    assert post_db == _template_name(schema=schema, phase="post", base_template=pre_db)
    assert post_db != pre_db
    for name in (pre_db, post_db):
        state = await _template_state(pg_dsn, name)
        assert state is not None
        assert bool(state["datistemplate"]) is True
        assert bool(state["datallowconn"]) is False

    scratch_name = _scratch_name("phase_chain")
    scratch_dsn = await templates.clone(
        scratch_name, schema=schema, phase="post", base_template=pre_db
    )
    recorded = await _migration_keys(scratch_dsn, schema)
    await templates.drop_scratch(scratch_name)

    assert recorded == _bundled_keys(), (
        "the chained post template must complete the migration set its pre base started"
    )


@pytest.mark.parametrize("phase", [None, "pre"], ids=["all-phases", "pre"])
async def test_application_setup_layers_on_a_compatible_sealed_base(
    pg_dsn: str, templates: _TemplateHarness, phase: Phase | None
) -> None:
    schema = "tq_application_chain"
    base_db = await templates.ensure(schema=schema, phase=phase)

    async def _create_application_settings(conn: asyncpg.Connection, schema: str) -> None:
        await conn.execute(f'CREATE TABLE "{schema}".application_settings (id integer)')

    params: dict[str, Any] = {
        "schema": schema,
        "phase": phase,
        "base_template": base_db,
        "extra_setup": _create_application_settings,
        "extra_fingerprint": "application-settings-v1",
    }
    child_db = await templates.ensure(**params)
    assert child_db != base_db

    scratch_name = _scratch_name(f"application_chain_{phase or 'all'}")
    scratch_dsn = await templates.clone(scratch_name, **params)
    recorded = await _migration_keys(scratch_dsn, schema)
    application_table = await _fetchval(
        scratch_dsn, "SELECT to_regclass($1)", f"{schema}.application_settings"
    )
    await templates.drop_scratch(scratch_name)

    assert recorded == _bundled_keys(phase=phase)
    assert application_table is not None, (
        "a child template must carry both its base migrations and application setup"
    )
    child_state = await _template_state(pg_dsn, child_db)
    assert child_state is not None
    assert bool(child_state["datistemplate"]) is True
    assert bool(child_state["datallowconn"]) is False


async def test_pre_phase_on_a_base_that_carries_post_migrations_fails_closed(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    schema = "tq_chain_guard"
    # A base built without a phase restriction has already run the post phase.
    base_db = await templates.ensure(schema=schema)
    target = _template_name(schema=schema, phase="pre", base_template=base_db)
    templates.templates.append(target)

    with pytest.raises(ValueError) as excinfo:
        await _ensure_template(pg_dsn, schema=schema, phase="pre", base_template=base_db)

    message = str(excinfo.value)
    assert base_db in message, "the refusal must name the base_template that caused it"
    assert schema in message, "the refusal must name the schema whose ledger was checked"
    assert await _template_state(pg_dsn, target) is None, (
        "a refused pre-phase build must not leave a partial target behind"
    )
    base_state = await _template_state(pg_dsn, base_db)
    assert base_state is not None
    assert bool(base_state["datistemplate"]) is True, "the base must survive the refusal"


@pytest.mark.parametrize(
    "base_state",
    ["missing", "ordinary-database", "marked-but-connectable"],
    ids=["missing", "ordinary-database", "unsealed"],
)
async def test_custom_base_must_be_an_existing_sealed_template(
    pg_dsn: str, templates: _TemplateHarness, base_state: str
) -> None:
    label = base_state.replace("-", "_")
    schema = f"tq_base_guard_{label}"
    base_name = f"tq_base_{_run_token()}_{label}"
    target = _template_name(schema=schema, base_template=base_name)
    templates.templates.append(target)
    await _execute(pg_dsn, f'DROP DATABASE IF EXISTS "{base_name}" WITH (FORCE)')
    try:
        if base_state != "missing":
            await _create_database(pg_dsn, base_name)
        if base_state == "marked-but-connectable":
            await _execute(pg_dsn, f'ALTER DATABASE "{base_name}" WITH IS_TEMPLATE = true')

        # A crashed build's debris in the target's place: the base guard runs
        # before the discard, so this must survive the refusal untouched.
        await _drop_template(pg_dsn, target)
        await _create_database(pg_dsn, target)
        partial = await _template_state(pg_dsn, target)
        assert partial is not None

        with pytest.raises(ValueError) as excinfo:
            await _ensure_template(pg_dsn, schema=schema, base_template=base_name)

        assert base_name in str(excinfo.value), "the refusal must name the rejected base"
        survived = await _template_state(pg_dsn, target)
        assert survived is not None, (
            "a rejected base must not cost the caller its existing incomplete target"
        )
        assert int(survived["oid"]) == int(partial["oid"])
    finally:
        if base_state != "missing":
            with contextlib.suppress(Exception):
                await _execute(pg_dsn, f'ALTER DATABASE "{base_name}" WITH IS_TEMPLATE = false')
            await _execute(pg_dsn, f'DROP DATABASE IF EXISTS "{base_name}" WITH (FORCE)')


async def test_custom_base_build_retries_object_in_use(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    schema = "tq_base_retry"
    pre_db = await templates.ensure(schema=schema, phase="pre")
    connections = _install_failing_clone_connection(monkeypatch, failures=2)

    post_db = await templates.ensure(schema=schema, phase="post", base_template=pre_db)

    assert post_db == _template_name(schema=schema, phase="post", base_template=pre_db)
    assert _create_database_attempts(connections) == 3, (
        "a custom-base build must retry the transient 55006 clone failure"
    )
    assert [
        event["attempt"] for event in structlog_capture if event["event"] == "template-clone-retry"
    ] == [1, 2]
    assert not any(
        "pg_terminate_backend" in statement.lower()
        for connection in connections
        for statement in connection.statements
    ), "a custom-base build must never terminate foreign sessions"
    state = await _template_state(pg_dsn, post_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True
    assert bool(state["datallowconn"]) is False


async def test_sealed_chained_template_survives_its_base_and_is_reused(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    schema = "tq_chain_independent"
    pre_db = await templates.ensure(schema=schema, phase="pre")
    post_db = await templates.ensure(schema=schema, phase="post", base_template=pre_db)
    child_before = await _template_state(pg_dsn, post_db)
    assert child_before is not None

    await _drop_template(pg_dsn, pre_db)
    templates.templates.remove(pre_db)
    assert await _template_state(pg_dsn, pre_db) is None

    child_after = await _template_state(pg_dsn, post_db)
    assert child_after is not None, "dropping a base template must not cascade to a sealed child"
    assert int(child_after["oid"]) == int(child_before["oid"])

    reused = await templates.ensure(schema=schema, phase="post", base_template=pre_db)
    assert reused == post_db
    reused_state = await _template_state(pg_dsn, post_db)
    assert reused_state is not None
    assert int(reused_state["oid"]) == int(child_before["oid"]), (
        "a sealed child must be reused even after its base_template was dropped"
    )


class _CancellingConnection:
    """Delegating connection that cancels its caller at one database stage."""

    def __init__(self, inner: asyncpg.Connection, *, cancel_on: str) -> None:
        self._inner = inner
        self._cancel_on = cancel_on

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        normalized = query.lstrip().upper()
        if (self._cancel_on == "unlock" and normalized.startswith("SELECT PG_ADVISORY_UNLOCK")) or (
            self._cancel_on == "drop" and normalized.startswith("DROP DATABASE")
        ):
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        return await self._inner.execute(query, *args, **kwargs)

    async def close(self) -> None:
        if self._cancel_on == "close":
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        await self._inner.close()


class _CreateFailingConnection:
    """Delegating connection that rejects its first ``failures`` CREATE DATABASE
    statements with PostgreSQL's object-in-use (55006) error."""

    def __init__(self, inner: asyncpg.Connection, *, failures: int) -> None:
        self._inner = inner
        self._remaining = failures
        self.statements: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        self.statements.append(query)
        if query.lstrip().upper().startswith("CREATE DATABASE") and self._remaining > 0:
            self._remaining -= 1
            raise asyncpg.exceptions.ObjectInUseError(
                "source database is being accessed by other users"
            )
        return await self._inner.execute(query, *args, **kwargs)


class _DropFailingConnection:
    """Delegating connection that fails DROP and optionally seal restoration."""

    def __init__(
        self,
        inner: asyncpg.Connection,
        *,
        error: Exception,
        restore_error: Exception | None = None,
        on_drop_failure: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._error = error
        self._restore_error = restore_error
        self._on_drop_failure = on_drop_failure
        self._failed = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        normalized = query.lstrip().upper()
        if not self._failed and normalized.startswith("DROP DATABASE"):
            self._failed = True
            if self._on_drop_failure is not None:
                self._on_drop_failure()
            raise self._error
        if (
            self._restore_error is not None
            and normalized.startswith("ALTER DATABASE")
            and "IS_TEMPLATE = TRUE" in normalized
        ):
            raise self._restore_error
        return await self._inner.execute(query, *args, **kwargs)


def _install_failing_clone_connection(
    monkeypatch: pytest.MonkeyPatch, *, failures: int
) -> list[_CreateFailingConnection]:
    created: list[_CreateFailingConnection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        wrapper = _CreateFailingConnection(inner, failures=failures)
        created.append(wrapper)
        return wrapper

    monkeypatch.setattr(asyncpg, "connect", _connect)
    return created


def _create_database_attempts(connections: list[_CreateFailingConnection]) -> int:
    return sum(
        1
        for connection in connections
        for statement in connection.statements
        if statement.lstrip().upper().startswith("CREATE DATABASE")
    )


async def test_clone_retries_object_in_use_without_terminating_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {"schema": "tq_retry", "extra_fingerprint": "retry"}
    await templates.ensure(**params)
    connections = _install_failing_clone_connection(monkeypatch, failures=2)

    scratch_dsn = await templates.clone(_scratch_name("retry_scratch"), clone_attempts=5, **params)

    assert _create_database_attempts(connections) == 3
    retries = [event for event in structlog_capture if event["event"] == "template-clone-retry"]
    assert len(retries) == 2
    assert {event["attempt"] for event in retries} == {1, 2}
    assert not any(
        "pg_terminate_backend" in statement.lower()
        for connection in connections
        for statement in connection.statements
    ), "the clone must never terminate foreign sessions"

    conn = await asyncpg.connect(scratch_dsn)
    try:
        assert await conn.fetchval("SELECT to_regclass($1)", "tq_retry.jobs") is not None
    finally:
        await conn.close()
    await templates.drop_scratch(_scratch_name("retry_scratch"))


async def test_clone_gives_up_after_the_attempt_bound(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {"schema": "tq_retry_bound", "extra_fingerprint": "bounded"}
    await templates.ensure(**params)
    connections = _install_failing_clone_connection(monkeypatch, failures=10)
    scratch_name = _scratch_name("retry_bound_scratch")

    with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
        await _clone_scratch(pg_dsn, scratch_name, clone_attempts=3, **params)

    assert _create_database_attempts(connections) == 3
    assert (
        len([event for event in structlog_capture if event["event"] == "template-clone-retry"]) == 2
    )
    assert await _template_state(pg_dsn, scratch_name) is None
    password = urlsplit(pg_dsn).password
    if password:
        assert password not in str(excinfo.value)
        assert password not in repr(structlog_capture)


async def test_clone_retries_remain_bounded_for_large_attempt_counts(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    params: dict[str, Any] = {"schema": "tq_retry_large", "extra_fingerprint": "large-bounded"}
    await templates.ensure(**params)
    # Past 1024 doublings the pre-fix float conversion overflowed before the
    # delay cap could apply, so the attempt bound must cross that boundary.
    connections = _install_failing_clone_connection(monkeypatch, failures=1026)
    scratch_name = _scratch_name("retry_large_scratch")

    async def _skip_delay(_delay: float) -> None:
        return None

    patch_ns(monkeypatch, template_module, "asyncio", sleep=_skip_delay)
    monkeypatch.setattr(template_module, "logger", structlog.testing.CapturingLogger())
    with pytest.raises(asyncpg.exceptions.ObjectInUseError):
        await _clone_scratch(pg_dsn, scratch_name, clone_attempts=1026, **params)

    assert _create_database_attempts(connections) == 1026
    assert await _template_state(pg_dsn, scratch_name) is None


# ── Crash recovery ───────────────────────────────────────────────────────


async def test_ensure_replaces_an_unsealed_partial_template(
    pg_dsn: str,
    templates: _TemplateHarness,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {"schema": "tq_crash_unsealed", "extra_fingerprint": "partial"}
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)

    await _create_database(pg_dsn, tpl_db)
    partial = await _template_state(pg_dsn, tpl_db)
    assert partial is not None
    assert bool(partial["datistemplate"]) is False

    rebuilt = await templates.ensure(**params)
    assert rebuilt == tpl_db

    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True
    assert bool(state["datallowconn"]) is False
    assert int(state["oid"]) != int(partial["oid"]), (
        "an incomplete database must be replaced, not sealed as if its build had finished"
    )
    assert [
        event["event"]
        for event in structlog_capture
        if event["event"] == "template-db-incomplete-replaced"
    ] == ["template-db-incomplete-replaced"]

    scratch_dsn = await templates.clone(
        _scratch_name("crash_unsealed_clone"),
        schema=params["schema"],
        extra_fingerprint=params["extra_fingerprint"],
    )
    conn = await asyncpg.connect(scratch_dsn)
    try:
        assert (
            int(await conn.fetchval("SELECT count(*) FROM tq_crash_unsealed.schema_migrations")) > 0
        )
    finally:
        await conn.close()
    await templates.drop_scratch(_scratch_name("crash_unsealed_clone"))


async def test_ensure_replaces_a_template_marked_but_connectable(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_crash_marked", "extra_fingerprint": "marked"}
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)

    await _create_database(pg_dsn, tpl_db)
    await _execute(pg_dsn, f'ALTER DATABASE "{tpl_db}" WITH IS_TEMPLATE = true')
    marked = await _template_state(pg_dsn, tpl_db)
    assert marked is not None
    assert bool(marked["datistemplate"]) is True
    assert bool(marked["datallowconn"]) is True

    rebuilt = await templates.ensure(**params)
    assert rebuilt == tpl_db
    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True
    assert bool(state["datallowconn"]) is False
    assert int(state["oid"]) != int(marked["oid"])


async def test_failed_extra_setup_removes_the_partial_template_and_propagates(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_crash_setup", "extra_fingerprint": "setup-failure"}
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)
    failure = RuntimeError("hypertable conversion failed")

    async def _failing_setup(conn: asyncpg.Connection, schema: str) -> None:
        await conn.execute(f'CREATE TABLE "{schema}".half_built (id integer)')
        raise failure

    with pytest.raises(RuntimeError) as excinfo:
        await _ensure_template(pg_dsn, extra_setup=_failing_setup, **params)

    assert excinfo.value is failure, "the original setup failure must not be masked"
    assert await _template_state(pg_dsn, tpl_db) is None, (
        "the partial database must be removed so the next run can build cleanly"
    )

    # The name is immediately rebuildable with a working setup.
    async def _working_setup(conn: asyncpg.Connection, schema: str) -> None:
        await conn.execute(f'CREATE TABLE "{schema}".half_built (id integer)')

    rebuilt = await _ensure_template(pg_dsn, extra_setup=_working_setup, **params)
    assert rebuilt == tpl_db
    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True


@pytest.mark.parametrize("cancel_on", ["unlock", "close"])
async def test_cancellation_during_cleanup_still_closes_the_admin_connection(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    cancel_on: str,
) -> None:
    params: dict[str, Any] = {"schema": "tq_unlock_cancel", "extra_fingerprint": "cancelled"}
    await templates.ensure(**params)
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _CancellingConnection(inner, cancel_on=cancel_on)

    monkeypatch.setattr(asyncpg, "connect", _connect)
    try:
        with pytest.raises(asyncio.CancelledError):
            await _ensure_template(pg_dsn, **params)

        assert len(connections) == 1
        assert connections[0].is_closed(), (
            "cancellation during cleanup must close the session that owns the advisory lock"
        )
    finally:
        for conn in connections:
            await conn.close()


async def test_cancelled_extra_setup_removes_partial_template_and_releases_lock(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_crash_cancel", "extra_fingerprint": "cancelled"}
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)

    async def _cancel_setup(conn: asyncpg.Connection, schema: str) -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)

    build = asyncio.create_task(_ensure_template(pg_dsn, extra_setup=_cancel_setup, **params))
    with pytest.raises(asyncio.CancelledError):
        await build

    assert await _template_state(pg_dsn, tpl_db) is None, (
        "cancellation must clean up the partial database"
    )
    rebuilt = await _ensure_template(pg_dsn, lock_timeout_secs=1, **params)
    assert rebuilt == tpl_db, "cancellation must release the template build lock"


async def test_failed_drop_template_preserves_seal_and_reuses_template(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_drop_failed_seal",
        "extra_fingerprint": "drop-failed-seal",
    }
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    await templates.ensure(**params)

    before = await _template_state(pg_dsn, tpl_db)
    assert before is not None
    assert bool(before["datistemplate"]) is True
    assert bool(before["datallowconn"]) is False
    original_oid = int(before["oid"])

    drop_error = asyncpg.exceptions.QueryCanceledError(
        "canceling statement due to statement timeout"
    )
    real_connect = asyncpg.connect

    async def _connect_failing_drop(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        return _DropFailingConnection(inner, error=drop_error)

    with monkeypatch.context() as scoped:
        scoped.setattr(asyncpg, "connect", _connect_failing_drop)
        with pytest.raises(asyncpg.exceptions.QueryCanceledError) as excinfo:
            await _drop_template(pg_dsn, tpl_db)
    assert excinfo.value is drop_error

    after_failed_drop = await _template_state(pg_dsn, tpl_db)
    assert after_failed_drop is not None
    assert bool(after_failed_drop["datistemplate"]) is True, (
        "a failed explicit drop must restore the template seal"
    )
    assert bool(after_failed_drop["datallowconn"]) is False

    reused = await _ensure_template(pg_dsn, **params)
    assert reused == tpl_db
    after_ensure = await _template_state(pg_dsn, tpl_db)
    assert after_ensure is not None
    assert int(after_ensure["oid"]) == original_oid, (
        "the next ensure must reuse the sealed template instead of rebuilding it"
    )
    assert not any(
        event["event"] == "template-db-incomplete-replaced" for event in structlog_capture
    )


async def test_cancelled_drop_template_restores_the_seal(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_drop_cancelled",
        "extra_fingerprint": "drop-cancelled",
    }
    tpl_db = await templates.ensure(**params)
    real_connect = asyncpg.connect

    async def _connect_cancelling_drop(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        return _CancellingConnection(inner, cancel_on="drop")

    with monkeypatch.context() as scoped:
        scoped.setattr(asyncpg, "connect", _connect_cancelling_drop)
        with pytest.raises(asyncio.CancelledError):
            await _drop_template(pg_dsn, tpl_db)

    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True
    assert bool(state["datallowconn"]) is False


async def test_failed_drop_template_logs_when_seal_restoration_fails(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_drop_restore_failed",
        "extra_fingerprint": "drop-restore-failed",
    }
    tpl_db = await templates.ensure(**params)
    drop_error = asyncpg.exceptions.QueryCanceledError(
        "canceling statement due to statement timeout"
    )
    restore_error = RuntimeError("seal restore failed")
    real_connect = asyncpg.connect

    async def _connect_failing_drop_and_restore(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        return _DropFailingConnection(
            inner,
            error=drop_error,
            restore_error=restore_error,
        )

    with monkeypatch.context() as scoped:
        scoped.setattr(asyncpg, "connect", _connect_failing_drop_and_restore)
        with pytest.raises(asyncpg.exceptions.QueryCanceledError) as excinfo:
            await _drop_template(pg_dsn, tpl_db)

    assert excinfo.value is drop_error, "a restore failure must not replace the drop error"
    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is False
    assert bool(state["datallowconn"]) is False
    events = [
        event for event in structlog_capture if event["event"] == "template-seal-restore-failed"
    ]
    assert len(events) == 1
    assert events[0]["template"] == tpl_db
    assert events[0]["host"] == urlsplit(pg_dsn).hostname
    assert events[0]["error"] == repr(restore_error)


async def test_failed_drop_template_does_not_seal_a_marked_but_connectable_database(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_drop_failed_unsealed",
        "extra_fingerprint": "drop-failed-unsealed",
    }
    tpl_db = _template_name(**params)
    await _drop_template(pg_dsn, tpl_db)
    templates.templates.append(tpl_db)

    # A crashed build's debris: marked as a template but still connectable,
    # i.e. never sealed.
    await _create_database(pg_dsn, tpl_db)
    await _execute(pg_dsn, f'ALTER DATABASE "{tpl_db}" WITH IS_TEMPLATE = true')

    drop_error = asyncpg.exceptions.QueryCanceledError(
        "canceling statement due to statement timeout"
    )
    real_connect = asyncpg.connect

    async def _connect_failing_drop(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        return _DropFailingConnection(inner, error=drop_error)

    with monkeypatch.context() as scoped:
        scoped.setattr(asyncpg, "connect", _connect_failing_drop)
        with pytest.raises(asyncpg.exceptions.QueryCanceledError) as excinfo:
            await _drop_template(pg_dsn, tpl_db)
    assert excinfo.value is drop_error

    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is False, (
        "a marked-but-connectable database is a partial build, not a sealed "
        "template; a failed drop must not re-mark it as one"
    )
    assert bool(state["datallowconn"]) is True


# ── Destructive guards against the real cluster ──────────────────────────


async def test_clone_refuses_a_duplicate_target_without_echoing_credentials(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_duplicate", "extra_fingerprint": "duplicate"}
    await templates.ensure(**params)
    scratch_name = _scratch_name("duplicate_scratch")
    await _drop_quietly(pg_dsn, scratch_name)
    await templates.clone(scratch_name, **params)

    with pytest.raises(asyncpg.exceptions.DuplicateDatabaseError) as excinfo:
        await _clone_scratch(pg_dsn, scratch_name, **params)

    password = urlsplit(pg_dsn).password
    if password:
        assert password not in str(excinfo.value), "an error must never echo the DSN password"
    await templates.drop_scratch(scratch_name)


async def test_drop_scratch_refuses_the_connection_own_database(pg_dsn: str) -> None:
    own_database = await _fetchval(pg_dsn, "SELECT current_database()")
    with pytest.raises(ValueError, match="own database"):
        await drop_scratch_db(pg_dsn, str(own_database))
    assert await _template_state(pg_dsn, str(own_database)) is not None


async def test_drop_scratch_refuses_a_template_marked_database(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_guard_template", "extra_fingerprint": "guard"}
    tpl_db = await templates.ensure(**params)

    with pytest.raises(ValueError, match="marked as a template"):
        # tpl_db uses the run-scoped tq_tmpl_* prefix, outside the
        # always-protected tq_tpl_ namespace, so the datistemplate guard is
        # the one that fires.
        await drop_scratch_db(pg_dsn, tpl_db)

    assert await _template_state(pg_dsn, tpl_db) is not None
    await _drop_template(pg_dsn, tpl_db)
    assert await _template_state(pg_dsn, tpl_db) is None


async def test_drop_template_refuses_the_connection_own_database(pg_dsn: str) -> None:
    own_database = str(await _fetchval(pg_dsn, "SELECT current_database()"))
    with pytest.raises(ValueError, match="own database"):
        await drop_template_db(pg_dsn, own_database, expected_prefix=own_database)


# ── Blocked-drop diagnostics ─────────────────────────────────────────────

_BLOCKED_APPLICATION_NAME = "tq-drop-holder"

#: A role name carrying an ANSI escape and a newline: both are legal in a quoted
#: PostgreSQL identifier and both would forge a log line unsanitized.
_HOSTILE_ROLE = "tq_holder\x1b[31m\nforged"

_LOCK_WAIT_TIMEOUT_SECS = 10.0
_LOCK_WAIT_POLL_INTERVAL_SECS = 0.05

_DIAGNOSTIC_SESSION_FIELDS = frozenset(
    {
        "pid",
        "usename",
        "application_name",
        "state",
        "wait_event_type",
        "wait_event",
        "backend_type",
        "xact_start",
        "state_change",
        "blocking_pids",
    }
)


_BLOCKED_DROP_CASES = [
    pytest.param("in-use", "in_use", id="object-in-use"),
    pytest.param("statement-timeout", "timeout", id="statement-timeout"),
    pytest.param("command-timeout", "timeout", id="command-timeout"),
]


def _drop_error(failure: str) -> Exception:
    """The failure a ``DROP DATABASE`` of a held-open database raises.

    ``statement-timeout`` is the server giving up on the drop statement and
    ``command-timeout`` is asyncpg's own local bound on it: both mean the drop
    ran out of time and must report the same reason.
    """
    if failure == "in-use":
        return asyncpg.exceptions.ObjectInUseError(
            "source database is being accessed by other users"
        )
    if failure == "statement-timeout":
        return asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout")
    return TimeoutError("the database drop exceeded its command timeout")


def _install_blocked_drop(
    monkeypatch: pytest.MonkeyPatch,
    *,
    error: Exception,
    on_drop_failure: Callable[[], None] | None = None,
) -> list[asyncpg.Connection]:
    """Make the first ``DROP DATABASE`` fail with *error*, recording connections."""
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _DropFailingConnection(inner, error=error, on_drop_failure=on_drop_failure)

    monkeypatch.setattr(asyncpg, "connect", _connect)
    return connections


async def _drop_database(admin_dsn: str, db_name: str, *, operation: str) -> None:
    if operation == "scratch":
        await drop_scratch_db(admin_dsn, db_name)
    else:
        await _drop_template(admin_dsn, db_name)


async def _create_drop_target(
    admin_dsn: str, templates: _TemplateHarness, *, operation: str, label: str
) -> str:
    """Create a database the blocked-drop tests can drop, registered for teardown.

    A template target is marked as a template but left connectable: a sealed
    template refuses every connection, so the marked-but-connectable shape of a
    crashed build is the one a session can actually hold open.
    """
    if operation == "scratch":
        db_name = _scratch_name(label)
        templates.scratch.append(db_name)
    else:
        db_name = f"{_template_prefix()}{label}"
        templates.templates.append(db_name)
    await _create_database(admin_dsn, db_name)
    if operation == "template":
        await _execute(admin_dsn, f'ALTER DATABASE "{db_name}" WITH IS_TEMPLATE = true')
    return db_name


@contextlib.asynccontextmanager
async def _blocking_session(
    admin_dsn: str, db_name: str, *, application_name: str
) -> AsyncGenerator[asyncpg.Connection]:
    """A session holding an open transaction on *db_name*."""
    conn = await asyncpg.connect(
        admin_dsn, database=db_name, server_settings={"application_name": application_name}
    )
    try:
        transaction = conn.transaction()
        await transaction.start()
        yield conn
    finally:
        await conn.close()


class _UnsealFailingConnection:
    """Delegating connection whose template unseal statement is cancelled."""

    def __init__(self, inner: asyncpg.Connection, *, error: Exception) -> None:
        self._inner = inner
        self._error = error

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        normalized = query.lstrip().upper()
        if normalized.startswith("ALTER DATABASE") and "IS_TEMPLATE = FALSE" in normalized:
            raise self._error
        return await self._inner.execute(query, *args, **kwargs)


class _ReadFailingConnection:
    """Delegating connection whose ``pg_stat_activity`` read is refused."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        raise asyncpg.exceptions.InsufficientPrivilegeError(
            "permission denied for table pg_stat_activity"
        )


class _HangingReadConnection:
    """Delegating connection whose catalog read and optionally close never finish."""

    def __init__(self, inner: Any, *, hang_close: bool = False) -> None:
        self._inner = inner
        self._hang_close = hang_close

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        await asyncio.Future()

    async def close(self) -> None:
        if self._hang_close:
            await asyncio.Future()
        await self._inner.close()


class _CloseFailingConnection:
    """Delegating connection whose graceful close fails with sensitive text."""

    def __init__(self, inner: Any, *, error: Exception) -> None:
        self._inner = inner
        self._error = error

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def close(self) -> None:
        raise self._error


async def _wait_until_lock_wait(admin_dsn: str, backend_pid: int) -> None:
    """Wait, bounded, until *backend_pid* is parked on a lock."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _LOCK_WAIT_TIMEOUT_SECS
    while loop.time() < deadline:
        wait_event_type = await _fetchval(
            admin_dsn,
            "SELECT wait_event_type FROM pg_catalog.pg_stat_activity WHERE pid = $1",
            backend_pid,
        )
        if wait_event_type == "Lock":
            return
        await asyncio.sleep(_LOCK_WAIT_POLL_INTERVAL_SECS)
    raise AssertionError(f"backend {backend_pid} never parked on a lock")


@pytest.mark.parametrize("operation", ["scratch", "template"])
@pytest.mark.parametrize(("drop_failure", "reason"), _BLOCKED_DROP_CASES)
async def test_blocked_drop_reports_the_sessions_holding_the_database(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    operation: str,
    drop_failure: str,
    reason: str,
) -> None:
    """Both drop paths report one bounded snapshot and re-raise the drop error.

    The snapshot is the operator's only view of who holds the database, so it
    names the real session and its state while never carrying the SQL text or
    the client address ``pg_stat_activity`` also holds.
    """
    sentinel = f"sentinel_pii_marker_{operation}_{drop_failure.replace('-', '_')}"
    application_name = f"{_BLOCKED_APPLICATION_NAME}-{operation}-{drop_failure}"
    db_name = await _create_drop_target(
        pg_dsn, templates, operation=operation, label=f"blocked_{drop_failure.replace('-', '_')}"
    )

    async with _blocking_session(pg_dsn, db_name, application_name=application_name) as holder:
        holder_pid = int(await holder.fetchval("SELECT pg_backend_pid()"))
        client_address = await holder.fetchval("SELECT inet_client_addr()")
        assert client_address is not None, "the network holder must have a client address"
        usename = str(await holder.fetchval("SELECT current_user"))
        # Why last: pg_stat_activity.query holds the most recent statement, so
        # the sentinel must be what this session last ran.
        await holder.execute(f"SELECT '{sentinel}'")
        visible_query = await _fetchval(
            pg_dsn,
            "SELECT query FROM pg_catalog.pg_stat_activity WHERE pid = $1",
            holder_pid,
        )
        assert sentinel in str(visible_query), (
            "positive control: the holder's SQL text is visible and must stay out of the event"
        )

        drop_error = _drop_error(drop_failure)
        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=drop_error)
            with pytest.raises(type(drop_error)) as excinfo:
                await _drop_database(pg_dsn, db_name, operation=operation)

    assert excinfo.value is drop_error, "a blocked drop must re-raise its own error"

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1, "one blocked drop reports exactly one diagnostic"
    event = reported[0]
    assert set(event) == {
        "event",
        "log_level",
        "operation",
        "reason",
        "database",
        "host",
        "sessions",
        "session_count",
        "session_limit",
    }, "the event must carry only its structured contract and capture metadata"
    assert event["operation"] == operation
    assert event["reason"] == reason
    assert event["database"] == db_name
    assert event["host"] == urlsplit(pg_dsn).hostname
    assert event["session_limit"] == 20
    assert event["session_count"] == 1, "the blocking session is the database's only session"

    sessions = event["sessions"]
    assert len(sessions) == 1
    session = sessions[0]
    assert set(session) == _DIAGNOSTIC_SESSION_FIELDS, (
        "the snapshot must carry no query text, query id, or client address field"
    )
    assert session["pid"] == holder_pid
    assert session["usename"] == usename
    assert session["application_name"] == application_name
    assert session["state"] == "idle in transaction"
    assert session["wait_event_type"] == "Client"
    assert session["wait_event"] == "ClientRead"
    assert session["backend_type"] == "client backend"
    assert datetime.fromisoformat(session["xact_start"]).tzinfo is not None, (
        "timestamps must be ISO-8601 with their zone"
    )
    assert datetime.fromisoformat(session["state_change"]).tzinfo is not None
    assert session["blocking_pids"] == []
    assert sentinel not in repr(structlog_capture), (
        "the holder's SQL text must never reach a log record"
    )
    assert str(client_address) not in repr(sessions), (
        "the holder's client address must never reach the session payload"
    )


async def test_blocked_drop_reports_a_real_lock_wait_and_its_blocking_pid(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A waiting session's wait event and blocking pid reach the snapshot."""
    db_name = await _create_drop_target(pg_dsn, templates, operation="scratch", label="lock_wait")
    holder = await asyncpg.connect(
        pg_dsn, database=db_name, server_settings={"application_name": "tq-lock-holder"}
    )
    waiter: asyncpg.Connection | None = None
    blocked_statement: asyncio.Task[Any] | None = None
    try:
        await holder.execute("CREATE TABLE lock_holder (id integer)")
        await holder.execute("INSERT INTO lock_holder VALUES (1)")
        holder_transaction = holder.transaction()
        await holder_transaction.start()
        await holder.execute("LOCK TABLE lock_holder IN ACCESS EXCLUSIVE MODE")
        holder_pid = int(await holder.fetchval("SELECT pg_backend_pid()"))

        waiter = await asyncpg.connect(
            pg_dsn, database=db_name, server_settings={"application_name": "tq-lock-waiter"}
        )
        waiter_pid = int(await waiter.fetchval("SELECT pg_backend_pid()"))
        blocked_statement = asyncio.create_task(waiter.execute("SELECT id FROM lock_holder"))
        await _wait_until_lock_wait(pg_dsn, waiter_pid)

        drop_error = _drop_error("in-use")
        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=drop_error)
            with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
                await drop_scratch_db(pg_dsn, db_name)
        assert excinfo.value is drop_error
    finally:
        if blocked_statement is not None:
            blocked_statement.cancel()
            with contextlib.suppress(BaseException):
                await blocked_statement
        if waiter is not None:
            await waiter.close()
        await holder.close()

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1
    sessions = reported[0]["sessions"]
    assert reported[0]["session_count"] == 2
    assert [session["application_name"] for session in sessions] == [
        "tq-lock-holder",
        "tq-lock-waiter",
    ], "the oldest transaction must be reported first"
    lock_holder, lock_waiter = sessions
    assert lock_holder["pid"] == holder_pid
    assert lock_holder["blocking_pids"] == []
    assert lock_waiter["pid"] == waiter_pid
    assert lock_waiter["wait_event_type"] == "Lock"
    assert lock_waiter["wait_event"] == "relation"
    assert lock_waiter["blocking_pids"] == [holder_pid], (
        "the blocked session must name the backend that holds its lock"
    )


async def test_blocked_drop_snapshot_limits_twenty_one_sessions_to_twenty(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The snapshot's row cap is enforced by the query, not just its metadata."""
    db_name = await _create_drop_target(
        pg_dsn, templates, operation="scratch", label="session_limit"
    )
    holders: list[asyncpg.Connection] = []
    try:
        for index in range(21):
            holder = await asyncpg.connect(
                pg_dsn,
                database=db_name,
                server_settings={"application_name": f"tq-session-cap-{index}"},
            )
            holders.append(holder)
        holder_pids = [int(await holder.fetchval("SELECT pg_backend_pid()")) for holder in holders]

        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=_drop_error("in-use"))
            with pytest.raises(asyncpg.exceptions.ObjectInUseError):
                await drop_scratch_db(pg_dsn, db_name)
    finally:
        await asyncio.gather(*(holder.close() for holder in holders))

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1
    event = reported[0]
    assert event["session_limit"] == 20
    assert event["session_count"] == 20
    assert len(event["sessions"]) == 20
    assert [session["pid"] for session in event["sessions"]] == sorted(holder_pids)[:20]


@pytest.mark.parametrize("operation", ["scratch", "template"])
async def test_non_blocking_drop_failures_open_no_diagnostic_connection(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    operation: str,
) -> None:
    """A permission failure is not a blocked drop and earns no second connection."""
    db_name = await _create_drop_target(
        pg_dsn, templates, operation=operation, label="privilege_failure"
    )
    failure = asyncpg.exceptions.InsufficientPrivilegeError("must be owner of database")
    connections = _install_blocked_drop(monkeypatch, error=failure)

    with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError) as excinfo:
        await _drop_database(pg_dsn, db_name, operation=operation)

    assert excinfo.value is failure
    assert len(connections) == 1, "only the drop's own connection may be opened"
    assert [
        event["event"] for event in structlog_capture if event["event"].startswith("database-drop-")
    ] == []


async def test_template_unseal_timeout_does_not_report_a_blocked_drop(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Only the DROP statement's failures trigger drop diagnostics."""
    tpl_db = await templates.ensure(schema="tq_unseal_timeout", extra_fingerprint="unseal-timeout")
    failure = asyncpg.exceptions.QueryCanceledError("canceling unseal due to statement timeout")
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _UnsealFailingConnection(inner, error=failure)

    monkeypatch.setattr(asyncpg, "connect", _connect)
    with pytest.raises(asyncpg.exceptions.QueryCanceledError) as excinfo:
        await _drop_template(pg_dsn, tpl_db)

    assert excinfo.value is failure
    assert len(connections) == 1, "an unseal failure must not open a diagnostic connection"
    assert not any(event["event"].startswith("database-drop-") for event in structlog_capture), (
        "a failure before DROP DATABASE is not a blocked drop"
    )


@pytest.mark.parametrize(
    ("diagnostic_failure", "error_type"),
    [
        pytest.param("connection-refused", "ConnectionRefusedError", id="connection-refused"),
        pytest.param("cancelled", "CancelledError", id="cancelled"),
        pytest.param("query-failed", "InsufficientPrivilegeError", id="query-failed"),
    ],
)
async def test_failed_diagnostics_keep_the_drop_error_and_the_template_seal(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    diagnostic_failure: str,
    error_type: str,
) -> None:
    """A diagnostic that fails is reported by type only and changes nothing else.

    A snapshot that cannot open its connection, is cancelled, or reaches the
    catalog and is refused there all report the same way - and the last of
    those must still close the session it did open.
    """
    params: dict[str, Any] = {"schema": "tq_diag_failed", "extra_fingerprint": "diag-failed"}
    tpl_db = await templates.ensure(**params)
    drop_error = _drop_error("in-use")
    drop_failed: list[bool] = []
    opened: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        if drop_failed and diagnostic_failure == "connection-refused":
            raise ConnectionRefusedError("the diagnostic connection was refused")
        if drop_failed and diagnostic_failure == "cancelled":
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        inner = await real_connect(dsn, **kwargs)
        opened.append(inner)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        return _ReadFailingConnection(conn) if drop_failed else conn

    baseline = await _session_count(pg_dsn)
    with monkeypatch.context() as scoped:
        scoped.setattr(asyncpg, "connect", _connect)
        with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
            await _drop_template(pg_dsn, tpl_db)

    assert excinfo.value is drop_error, "a failed diagnostic must not replace the drop error"
    reported = [
        event["event"] for event in structlog_capture if event["event"].startswith("database-drop-")
    ]
    assert reported == ["database-drop-diagnostics-failed"], (
        "a failed snapshot reports itself instead of a snapshot it never read"
    )
    failure_event = next(
        event for event in structlog_capture if event["event"] == "database-drop-diagnostics-failed"
    )
    assert failure_event["operation"] == "template"
    assert failure_event["reason"] == "in_use"
    assert failure_event["database"] == tpl_db
    assert failure_event["error_type"] == error_type
    assert "connection was refused" not in repr(structlog_capture), (
        "a diagnostic's own error text must never be logged"
    )
    assert "permission denied" not in repr(structlog_capture)

    state = await _template_state(pg_dsn, tpl_db)
    assert state is not None
    assert bool(state["datistemplate"]) is True, "the template seal must still be restored"
    assert bool(state["datallowconn"]) is False
    assert len(opened) == (2 if diagnostic_failure == "query-failed" else 1)
    assert all(conn.is_closed() for conn in opened), (
        "the diagnostic must close the session it opened even when its read fails"
    )
    assert await _session_count(pg_dsn) == baseline


@pytest.mark.parametrize("hang_close", [False, True], ids=["read", "close-after-read-timeout"])
async def test_hanging_diagnostic_read_times_out_and_closes_its_connection(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
    hang_close: bool,
) -> None:
    """The overall bound covers a stuck read and cleanup at the expired deadline."""
    db_name = await _create_drop_target(
        pg_dsn,
        templates,
        operation="scratch",
        label=f"diagnostic_timeout_{'close' if hang_close else 'read'}",
    )
    drop_error = _drop_error("in-use")
    drop_failed: list[bool] = []
    opened: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        opened.append(inner)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        return _HangingReadConnection(conn, hang_close=hang_close) if drop_failed else conn

    monkeypatch.setattr(asyncpg, "connect", _connect)
    try:
        with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
            # The outer bound is only a test safeguard. If the diagnostic's own
            # bound disappears, its cancellation is reported as CancelledError.
            await asyncio.wait_for(
                drop_scratch_db(pg_dsn, db_name, operation_timeout_secs=0.2), timeout=3
            )

        assert excinfo.value is drop_error
        failures = [
            event
            for event in structlog_capture
            if event["event"] == "database-drop-diagnostics-failed"
        ]
        assert len(failures) == 1
        assert failures[0]["error_type"] == "TimeoutError"
        assert len(opened) == 2
        assert all(conn.is_closed() for conn in opened)
    finally:
        for conn in opened:
            conn.terminate()


async def test_failed_diagnostic_close_is_sanitized_and_terminates_the_session(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A close failure must not leak its message or leave the diagnostic session open."""
    db_name = await _create_drop_target(
        pg_dsn, templates, operation="scratch", label="diagnostic_close_failure"
    )
    drop_error = _drop_error("in-use")
    close_error = RuntimeError("diagnostic_close_sensitive_marker")
    drop_failed: list[bool] = []
    opened: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        opened.append(inner)
        conn = _DropFailingConnection(
            inner, error=drop_error, on_drop_failure=lambda: drop_failed.append(True)
        )
        return _CloseFailingConnection(conn, error=close_error) if drop_failed else conn

    monkeypatch.setattr(asyncpg, "connect", _connect)
    try:
        with pytest.raises(asyncpg.exceptions.ObjectInUseError) as excinfo:
            await drop_scratch_db(pg_dsn, db_name)

        assert excinfo.value is drop_error
        assert str(close_error) not in repr(structlog_capture)
        assert len(opened) == 2
        assert all(conn.is_closed() for conn in opened)
        failures = [
            event
            for event in structlog_capture
            if event["event"] == "database-drop-diagnostics-failed"
        ]
        assert len(failures) == 1
        assert failures[0]["error_type"] == "RuntimeError"
        assert not any(event["event"] == "database-drop-blocked" for event in structlog_capture), (
            "a snapshot whose connection could not be closed has not completed successfully"
        )
    finally:
        for conn in opened:
            conn.terminate()


async def test_repeated_blocked_drops_leak_no_diagnostic_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """Every blocked drop closes its diagnostic session, run after run."""
    baseline = await _session_count(pg_dsn)
    # Why: a counter that can never move would make every later assertion vacuous.
    live_session = await asyncpg.connect(pg_dsn)
    try:
        assert await _session_count(pg_dsn) == baseline + 1
    finally:
        await live_session.close()
    assert await _session_count(pg_dsn) == baseline

    drop_error = _drop_error("in-use")
    for index in range(3):
        db_name = await _create_drop_target(
            pg_dsn, templates, operation="scratch", label=f"leak_{index}"
        )
        async with _blocking_session(
            pg_dsn, db_name, application_name=f"{_BLOCKED_APPLICATION_NAME}-leak-{index}"
        ):
            with monkeypatch.context() as scoped:
                connections = _install_blocked_drop(scoped, error=drop_error)
                with pytest.raises(asyncpg.exceptions.ObjectInUseError):
                    await drop_scratch_db(pg_dsn, db_name)
        assert len(connections) == 2, "a blocked drop opens its own connection plus the snapshot's"
        assert all(conn.is_closed() for conn in connections), (
            "both sessions must be closed before the drop error propagates, not reclaimed later"
        )
        assert await _session_count(pg_dsn) == baseline, (
            "a blocked drop must close its diagnostic session and leave no holder behind"
        )

    assert (
        len([event for event in structlog_capture if event["event"] == "database-drop-blocked"])
        == 3
    )


async def test_blocked_drop_sanitizes_a_hostile_role_name(
    role_admin_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A role name carrying escapes and a newline cannot forge the log line."""
    db_name = "tq_blocked_sanitized"
    admin_conn = await asyncpg.connect(role_admin_dsn)
    try:
        statement = await admin_conn.fetchval(
            "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
            _HOSTILE_ROLE,
            _ROLE_PASSWORD,
        )
        await admin_conn.execute(str(statement))
        await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')
        await admin_conn.execute(f'CREATE DATABASE "{db_name}" WITH TEMPLATE template0')
    finally:
        await admin_conn.close()

    parts = urlsplit(role_admin_dsn)
    holder = await asyncpg.connect(
        host=parts.hostname,
        port=parts.port,
        user=_HOSTILE_ROLE,
        password=_ROLE_PASSWORD,
        database=db_name,
        server_settings={"application_name": _BLOCKED_APPLICATION_NAME},
    )
    try:
        await holder.execute("SELECT 1")
        drop_error = _drop_error("in-use")
        with monkeypatch.context() as scoped:
            _install_blocked_drop(scoped, error=drop_error)
            with pytest.raises(asyncpg.exceptions.ObjectInUseError):
                await drop_scratch_db(role_admin_dsn, db_name)
    finally:
        await holder.close()
        await _drop_quietly(role_admin_dsn, db_name)
        cleanup = await asyncpg.connect(role_admin_dsn)
        try:
            await cleanup.execute(f'DROP ROLE IF EXISTS "{_HOSTILE_ROLE}"')
        finally:
            await cleanup.close()

    reported = [event for event in structlog_capture if event["event"] == "database-drop-blocked"]
    assert len(reported) == 1
    session = reported[0]["sessions"][0]
    assert session["usename"] == "tq_holder forged", (
        "ANSI escapes are stripped and the newline collapses to one space"
    )


def test_diagnostic_fields_bound_untrusted_text_to_one_line() -> None:
    """The emitted-field bound holds even for text PostgreSQL cannot store.

    ``pg_stat_activity`` caps ``usename`` and ``application_name`` at 63 bytes,
    so the 120-character rule is proven on its own sanitizer rather than through
    a cluster that can never exceed it.
    """
    sanitize = template_module._bounded_diagnostic_field  # pyright: ignore[reportPrivateUsage]  # Why: the sanitizer is the emitted-field boundary, and PostgreSQL's 63-byte column caps make its length rule unreachable through a real cluster.
    field = sanitize("a" * 400)

    assert field is not None
    assert len(field) <= 120
    kept, _, marker = field.partition("...")
    assert kept == "a" * len(kept) and kept, "the value must be truncated, never rewritten"
    assert marker.startswith(" (+") and marker.endswith(" characters)"), (
        "the operator must see that the value was cut"
    )
    assert sanitize(None) is None, "a null column must stay null, not become an empty string"


# ── Returned DSN preservation ────────────────────────────────────────────


async def test_scratch_dsn_preserves_every_uri_component(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    await templates.ensure(schema="taskq")
    parts = urlsplit(pg_dsn)
    assert parts.hostname and parts.port
    # Only the credential shape the base DSN actually carries is preserved;
    # a cluster reached without credentials must stay reachable.
    if parts.username is None:
        userinfo = ""
    elif parts.password is None:
        userinfo = f"{parts.username}@"
    else:
        userinfo = f"{parts.username}:{parts.password}@"
    multi_host = f"{parts.hostname}:{parts.port},{parts.hostname}:{parts.port}"
    exotic_dsn = (
        f"postgresql://{userinfo}{multi_host}{parts.path}"
        "?application_name=template_helper&sslmode=disable#template-helper"
    )
    scratch_name = _scratch_name("uri_scratch")
    await _drop_quietly(pg_dsn, scratch_name)

    returned = await _clone_scratch(exotic_dsn, scratch_name)
    templates.scratch.append(scratch_name)

    returned_parts = urlsplit(returned)
    assert returned_parts.scheme == "postgresql"
    assert returned_parts.netloc == urlsplit(exotic_dsn).netloc, (
        "multi-host, port and credentials must survive the database replacement"
    )
    assert returned_parts.path == f"/{scratch_name}"
    assert returned_parts.query == "application_name=template_helper&sslmode=disable"
    assert returned_parts.fragment == "template-helper"

    conn = await asyncpg.connect(returned)
    try:
        assert await conn.fetchval("SELECT current_database()") == scratch_name
    finally:
        await conn.close()
    await templates.drop_scratch(scratch_name)


# ── Narrow scratch cloning and post-clone setup ──────────────────────────


async def test_clone_scratch_db_clones_a_sealed_template_directly(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_direct_clone", "extra_fingerprint": "direct-clone"}
    tpl_db = await templates.ensure(**params)
    before = await _template_state(pg_dsn, tpl_db)
    assert before is not None
    scratch_name = _scratch_name("direct_clone")
    setup: dict[str, object] = {}
    admin_database = str(await _fetchval(pg_dsn, "SELECT current_database()"))

    async def _record_setup(conn: asyncpg.Connection, db_name: str) -> None:
        setup["database"] = await conn.fetchval("SELECT current_database()")
        setup["clone_exists"] = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", db_name
        )

    returned = await templates.clone_from_template(
        scratch_name, template_db=tpl_db, post_clone_setup=_record_setup
    )
    try:
        assert urlsplit(returned).path == f"/{scratch_name}", (
            "the returned DSN must be admin_dsn rewritten to the scratch database"
        )
        assert setup["database"] == admin_database, (
            "post_clone_setup must run on the administrative connection, not a new one"
        )
        assert setup["clone_exists"] is True, "post_clone_setup must run after the clone exists"

        conn = await asyncpg.connect(returned)
        try:
            assert await conn.fetchval("SELECT current_database()") == scratch_name
            assert await conn.fetchval("SELECT to_regclass($1)", "tq_direct_clone.jobs") is not None
        finally:
            await conn.close()

        after = await _template_state(pg_dsn, tpl_db)
        assert after is not None
        assert int(after["oid"]) == int(before["oid"]), "cloning must never rebuild the template"
    finally:
        await templates.drop_scratch(scratch_name)


async def test_clone_scratch_db_retries_object_in_use_without_terminating_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {"schema": "tq_direct_retry", "extra_fingerprint": "direct-retry"}
    tpl_db = await templates.ensure(**params)
    connections = _install_failing_clone_connection(monkeypatch, failures=2)
    scratch_name = _scratch_name("direct_retry")

    await templates.clone_from_template(scratch_name, template_db=tpl_db, clone_attempts=5)
    try:
        assert _create_database_attempts(connections) == 3, (
            "a direct clone must retry the transient 55006 clone failure"
        )
        assert [
            event["attempt"]
            for event in structlog_capture
            if event["event"] == "template-clone-retry"
        ] == [1, 2]
        assert not any(
            "pg_terminate_backend" in statement.lower()
            for connection in connections
            for statement in connection.statements
        ), "a direct clone must never terminate foreign sessions"
    finally:
        await templates.drop_scratch(scratch_name)


@pytest.mark.parametrize(
    "source_state",
    ["missing", "ordinary-database", "marked-but-connectable"],
    ids=["missing", "ordinary-database", "unsealed"],
)
async def test_clone_scratch_db_requires_a_sealed_template(pg_dsn: str, source_state: str) -> None:
    label = source_state.replace("-", "_")
    source_name = f"tq_source_{_run_token()}_{label}"
    scratch_name = _scratch_name(f"rejected_source_{label}")
    await _execute(pg_dsn, f'DROP DATABASE IF EXISTS "{source_name}" WITH (FORCE)')
    try:
        if source_state != "missing":
            await _create_database(pg_dsn, source_name)
        if source_state == "marked-but-connectable":
            await _execute(pg_dsn, f'ALTER DATABASE "{source_name}" WITH IS_TEMPLATE = true')

        with pytest.raises(ValueError) as excinfo:
            await clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=source_name,
                template_prefix=_template_prefix(),
            )

        assert source_name in str(excinfo.value), "the refusal must name the rejected source"
        assert await _template_state(pg_dsn, scratch_name) is None, (
            "a rejected source must not create the scratch database"
        )
    finally:
        await _drop_quietly(pg_dsn, scratch_name)
        if source_state != "missing":
            with contextlib.suppress(Exception):
                await _execute(pg_dsn, f'ALTER DATABASE "{source_name}" WITH IS_TEMPLATE = false')
            await _execute(pg_dsn, f'DROP DATABASE IF EXISTS "{source_name}" WITH (FORCE)')


async def test_failed_post_clone_setup_removes_the_new_scratch_database(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_failure",
        "extra_fingerprint": "post-setup-failure",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_failure")
    failure = RuntimeError("database grant failed")

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise failure

    try:
        with pytest.raises(RuntimeError) as excinfo:
            await clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=tpl_db,
                template_prefix=_template_prefix(),
                post_clone_setup=_failing_setup,
            )

        assert excinfo.value is failure, "the setup failure must not be masked"
        assert await _template_state(pg_dsn, scratch_name) is None, (
            "a failed post_clone_setup must drop the clone it created"
        )

        reusable = await templates.clone_from_template(scratch_name, template_db=tpl_db)
        assert urlsplit(reusable).path == f"/{scratch_name}", (
            "the cleaned-up name must be immediately cloneable again"
        )
        await templates.drop_scratch(scratch_name)
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


async def test_cancelled_post_clone_setup_removes_the_new_scratch_database(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_cancel",
        "extra_fingerprint": "post-setup-cancel",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_cancel")

    async def _cancel_setup(conn: asyncpg.Connection, db_name: str) -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)

    clone = asyncio.create_task(
        clone_scratch_db(
            pg_dsn,
            scratch_name,
            template_db=tpl_db,
            template_prefix=_template_prefix(),
            post_clone_setup=_cancel_setup,
        )
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await clone

        assert await _template_state(pg_dsn, scratch_name) is None, (
            "cancellation during post_clone_setup must drop the clone it created"
        )
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


async def test_failed_post_clone_setup_cleans_up_after_closing_the_admin_connection(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_closed_admin",
        "extra_fingerprint": "post-setup-closed-admin",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_closed_admin")
    failure = RuntimeError("post-clone setup failed after closing its connection")

    async def _close_admin_and_fail(conn: asyncpg.Connection, db_name: str) -> None:
        await conn.close()
        raise failure

    try:
        with pytest.raises(RuntimeError) as excinfo:
            await clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=tpl_db,
                template_prefix=_template_prefix(),
                post_clone_setup=_close_admin_and_fail,
            )

        assert excinfo.value is failure
        assert await _template_state(pg_dsn, scratch_name) is None, (
            "cleanup must use a fresh connection when post_clone_setup broke the admin session"
        )
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


async def test_cancelled_cleanup_keeps_the_post_clone_setup_error_and_closes_sessions(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_cleanup_cancel",
        "extra_fingerprint": "post-setup-cleanup-cancel",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_cleanup_cancel")
    failure = RuntimeError("post-clone setup failed before cleanup was cancelled")
    real_connect = asyncpg.connect
    connections: list[asyncpg.Connection] = []

    async def _connect_cancelling_drop(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        connections.append(inner)
        return _CancellingConnection(inner, cancel_on="drop")

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise failure

    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(asyncpg, "connect", _connect_cancelling_drop)
            clone = asyncio.create_task(
                clone_scratch_db(
                    pg_dsn,
                    scratch_name,
                    template_db=tpl_db,
                    template_prefix=_template_prefix(),
                    post_clone_setup=_failing_setup,
                )
            )
            with pytest.raises(RuntimeError) as excinfo:
                await clone

        assert excinfo.value is failure, (
            "cancelling cleanup must not replace the original post_clone_setup failure"
        )
        assert connections and all(conn.is_closed() for conn in connections), (
            "both the clone session and the cancelled cleanup session must be closed"
        )
        events = [
            event
            for event in structlog_capture
            if event["event"] == "scratch-db-setup-cleanup-failed"
        ]
        assert len(events) == 1
        assert events[0]["database"] == scratch_name
        assert events[0]["error_type"] == "CancelledError"
    finally:
        for conn in connections:
            await conn.close()
        await _drop_quietly(pg_dsn, scratch_name)


async def test_failed_cleanup_keeps_the_post_clone_setup_error_and_reports_it(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_post_setup_cleanup",
        "extra_fingerprint": "post-setup-cleanup",
    }
    tpl_db = await templates.ensure(**params)
    scratch_name = _scratch_name("post_setup_cleanup")
    setup_failure = RuntimeError("post-clone grant failed")
    cleanup_failure = RuntimeError("database is still in use")
    real_connect = asyncpg.connect

    async def _connect_failing_drop(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        return _DropFailingConnection(inner, error=cleanup_failure)

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise setup_failure

    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(asyncpg, "connect", _connect_failing_drop)
            with pytest.raises(RuntimeError) as excinfo:
                await clone_scratch_db(
                    pg_dsn,
                    scratch_name,
                    template_db=tpl_db,
                    template_prefix=_template_prefix(),
                    post_clone_setup=_failing_setup,
                )
        assert excinfo.value is setup_failure, (
            "a cleanup failure must not replace the post_clone_setup error"
        )

        events = [
            event
            for event in structlog_capture
            if event["event"] == "scratch-db-setup-cleanup-failed"
        ]
        assert len(events) == 1
        event = events[0]
        assert event["database"] == scratch_name
        assert event["host"] == urlsplit(pg_dsn).hostname
        assert event["error_type"] == "RuntimeError"
        password = urlsplit(pg_dsn).password
        if password:
            assert password not in repr(events), "cleanup logging must never echo the DSN password"
    finally:
        await _drop_quietly(pg_dsn, scratch_name)


async def test_clone_and_its_failure_paths_leak_no_postgresql_sessions(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    params: dict[str, Any] = {"schema": "tq_clone_sessions", "extra_fingerprint": "clone-sessions"}
    tpl_db = await templates.ensure(**params)
    baseline = await _session_count(pg_dsn)
    # Why: a counter that can never move would make every later assertion vacuous.
    live_session = await asyncpg.connect(pg_dsn)
    try:
        assert await _session_count(pg_dsn) == baseline + 1
    finally:
        await live_session.close()
    assert await _session_count(pg_dsn) == baseline

    for index in range(3):
        scratch_name = _scratch_name(f"sessions_ok_{index}")
        await templates.clone_from_template(scratch_name, template_db=tpl_db)
        await templates.drop_scratch(scratch_name)
        assert await _session_count(pg_dsn) == baseline, (
            "a successful clone must close every session it opened"
        )

    async def _failing_setup(conn: asyncpg.Connection, db_name: str) -> None:
        raise RuntimeError("post-clone setup failed")

    for index in range(3):
        scratch_name = _scratch_name(f"sessions_error_{index}")
        try:
            with pytest.raises(RuntimeError):
                await clone_scratch_db(
                    pg_dsn,
                    scratch_name,
                    template_db=tpl_db,
                    template_prefix=_template_prefix(),
                    post_clone_setup=_failing_setup,
                )
            assert await _template_state(pg_dsn, scratch_name) is None
            assert await _session_count(pg_dsn) == baseline, (
                "the post_clone_setup error path must close its sessions and cleanup session"
            )
        finally:
            await _drop_quietly(pg_dsn, scratch_name)

    async def _cancel_setup(conn: asyncpg.Connection, db_name: str) -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)

    for index in range(3):
        scratch_name = _scratch_name(f"sessions_cancel_{index}")
        clone = asyncio.create_task(
            clone_scratch_db(
                pg_dsn,
                scratch_name,
                template_db=tpl_db,
                template_prefix=_template_prefix(),
                post_clone_setup=_cancel_setup,
            )
        )
        try:
            with pytest.raises(asyncio.CancelledError):
                await clone
            assert await _template_state(pg_dsn, scratch_name) is None
            assert await _session_count(pg_dsn) == baseline, (
                "the cancellation path must close its sessions and cleanup session"
            )
        finally:
            await _drop_quietly(pg_dsn, scratch_name)


# ── Multi-role template builds ───────────────────────────────────────────

_MIGRATE_ROLE = "tq_app_migrate"
_READER_ROLE = "tq_template_reader"
_TEMPLATE_DATABASE_OWNER = "tq_db_owner"
_CHILD_DATABASE_OWNER = "tq_db_owner_child"


@pytest_asyncio.fixture(scope="module")
async def migrate_role_dsn(role_admin_dsn: str) -> AsyncIterator[str]:
    """A non-superuser migration role and the roles the builds name.

    None of these may administer the cluster: the database lifecycle belongs
    to ``role_admin_dsn``, which is what makes the ownership assertions
    meaningful.
    """
    conn = await asyncpg.connect(role_admin_dsn)
    try:
        for role in (
            _MIGRATE_ROLE,
            _READER_ROLE,
            _TEMPLATE_DATABASE_OWNER,
            _CHILD_DATABASE_OWNER,
        ):
            statement = await conn.fetchval(
                "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await conn.execute(str(statement))
    finally:
        await conn.close()
    yield _dsn_for_role(role_admin_dsn, _MIGRATE_ROLE, _ROLE_PASSWORD)


async def _grant_migrate_create(conn: asyncpg.Connection, _schema: str) -> None:
    """Admin-side grant the migration role needs in a fresh database."""
    statement = await conn.fetchval(
        "SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), $1::text)",
        _MIGRATE_ROLE,
    )
    await conn.execute(str(statement))


async def test_multi_role_template_carries_configured_ownership_and_grants(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    """The administrator owns the lifecycle; the migration role owns the schema."""
    schema = "tq_multi_role"
    identities: dict[str, tuple[str, int]] = {}
    admin_sessions: list[asyncpg.Connection] = []

    async def _grant_and_record(conn: asyncpg.Connection, hook_schema: str) -> None:
        identities["pre_migrate_setup"] = await _connection_identity(conn)
        admin_sessions.append(conn)
        await _grant_migrate_create(conn, hook_schema)
        await conn.execute(
            f'ALTER DEFAULT PRIVILEGES FOR ROLE "{_MIGRATE_ROLE}" '
            f'GRANT SELECT ON TABLES TO "{_READER_ROLE}"'
        )

    async def _record_extra_setup(conn: asyncpg.Connection, _schema: str) -> None:
        identities["extra_setup"] = await _connection_identity(conn)
        assert admin_sessions[0].is_closed(), (
            "the admin pre-migrate session must close before migration work begins"
        )

    params: dict[str, Any] = {
        "schema": schema,
        "template_owner": _TEMPLATE_DATABASE_OWNER,
        "migrate_dsn": migrate_role_dsn,
        "migrate_role": _MIGRATE_ROLE,
        "pre_migrate_setup": _grant_and_record,
        "extra_setup": _record_extra_setup,
        "extra_fingerprint": "multi-role-ownership",
    }
    tpl_db = template_db_name(
        schema=schema,
        owner=_TEMPLATE_DATABASE_OWNER,
        migrate_role=_MIGRATE_ROLE,
        extra_fingerprint="multi-role-ownership",
    )
    scratch_name = "tq_multi_role_clone"
    try:
        scratch_dsn = await create_migrated_scratch_db(role_admin_dsn, scratch_name, **params)

        admin_role = str(await _fetchval(role_admin_dsn, "SELECT current_user"))
        assert identities["pre_migrate_setup"][0] == admin_role, (
            "pre_migrate_setup must run under the administrator's identity"
        )
        assert identities["extra_setup"][0] == _MIGRATE_ROLE, (
            "extra_setup must run under the migration role's identity"
        )
        assert identities["pre_migrate_setup"][1] != identities["extra_setup"][1], (
            "the admin and migration hooks must use separate sessions"
        )
        assert await _database_owner(role_admin_dsn, tpl_db) == _TEMPLATE_DATABASE_OWNER

        relation_owners, function_owners, schema_owner = await _schema_owners(scratch_dsn, schema)
        assert relation_owners, "the clone must contain the migrated relations"
        assert relation_owners == {_MIGRATE_ROLE}, (
            "tables and indexes must be owned by the migration role, not the superuser"
        )
        assert function_owners, "the clone must contain the migrated functions"
        assert function_owners == {_MIGRATE_ROLE}
        assert schema_owner == _MIGRATE_ROLE

        reader_sees_jobs = await _fetchval(
            scratch_dsn,
            "SELECT pg_catalog.has_table_privilege($1, $2, 'SELECT')",
            _READER_ROLE,
            f"{schema}.jobs",
        )
        assert reader_sees_jobs is True, (
            "the default privileges granted in pre_migrate_setup must reach the migrated tables"
        )
    finally:
        await _drop_quietly(role_admin_dsn, scratch_name)
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


async def test_mismatched_migrate_role_fails_closed_and_removes_the_partial_template(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_migrate_mismatch",
        "migrate_dsn": migrate_role_dsn,
        "migrate_role": "tq_not_the_connecting_role",
        "extra_fingerprint": "mismatch",
    }
    tpl_db = template_db_name(
        schema="tq_migrate_mismatch",
        migrate_role="tq_not_the_connecting_role",
        extra_fingerprint="mismatch",
    )
    try:
        with pytest.raises(ValueError, match="different role"):
            await ensure_migrated_template_db(role_admin_dsn, **params)
        assert await _template_state(role_admin_dsn, tpl_db) is None, (
            "a failed identity assertion must remove the partial template"
        )
    finally:
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


@pytest.mark.parametrize("cancel", [False, True], ids=["error", "cancelled"])
async def test_failing_pre_migrate_setup_aborts_the_build_and_removes_the_template(
    role_admin_dsn: str,
    migrate_role_dsn: str,
    cancel: bool,
) -> None:
    """The admin hook's failure must not leave a partial template behind."""
    failure = RuntimeError("pre-migrate grant failed")
    label = "cancelled" if cancel else "error"
    schema = f"tq_pre_migrate_abort_{label}"

    async def _pre_migrate_setup(conn: asyncpg.Connection, _schema: str) -> None:
        await conn.fetchval("SELECT current_database()")
        if cancel:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        raise failure

    params: dict[str, Any] = {
        "schema": schema,
        "migrate_dsn": migrate_role_dsn,
        "pre_migrate_setup": _pre_migrate_setup,
        "extra_fingerprint": "pre-migrate-abort",
    }
    tpl_db = template_db_name(schema=schema, extra_fingerprint="pre-migrate-abort")
    try:
        build = asyncio.create_task(ensure_migrated_template_db(role_admin_dsn, **params))
        with pytest.raises(asyncio.CancelledError if cancel else RuntimeError) as excinfo:
            await build
        if not cancel:
            assert excinfo.value is failure, "the hook's failure must not be masked"
        assert await _template_state(role_admin_dsn, tpl_db) is None, (
            "a failed pre_migrate_setup must remove the partial template"
        )
    finally:
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


async def test_migrate_dsn_without_schema_rights_fails_and_leaves_no_template(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    params: dict[str, Any] = {
        "schema": "tq_migrate_denied",
        "migrate_dsn": migrate_role_dsn,
        "extra_fingerprint": "no-grants",
    }
    tpl_db = template_db_name(schema="tq_migrate_denied", extra_fingerprint="no-grants")
    try:
        with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError) as excinfo:
            await ensure_migrated_template_db(role_admin_dsn, **params)
        password = urlsplit(migrate_role_dsn).password
        if password:
            assert password not in str(excinfo.value), "an error must never echo the DSN password"
        assert await _template_state(role_admin_dsn, tpl_db) is None, (
            "a failed migration must not leave an unsealed partial template behind"
        )
    finally:
        with contextlib.suppress(Exception):
            await drop_template_db(role_admin_dsn, tpl_db)


async def test_chained_multi_role_template_keeps_ownership_and_clones_cleanly(
    role_admin_dsn: str,
    migrate_role_dsn: str,
) -> None:
    schema = "tq_multi_role_chain"
    base_params: dict[str, Any] = {
        "schema": schema,
        "phase": "pre",
        "owner": _TEMPLATE_DATABASE_OWNER,
        "migrate_dsn": migrate_role_dsn,
        "pre_migrate_setup": _grant_migrate_create,
        "extra_fingerprint": "multi-role-base",
    }
    base_db = template_db_name(
        schema=schema,
        phase="pre",
        owner=_TEMPLATE_DATABASE_OWNER,
        extra_fingerprint="multi-role-base",
    )
    child_params: dict[str, Any] = {
        **base_params,
        "phase": "post",
        "base_template": base_db,
        "owner": _CHILD_DATABASE_OWNER,
        "extra_fingerprint": "multi-role-child",
    }
    child_db = template_db_name(
        schema=schema,
        phase="post",
        base_template=base_db,
        owner=_CHILD_DATABASE_OWNER,
        extra_fingerprint="multi-role-child",
    )
    scratch_name = "tq_multi_role_chain_clone"
    try:
        assert await ensure_migrated_template_db(role_admin_dsn, **base_params) == base_db
        assert await ensure_migrated_template_db(role_admin_dsn, **child_params) == child_db

        assert await _database_owner(role_admin_dsn, child_db) == _CHILD_DATABASE_OWNER, (
            "the child template must apply its own OWNER, not inherit the base's"
        )
        child_state = await _template_state(role_admin_dsn, child_db)
        assert child_state is not None
        assert bool(child_state["datistemplate"]) is True
        assert bool(child_state["datallowconn"]) is False

        scratch_dsn = await create_migrated_scratch_db(
            role_admin_dsn,
            scratch_name,
            schema=schema,
            phase="post",
            base_template=base_db,
            template_owner=_CHILD_DATABASE_OWNER,
            migrate_dsn=migrate_role_dsn,
            pre_migrate_setup=_grant_migrate_create,
            extra_fingerprint="multi-role-child",
        )
        relation_owners, function_owners, _schema_owner = await _schema_owners(scratch_dsn, schema)
        assert relation_owners == {_MIGRATE_ROLE}
        assert function_owners == {_MIGRATE_ROLE}
        recorded = await _migration_keys(scratch_dsn, schema)
        assert recorded == _bundled_keys(), (
            "the chained multi-role child must complete the migration set its base started"
        )
    finally:
        await _drop_quietly(role_admin_dsn, scratch_name)
        for name in (child_db, base_db):
            with contextlib.suppress(Exception):
                await drop_template_db(role_admin_dsn, name)


# ── Scratch database ownership and post-clone setup ────────────────────

_SCRATCH_DATABASE_OWNER = "tq_scratch_db_owner"
_SCRATCH_READER_ROLE = "tq_scratch_reader"
_SCRATCH_PEER_ROLE = "tq_scratch_peer"


@pytest_asyncio.fixture(scope="module")
async def scratch_role_admin_dsn(role_admin_dsn: str) -> AsyncIterator[str]:
    """The roles a cloned scratch database's owner, grants and peers name."""
    conn = await asyncpg.connect(role_admin_dsn)
    try:
        for role in (_SCRATCH_DATABASE_OWNER, _SCRATCH_READER_ROLE, _SCRATCH_PEER_ROLE):
            statement = await conn.fetchval(
                "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await conn.execute(str(statement))
    finally:
        await conn.close()
    yield role_admin_dsn


async def test_scratch_owner_and_post_clone_setup_apply_database_level_state(
    scratch_role_admin_dsn: str,
) -> None:
    """The clone's owner and database-only state are applied per clone.

    PostgreSQL copies a template's contents, never its database owner or its
    database-level grants/settings, so both entry points must offer a way to
    set them per clone and the effect must be visible to a later connection.
    """
    admin_dsn = scratch_role_admin_dsn
    schema = "tq_scratch_database_state"
    direct_scratch = "tq_scratch_direct_state"
    composed_scratch = "tq_scratch_composed_state"
    admin_database = str(await _fetchval(admin_dsn, "SELECT current_database()"))
    setup_databases: list[str] = []

    async def _apply_database_state(conn: asyncpg.Connection, db_name: str) -> None:
        assert await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", db_name
        ), "post_clone_setup must run after the clone exists"
        setup_databases.append(str(await conn.fetchval("SELECT current_database()")))
        revoke = await conn.fetchval(
            "SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', $1::text)", db_name
        )
        await conn.execute(str(revoke))
        grant = await conn.fetchval(
            "SELECT format('GRANT CONNECT ON DATABASE %I TO %I', $1::text, $2::text)",
            db_name,
            _SCRATCH_READER_ROLE,
        )
        await conn.execute(str(grant))
        setting = await conn.fetchval(
            "SELECT format('ALTER DATABASE %I SET search_path = %I, public', $1::text, $2::text)",
            db_name,
            schema,
        )
        await conn.execute(str(setting))

    tpl_db = await ensure_migrated_template_db(
        admin_dsn, schema=schema, extra_fingerprint="scratch-database-state"
    )
    try:
        direct_dsn = await clone_scratch_db(
            admin_dsn,
            direct_scratch,
            template_db=tpl_db,
            owner=_SCRATCH_DATABASE_OWNER,
            post_clone_setup=_apply_database_state,
        )
        composed_dsn = await create_migrated_scratch_db(
            admin_dsn,
            composed_scratch,
            schema=schema,
            extra_fingerprint="scratch-database-state",
            scratch_owner=_SCRATCH_DATABASE_OWNER,
            post_clone_setup=_apply_database_state,
        )

        for dsn, name in ((direct_dsn, direct_scratch), (composed_dsn, composed_scratch)):
            assert await _database_owner(admin_dsn, name) == _SCRATCH_DATABASE_OWNER, (
                "the scratch database must be owned by the configured owner"
            )

            reader_dsn = _dsn_for_role(dsn, _SCRATCH_READER_ROLE, _ROLE_PASSWORD)
            reader_conn = await asyncpg.connect(reader_dsn)
            try:
                assert await reader_conn.fetchval("SELECT current_database()") == name
                search_path = str(
                    await reader_conn.fetchval("SELECT current_setting('search_path')")
                )
            finally:
                await reader_conn.close()
            first_schema = search_path.split(",")[0].strip().strip('"')
            assert first_schema == schema, (
                "the ALTER DATABASE ... SET search_path applied by post_clone_setup "
                "must be visible to a subsequent connection"
            )

            with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError):
                await asyncpg.connect(_dsn_for_role(dsn, _SCRATCH_PEER_ROLE, _ROLE_PASSWORD))

        assert setup_databases == [admin_database, admin_database], (
            "post_clone_setup must run on the administrative connection"
        )
    finally:
        for name in (direct_scratch, composed_scratch):
            await _drop_quietly(admin_dsn, name)
        with contextlib.suppress(Exception):
            await drop_template_db(admin_dsn, tpl_db)


# ── Least-privilege CREATEDB roles ───────────────────────────────────────

_ROLE_PASSWORD = "tplrole"


@pytest.fixture(scope="module")
def role_container() -> Iterator[Any]:
    from testcontainers.community.postgres import PostgresContainer

    skip_test_without_docker()
    with with_ephemeral_data(
        PostgresContainer(
            image=_POSTGRES_IMAGE,
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def role_admin_dsn(role_container: Any) -> str:
    return str(role_container.get_connection_url()).replace(
        "postgresql+psycopg2://", "postgresql://"
    )


@pytest_asyncio.fixture(scope="module")
async def createdb_role_dsns(role_admin_dsn: str) -> AsyncIterator[dict[str, str]]:
    roles = {"owner": "tq_template_owner", "peer": "tq_template_peer"}
    conn = await asyncpg.connect(role_admin_dsn)
    try:
        for role in roles.values():
            statement = await conn.fetchval(
                "SELECT format('CREATE ROLE %I LOGIN CREATEDB PASSWORD %L', $1::text, $2::text)",
                role,
                _ROLE_PASSWORD,
            )
            await conn.execute(str(statement))
    finally:
        await conn.close()
    yield {key: _dsn_for_role(role_admin_dsn, role, _ROLE_PASSWORD) for key, role in roles.items()}


async def test_template_build_does_not_inherit_template1_contents(
    role_admin_dsn: str,
) -> None:
    template1_conn = await asyncpg.connect(role_admin_dsn, database="template1")
    try:
        await template1_conn.execute("CREATE TABLE public.site_mutable_marker (id integer)")
    finally:
        await template1_conn.close()

    params: dict[str, Any] = {"schema": "tq_pristine", "extra_fingerprint": "pristine-base"}
    tpl_db = template_db_name(**params)
    scratch_name = "tq_pristine_clone"
    try:
        await ensure_migrated_template_db(role_admin_dsn, **params)
        scratch_dsn = await create_migrated_scratch_db(role_admin_dsn, scratch_name, **params)
        conn = await asyncpg.connect(scratch_dsn)
        try:
            assert await conn.fetchval("SELECT to_regclass($1)", "tq_pristine.jobs") is not None
            assert (
                await conn.fetchval("SELECT to_regclass($1)", "public.site_mutable_marker") is None
            ), "a site-mutable template1 object must not leak into the pristine build"
        finally:
            await conn.close()
    finally:
        await _drop_quietly(role_admin_dsn, scratch_name)
        await drop_template_db(role_admin_dsn, tpl_db)


async def test_createdb_owner_builds_clones_and_drops_its_own_template(
    createdb_role_dsns: dict[str, str],
) -> None:
    owner_dsn = createdb_role_dsns["owner"]
    params: dict[str, Any] = {"schema": "tq_role_owner", "extra_fingerprint": "owner"}
    tpl_db = template_db_name(**params)
    scratch_name = "tq_role_owner_clone"

    name = await ensure_migrated_template_db(owner_dsn, **params)
    try:
        assert name == tpl_db
        state = await _template_state(owner_dsn, tpl_db)
        assert state is not None
        assert bool(state["datistemplate"]) is True
        assert bool(state["datallowconn"]) is False

        scratch_dsn = await create_migrated_scratch_db(owner_dsn, scratch_name, **params)
        try:
            conn = await asyncpg.connect(scratch_dsn)
            try:
                assert (
                    await conn.fetchval("SELECT to_regclass($1)", "tq_role_owner.jobs") is not None
                )
            finally:
                await conn.close()
        finally:
            await drop_scratch_db(owner_dsn, scratch_name)

        await drop_template_db(owner_dsn, tpl_db)
        assert await _template_state(owner_dsn, tpl_db) is None
    finally:
        await drop_template_db(owner_dsn, tpl_db)


async def test_second_createdb_role_clones_a_ready_template(
    createdb_role_dsns: dict[str, str], role_admin_dsn: str
) -> None:
    owner_dsn = createdb_role_dsns["owner"]
    peer_dsn = createdb_role_dsns["peer"]
    params: dict[str, Any] = {"schema": "tq_role_peer", "extra_fingerprint": "peer"}
    tpl_db = template_db_name(**params)
    scratch_name = "tq_role_peer_clone"

    await ensure_migrated_template_db(owner_dsn, **params)
    try:
        scratch_dsn = await create_migrated_scratch_db(peer_dsn, scratch_name, **params)
        try:
            # The peer owns the database it created and can connect. The
            # template's schema and its grants travel with the template as
            # contents, so the peer reads the migrated tables through the
            # tenant that owns them (the superuser here) until a template
            # grants the peer access.
            peer_conn = await asyncpg.connect(scratch_dsn)
            try:
                assert await peer_conn.fetchval("SELECT current_database()") == scratch_name
            finally:
                await peer_conn.close()
            owner_conn = await asyncpg.connect(role_admin_dsn, database=scratch_name)
            try:
                assert (
                    await owner_conn.fetchval("SELECT to_regclass($1)", "tq_role_peer.jobs")
                    is not None
                )
            finally:
                await owner_conn.close()
        finally:
            await drop_scratch_db(peer_dsn, scratch_name)
    finally:
        await drop_template_db(owner_dsn, tpl_db)


async def test_foreign_owned_incomplete_template_surfaces_a_permission_error(
    createdb_role_dsns: dict[str, str],
    role_admin_dsn: str,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    owner_dsn = createdb_role_dsns["owner"]
    peer_dsn = createdb_role_dsns["peer"]
    params: dict[str, Any] = {"schema": "tq_role_foreign", "extra_fingerprint": "foreign"}
    tpl_db = template_db_name(**params)

    await _create_database(owner_dsn, tpl_db)
    try:
        with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError) as excinfo:
            await ensure_migrated_template_db(peer_dsn, **params)
        message = str(excinfo.value)
        assert tpl_db in message
        assert "owner" in message, f"the permission failure must name its cause: {message}"

        state = await _template_state(peer_dsn, tpl_db)
        assert state is not None, "a permission failure must not delete the foreign database"
        assert bool(state["datistemplate"]) is False
        assert not any(
            event["event"] == "template-db-incomplete-replaced" for event in structlog_capture
        ), "a failed rebuild must not report that the incomplete template was replaced"
    finally:
        await _execute(role_admin_dsn, f'DROP DATABASE IF EXISTS "{tpl_db}" WITH (FORCE)')


# ── TimescaleDB compatibility ────────────────────────────────────────────


@pytest.fixture(scope="module")
def timescale_container() -> Iterator[Any]:
    from testcontainers.community.postgres import PostgresContainer

    skip_test_without_docker()
    with with_ephemeral_data(
        PostgresContainer(
            image=_TIMESCALE_IMAGE,
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def timescale_dsn(timescale_container: Any) -> str:
    return str(timescale_container.get_connection_url()).replace(
        "postgresql+psycopg2://", "postgresql://"
    )


async def _install_timescale_hypertable(conn: asyncpg.Connection, schema: str) -> None:
    """Install TimescaleDB and a hypertable into the template being built.

    The database-level ``timescaledb.restoring`` setting keeps TimescaleDB's
    background workers from opening a session in the template, which
    ``CREATE DATABASE ... TEMPLATE`` requires. It must land before
    ``CREATE EXTENSION`` and is deliberately not copied to clones, so cloned
    databases run with normal background workers.
    """
    await conn.execute(
        "DO $$ BEGIN EXECUTE format("
        "'ALTER DATABASE %I SET timescaledb.restoring = on', current_database()); END $$"
    )
    await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    await conn.execute(
        f'CREATE TABLE "{schema}".template_metric '  # Why: schema is the helper-validated schema name.
        "(recorded_at timestamptz NOT NULL, reading double precision NOT NULL)"
    )
    await conn.execute(
        "SELECT create_hypertable($1::regclass, 'recorded_at')",
        f"{schema}.template_metric",
    )


async def test_timescale_template_supports_concurrent_clones(timescale_dsn: str) -> None:
    params: dict[str, Any] = {
        "schema": "taskq",
        "extra_setup": _install_timescale_hypertable,
        "extra_fingerprint": "timescaledb-2.32.1-pg18",
    }
    tpl_db = template_db_name(
        schema=params["schema"], extra_fingerprint=params["extra_fingerprint"]
    )
    await drop_template_db(timescale_dsn, tpl_db)
    await ensure_migrated_template_db(timescale_dsn, **params)

    clone_names = [f"tq_ts_clone_{index}" for index in range(3)]
    try:
        clone_dsns = await asyncio.gather(
            *(create_migrated_scratch_db(timescale_dsn, name, **params) for name in clone_names)
        )
        for dsn, name in zip(clone_dsns, clone_names, strict=True):
            conn = await asyncpg.connect(dsn)
            try:
                assert await conn.fetchval("SELECT current_database()") == name
                assert (
                    await conn.fetchval(
                        "SELECT count(*) FROM timescaledb_information.hypertables "
                        "WHERE hypertable_schema = 'taskq' AND hypertable_name = 'template_metric'"
                    )
                    == 1
                )
                await conn.execute(
                    "INSERT INTO taskq.template_metric (recorded_at, reading) "
                    "VALUES (clock_timestamp(), 1.5)"
                )
                assert await conn.fetchval("SELECT count(*) FROM taskq.template_metric") == 1
            finally:
                await conn.close()
    finally:
        for name in clone_names:
            await _drop_quietly(timescale_dsn, name)
        await drop_template_db(timescale_dsn, tpl_db)
