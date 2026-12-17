"""Behaviour of the public template-database helper against real PostgreSQL.

The suite drives ``taskq.testing.template`` through its public entry points
against real engines: a shared PostgreSQL 18 container for the fingerprint,
validation, lifecycle, phase, crash-recovery, DSN and guard contracts, plus a
disposable container for TimescaleDB compatibility.

Databases created on the shared cluster are registered with the shared
``templates`` harness (``tests/_template_db_fixtures.py``) and dropped at
module teardown, so an externally provisioned cluster (``TASKQ_TEST_PG_DSN``)
does not accumulate them. Their names carry the suite's run token, so
concurrent invocations and parallel workers sharing one cluster can never
derive, clone from, or drop each other's databases - and never a persistent
downstream ``tq_tpl_*`` template.

The TimescaleDB tests keep fixed names: each runs against a container this
module creates and owns, which no other process can reach.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import subprocess
import sys
import textwrap
from collections.abc import Iterator, Sequence
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._json import loads
from taskq.actor import ActorRef, actor
from taskq.actor_config import UNSET
from taskq.migrate import Phase
from taskq.retry import RetryPolicy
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
from tests._migrate_cli_fakes import clean_cli_subprocess_env
from tests._ns_patch import patch_ns
from tests._template_db_fixtures import (
    _bundled_keys,
    _CancellingConnection,
    _clone_scratch,
    _connection_identity,
    _create_database,
    _create_database_attempts,
    _drop_quietly,
    _drop_template,
    _DropFailingConnection,
    _ensure_template,
    _execute,
    _fetchval,
    _install_failing_clone_connection,
    _migration_keys,
    _run_token,
    _scratch_name,
    _template_prefix,
    _template_state,
    _TemplateHarness,
)

pytestmark = pytest.mark.integration

_REPO_ROOT = Path(__file__).resolve().parent.parent

_TIMESCALE_IMAGE_DEFAULT = "timescale/timescaledb:2.32.1-pg18"
_TIMESCALE_IMAGE = os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or _TIMESCALE_IMAGE_DEFAULT

#: A syntactically valid URI that nothing ever dials: validation tests
#: monkeypatch ``asyncpg.connect`` to fail if a connection is attempted.
_NEVER_DIALED_DSN = "postgresql://taskq:taskq@127.0.0.1:1/taskq"

_HEX_64 = re.compile(r"\A[0-9a-f]{64}\Z")
_PG_IDENTIFIER = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")


# ── Actors that pin the custom actor-set contracts ───────────────────────


class _ActorPayload(BaseModel):
    key: str = "value"


@actor(name="billing_actor", queue="billing")
async def _billing_actor(payload: _ActorPayload) -> None:
    """Actor whose declared queue must survive the template build."""
    del payload


@actor(name="plain_actor", queue="default")
async def _default_queue_actor(payload: _ActorPayload) -> None:
    """Actor on the default queue, distinct from the bare name by its full row."""
    del payload


#: A declaration rich enough to exercise every persisted column, named for the
#: default actor set so a chained `seed_default_actors=True` build conflicts on it.
_TEMPLATE_CONFIG_ACTOR = _default_queue_actor.with_options(
    name="actor_a",
    max_concurrent=2,
    max_pending=3,
    result_ttl=timedelta(minutes=1),
    metadata={"tier": "gold", "nested": {"a": 1, "b": 2}},
    priority=7,
    tags=("tier:gold", "team:platform"),
    retry=RetryPolicy(
        kind="indefinite",
        max_attempts=5,
        time_budget=timedelta(minutes=45),
        backoff="linear",
        base=timedelta(seconds=4),
        cap=timedelta(minutes=10),
        jitter=0.3,
    ),
)


def _retry_variant(name: str, value: object) -> ActorRef[Any, Any]:
    return _TEMPLATE_CONFIG_ACTOR.with_options(
        retry=_TEMPLATE_CONFIG_ACTOR.retry.model_copy(update={name: value})
    )


#: One child seed per persisted payload column, each differing from the base
#: template's row in that column alone.
_CONFLICTING_CHAIN_SEEDS: tuple[tuple[str, ActorRef[Any, Any]], ...] = (
    ("queue", _TEMPLATE_CONFIG_ACTOR.with_options(queue="other_q")),
    ("max_concurrent", _TEMPLATE_CONFIG_ACTOR.with_options(max_concurrent=7)),
    ("max_pending", _TEMPLATE_CONFIG_ACTOR.with_options(max_pending=8)),
    (
        "result_ttl",
        _TEMPLATE_CONFIG_ACTOR.with_options(result_ttl=timedelta(minutes=2)),
    ),
    ("metadata", _TEMPLATE_CONFIG_ACTOR.with_options(metadata={"tier": "silver"})),
    ("default_priority", _TEMPLATE_CONFIG_ACTOR.with_options(priority=9)),
    ("actor_tags", _TEMPLATE_CONFIG_ACTOR.with_options(tags=("tier:silver",))),
    ("retry_base", _retry_variant("base", timedelta(seconds=6))),
    ("retry_cap", _retry_variant("cap", timedelta(minutes=30))),
    ("retry_backoff", _retry_variant("backoff", "fixed")),
    ("retry_jitter", _retry_variant("jitter", 0.6)),
    ("max_attempts", _retry_variant("max_attempts", 9)),
    ("retry_kind", _retry_variant("kind", "transient")),
)


# ── Run-scoped template names ────────────────────────────────────────────


def _template_name(
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    actors: Sequence[str | ActorRef[Any, Any]] | None = None,
    extra_fingerprint: str = "",
    phase: Phase | None = None,
    base_template: str = "template0",
) -> str:
    """Run-scoped name of the template for these inputs."""
    return template_db_name(
        schema=schema,
        seed_default_actors=seed_default_actors,
        actors=actors,
        prefix=_template_prefix(),
        extra_fingerprint=extra_fingerprint,
        phase=phase,
        base_template=base_template,
    )


# ── Local fixtures and helpers ───────────────────────────────────────────


@pytest.fixture
def forbid_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the test if validation opens a database connection."""

    async def _refuse(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("validation must fail before a database connection is opened")

    monkeypatch.setattr(asyncpg, "connect", _refuse)


def _refuse_discovery(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the test if validation reaches the migration set."""
    from taskq import migrate

    def _refuse() -> None:
        raise AssertionError("validation must fail before migrations are discovered")

    monkeypatch.setattr(migrate, "discover", _refuse)


async def _actor_seed_rows(admin_dsn: str, schema: str) -> list[tuple[str, str]]:
    """The seeded ``(actor, queue)`` pairs, in the suite's codepoint order."""
    conn = await asyncpg.connect(admin_dsn)
    try:
        rows = await conn.fetch(
            f'SELECT actor, queue FROM "{schema}".actor_config'  # noqa: S608  # Why: schema is a fixture-owned validated identifier, no external input.
        )
        # Why sorted here, not ORDER BY: the cluster's collation (e.g.
        # en_US.utf8) may order identifiers differently from Python's
        # codepoint order, and callers compare against sorted() output.
        return sorted((str(row["actor"]), str(row["queue"])) for row in rows)
    finally:
        await conn.close()


async def _actor_rows(admin_dsn: str, schema: str) -> list[str]:
    return [actor_name for actor_name, _ in await _actor_seed_rows(admin_dsn, schema)]


async def _actor_config_row(admin_dsn: str, schema: str, actor_name: str) -> dict[str, Any]:
    """One actor_config row with JSONB parsed, or fail if the row is missing."""
    conn = await asyncpg.connect(admin_dsn)
    try:
        row = await conn.fetchrow(
            f"SELECT max_concurrent, max_pending, queue, result_ttl, metadata, "  # noqa: S608  # Why: schema is a fixture-owned validated identifier; the actor name is $1-bound.
            "retry_base, retry_cap, retry_backoff, retry_jitter, max_attempts, retry_kind, "
            "default_priority, actor_tags "
            f'FROM "{schema}".actor_config WHERE actor = $1',
            actor_name,
        )
        assert row is not None
        return {**dict(row.items()), "metadata": loads(row["metadata"])}
    finally:
        await conn.close()


# ── Fingerprint and name derivation ──────────────────────────────────────


def test_migration_fingerprint_is_a_full_sha256_digest() -> None:
    fingerprint = migration_fingerprint()
    assert _HEX_64.match(fingerprint), fingerprint
    assert migration_fingerprint() == fingerprint


_GOLDEN_DEFAULT_FINGERPRINT = "840870d7c6ea9b19003ebede813a8900482a2ca178c385339a7f39762bcfe9bc"
_GOLDEN_DEFAULT_TEMPLATE_NAME = "tq_tpl_840870d7c6ea9b19003ebede813a8900"
_GOLDEN_BARE_ACTOR_FINGERPRINT = "cb34749cada75b91aff4c2588f1159d2f78ce5063015f62c88e919b696c44068"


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


def test_bare_actor_set_matches_the_legacy_golden_fingerprint() -> None:
    """The richer row encoding must not rename existing bare-name templates."""
    assert migration_fingerprint(actors=["plain_actor"]) == _GOLDEN_BARE_ACTOR_FINGERPRINT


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


def test_explicitly_empty_actor_collections_keep_the_legacy_template_identity() -> None:
    """Seeding nothing is the old unseeded template, not a renamed copy of it.

    The default payload is a compatibility contract: an ``actors`` key on the
    path that seeds no actors would rename every downstream template on
    upgrade, and an empty collection seeds exactly what omitting the argument
    seeds.
    """
    assert migration_fingerprint(actors=None) == _GOLDEN_DEFAULT_FINGERPRINT
    assert migration_fingerprint(actors=()) == _GOLDEN_DEFAULT_FINGERPRINT
    assert migration_fingerprint(actors=[]) == _GOLDEN_DEFAULT_FINGERPRINT
    assert template_db_name(actors=()) == _GOLDEN_DEFAULT_TEMPLATE_NAME
    assert template_db_name(actors=[]) == _GOLDEN_DEFAULT_TEMPLATE_NAME
    assert template_db_name(seed_default_actors=True, actors=None) == template_db_name(
        seed_default_actors=True
    )


def test_custom_actor_sets_derive_one_canonical_template_identity() -> None:
    custom = migration_fingerprint(actors=["plain_actor", _billing_actor])

    assert custom == migration_fingerprint(actors=[_billing_actor, "plain_actor"]), (
        "the actor set is unordered, so another order must not build another template"
    )
    assert custom == migration_fingerprint(
        actors=["plain_actor", _billing_actor, _billing_actor, "plain_actor"]
    ), "an actor repeated in one set seeds one row, so it must not change the template"
    assert template_db_name(actors=["plain_actor", _billing_actor]) == (
        f"{DEFAULT_TEMPLATE_PREFIX}{custom[:32]}"
    )

    # A ref on the default queue declares a full retry curve, so it seeds a
    # richer row than the bare name's legacy stub.
    assert migration_fingerprint(actors=["plain_actor"]) != migration_fingerprint(
        actors=[_default_queue_actor]
    ), (
        "a default ActorRef persists its RetryPolicy curve, so it must not share "
        "the bare name's legacy template"
    )
    # A ref on another queue seeds a different row, so it is a different template.
    plain_billing = migration_fingerprint(actors=["billing_actor"])
    ref_billing = migration_fingerprint(actors=[_billing_actor])
    assert plain_billing != ref_billing, (
        "the queue is part of the seeded row, so a custom-queue ref must not share "
        "the default-queue template"
    )
    assert (
        len(
            {
                migration_fingerprint(actors=None),
                migration_fingerprint(seed_default_actors=True),
                custom,
                plain_billing,
            }
        )
        == 4
    ), "a custom actor set must never share a template with the unseeded or default-seeded builds"


def test_actor_fingerprint_tracks_every_persisted_row_column() -> None:
    """Any change to a persisted column derives a different template."""
    baseline = migration_fingerprint(actors=[_TEMPLATE_CONFIG_ACTOR])
    for field, variant in _CONFLICTING_CHAIN_SEEDS:
        assert migration_fingerprint(actors=[variant]) != baseline, (
            f"a changed {field} persists a different row, so it must derive a different template"
        )


@pytest.mark.parametrize(
    "variant",
    [
        pytest.param(_TEMPLATE_CONFIG_ACTOR.with_options(priority=0), id="zero-priority"),
        pytest.param(_TEMPLATE_CONFIG_ACTOR.with_options(tags=()), id="empty-tags"),
        pytest.param(
            _TEMPLATE_CONFIG_ACTOR.with_options(tags=tuple(reversed(_TEMPLATE_CONFIG_ACTOR.tags))),
            id="reordered-tags",
        ),
    ],
)
def test_actor_fingerprint_distinguishes_empty_and_reordered_defaults(
    variant: ActorRef[Any, Any],
) -> None:
    """Empty defaults and tag order are persisted state, not declaration noise."""
    baseline = migration_fingerprint(actors=[_TEMPLATE_CONFIG_ACTOR])

    assert migration_fingerprint(actors=[variant]) != baseline


def test_actor_fingerprint_depends_on_persisted_values_not_declaration_shape() -> None:
    """Rows that persist identically share a template; policy fields do not count."""
    reordered_metadata = _TEMPLATE_CONFIG_ACTOR.with_options(
        metadata={"nested": {"b": 2, "a": 1}, "tier": "gold"}
    )
    code_owned = _TEMPLATE_CONFIG_ACTOR.with_options(capacity_owner="code")
    budgeted = _TEMPLATE_CONFIG_ACTOR.with_options(
        retry=_TEMPLATE_CONFIG_ACTOR.retry.model_copy(update={"time_budget": timedelta(minutes=5)})
    )
    baseline = migration_fingerprint(actors=[_TEMPLATE_CONFIG_ACTOR])
    for equivalent in (reordered_metadata, code_owned, budgeted):
        assert migration_fingerprint(actors=[equivalent]) == baseline

    omitted_capacity = _TEMPLATE_CONFIG_ACTOR.with_options(max_concurrent=UNSET)
    explicit_null = _TEMPLATE_CONFIG_ACTOR.with_options(max_concurrent=None)
    nulled = migration_fingerprint(actors=[omitted_capacity])
    assert migration_fingerprint(actors=[explicit_null]) == nulled, (
        "an omitted capacity and an explicit NULL persist the same column value"
    )
    assert nulled != baseline


def test_actor_fingerprint_canonicalizes_jsonb_numeric_metadata() -> None:
    """Numerically equal JSONB values share one canonical template identity."""
    integer = _TEMPLATE_CONFIG_ACTOR.with_options(metadata={"nested": {"value": 1}})
    decimal = _TEMPLATE_CONFIG_ACTOR.with_options(metadata={"nested": {"value": 1.0}})

    assert migration_fingerprint(actors=[integer]) == migration_fingerprint(actors=[decimal])

    large_integer = _TEMPLATE_CONFIG_ACTOR.with_options(
        metadata={"value": 1_000_000_000_000_000_100}
    )
    large_decimal = _TEMPLATE_CONFIG_ACTOR.with_options(
        metadata={"value": float(1_000_000_000_000_000_100)}
    )
    assert migration_fingerprint(actors=[large_integer]) == migration_fingerprint(
        actors=[large_decimal]
    )


def test_actor_fingerprint_accepts_an_integral_float_beyond_the_integer_range() -> None:
    """Canonicalization must not make a valid JSON float unencodable."""
    declared = _TEMPLATE_CONFIG_ACTOR.with_options(metadata={"value": 1e23})

    assert migration_fingerprint(actors=[declared])


def test_actor_fingerprint_keeps_interval_precision_beyond_float_seconds() -> None:
    """Intervals enter the fingerprint as exact microseconds, not float seconds."""
    huge = timedelta(days=500_000)
    cap = huge + timedelta(days=1)
    first = _TEMPLATE_CONFIG_ACTOR.with_options(
        retry=RetryPolicy(base=huge + timedelta(microseconds=1), cap=cap)
    )
    second = _TEMPLATE_CONFIG_ACTOR.with_options(
        retry=RetryPolicy(base=huge + timedelta(microseconds=2), cap=cap)
    )
    assert first.retry.base.total_seconds() == second.retry.base.total_seconds(), (
        "the case only proves exact encoding if float seconds cannot tell the rows apart"
    )
    assert migration_fingerprint(actors=[first]) != migration_fingerprint(actors=[second])


def test_custom_actor_fingerprint_is_independent_of_the_default_actor_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    custom = migration_fingerprint(actors=["plain_actor", _billing_actor])
    monkeypatch.setattr(testing_pg, "DEFAULT_ACTORS", ("actor_a",))
    assert migration_fingerprint(actors=["plain_actor", _billing_actor]) == custom, (
        "a custom set replaces the default names, so a changed DEFAULT_ACTORS must "
        "not invalidate it"
    )


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (["a,b", "c"], ["a", "b,c"]),
        (["a:b", "c"], ["a", "b:c"]),
        (["a\tb", "c"], ["a", "b\tc"]),
    ],
    ids=["comma", "colon", "tab"],
)
def test_actor_names_cannot_collide_through_the_fingerprint_encoding(
    first: list[str], second: list[str]
) -> None:
    assert migration_fingerprint(actors=first) != migration_fingerprint(actors=second), (
        "the fingerprint keeps actor names as structured pairs, so a separator inside "
        "a name cannot merge two different sets"
    )


def test_an_actor_name_cannot_collide_with_the_extra_fingerprint() -> None:
    assert migration_fingerprint(actors=["a:b"]) != migration_fingerprint(extra_fingerprint="a:b")


_INVALID_ACTOR_COLLECTIONS: list[tuple[object, type[Exception]]] = [
    ("plain_actor", TypeError),
    (b"plain_actor", TypeError),
    ({"plain_actor": _billing_actor}, TypeError),
    (42, TypeError),
    ([42], TypeError),
    (["billing_actor", _billing_actor], ValueError),
    ([_billing_actor, "billing_actor"], ValueError),
]

_INVALID_ACTOR_IDS = [
    "bare-str",
    "bare-bytes",
    "mapping",
    "not-iterable",
    "wrong-element",
    "conflict-name-first",
    "conflict-ref-first",
]


@pytest.mark.parametrize(("actors", "error"), _INVALID_ACTOR_COLLECTIONS, ids=_INVALID_ACTOR_IDS)
def test_actor_derivation_rejects_invalid_collections_before_discovery(
    monkeypatch: pytest.MonkeyPatch, actors: object, error: type[Exception]
) -> None:
    _refuse_discovery(monkeypatch)
    with pytest.raises(error):
        migration_fingerprint(actors=actors)
    with pytest.raises(error):
        template_db_name(actors=actors)


@pytest.mark.parametrize(
    "actors", [(), [], ["plain_actor"]], ids=["empty-tuple", "empty-list", "one-name"]
)
def test_actor_seeding_modes_cannot_be_combined(
    monkeypatch: pytest.MonkeyPatch, actors: object
) -> None:
    _refuse_discovery(monkeypatch)
    for derive in (migration_fingerprint, template_db_name):
        with pytest.raises(ValueError, match="not both"):
            derive(actors=actors, seed_default_actors=True)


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


_INVALID_DERIVATION_ARGS: list[tuple[dict[str, Any], str]] = [
    ({"schema": "not a schema"}, "schema"),
    ({"phase": "bogus"}, "phase"),
    ({"owner": "bad-owner"}, "owner"),
    ({"base_template": "template1"}, "base_template"),
    ({"migrate_role": "   "}, "migrate_role"),
]
_INVALID_DERIVATION_IDS = ["schema", "phase", "owner", "base-template", "migrate-role"]


@pytest.mark.parametrize(
    ("bad_kwargs", "match"),
    _INVALID_DERIVATION_ARGS,
    ids=_INVALID_DERIVATION_IDS,
)
def test_migration_fingerprint_validates_non_actor_args_before_consuming_actors(
    bad_kwargs: dict[str, Any], match: str
) -> None:
    # Runtime-superset robustness: the typed signature is Sequence, while the
    # runtime helper accepts iterables and must not drain them on rejection.
    actors = iter(["plain_actor"])

    with pytest.raises(ValueError, match=match):
        migration_fingerprint(actors=actors, **bad_kwargs)

    retried = migration_fingerprint(actors=actors)
    assert retried == migration_fingerprint(actors=["plain_actor"]), (
        "a rejected call must leave a one-shot iterable intact so correcting the "
        "argument and retrying derives the seeded fingerprint"
    )
    assert retried != migration_fingerprint()


@pytest.mark.parametrize(
    ("bad_kwargs", "match"),
    [
        ({"prefix": "not-valid!"}, "prefix must be a PostgreSQL identifier"),
        ({"prefix": "t" * 32}, "at most 63 bytes"),
        *_INVALID_DERIVATION_ARGS,
    ],
    ids=["invalid-prefix", "overlong-prefix", *_INVALID_DERIVATION_IDS],
)
def test_template_db_name_validates_non_actor_args_before_consuming_actors(
    bad_kwargs: dict[str, Any], match: str
) -> None:
    # Runtime-superset robustness: even when a runtime iterable reaches the
    # Sequence-typed parameter, rejecting another argument must leave it intact.
    actors = iter(["plain_actor"])

    with pytest.raises(ValueError, match=match):
        template_db_name(actors=actors, **bad_kwargs)

    retried = template_db_name(actors=actors)
    assert retried == template_db_name(actors=["plain_actor"]), (
        "a rejected call must leave a one-shot iterable intact so correcting the "
        "argument and retrying derives the seeded template name"
    )
    assert retried != template_db_name()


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
    ("bad_kwargs", "match"),
    [
        ({"prefix": "not-valid!"}, "prefix must be a PostgreSQL identifier"),
        ({"prefix": "t" * 32}, "at most 63 bytes"),
        *_INVALID_DERIVATION_ARGS,
    ],
    ids=["invalid-prefix", "overlong-prefix", *_INVALID_DERIVATION_IDS],
)
async def test_ensure_validates_non_actor_args_before_consuming_actors(
    forbid_connections: None,
    bad_kwargs: dict[str, Any],
    match: str,
) -> None:
    # Runtime-superset robustness: the typed signature is Sequence, while the
    # runtime helper accepts iterables and must not drain them on rejection.
    actors = iter(["plain_actor"])

    with pytest.raises(ValueError, match=match):
        await ensure_migrated_template_db(
            _NEVER_DIALED_DSN,
            actors=actors,
            **bad_kwargs,
        )

    assert template_db_name(actors=actors) == template_db_name(actors=["plain_actor"]), (
        "a rejected build must leave a one-shot iterable intact so correcting the "
        "argument and retrying derives the seeded identity"
    )


@pytest.mark.parametrize(("actors", "error"), _INVALID_ACTOR_COLLECTIONS, ids=_INVALID_ACTOR_IDS)
async def test_template_build_refuses_invalid_actor_collections_before_connecting(
    forbid_connections: None,
    monkeypatch: pytest.MonkeyPatch,
    actors: object,
    error: type[Exception],
) -> None:
    _refuse_discovery(monkeypatch)
    with pytest.raises(error):
        await ensure_migrated_template_db(_NEVER_DIALED_DSN, actors=actors)
    with pytest.raises(error):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN, _scratch_name("invalid_actors"), actors=actors
        )


@pytest.mark.parametrize(
    "actors", [(), [], ["plain_actor"]], ids=["empty-tuple", "empty-list", "one-name"]
)
async def test_template_build_refuses_conflicting_actor_modes_before_hooks_or_connections(
    forbid_connections: None, monkeypatch: pytest.MonkeyPatch, actors: object
) -> None:
    _refuse_discovery(monkeypatch)
    with pytest.raises(ValueError, match="not both"):
        await ensure_migrated_template_db(
            _NEVER_DIALED_DSN,
            seed_default_actors=True,
            actors=actors,
            extra_setup=_rejecting_extra_setup,
            extra_fingerprint="conflicting-actor-modes",
        )
    with pytest.raises(ValueError, match="not both"):
        await create_migrated_scratch_db(
            _NEVER_DIALED_DSN,
            _scratch_name("conflicting_actor_modes"),
            seed_default_actors=True,
            actors=actors,
            extra_setup=_rejecting_extra_setup,
            extra_fingerprint="conflicting-actor-modes",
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


async def test_clone_rejects_scratch_name_in_custom_template_prefix(
    forbid_connections: None,
) -> None:
    prefix = "tq_recipe_deadbeef_w0_"
    with pytest.raises(ValueError, match="protected template prefix"):
        await clone_scratch_db(
            _NEVER_DIALED_DSN,
            f"{prefix}scratch",
            template_db="tq_sealed_template",
            template_prefix=prefix,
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
        env=clean_cli_subprocess_env(_REPO_ROOT),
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


async def test_extra_setup_observes_the_custom_actor_seeds(
    templates: _TemplateHarness,
) -> None:
    schema = "tq_custom_actors_before_setup"
    observed: list[tuple[str, str]] = []

    async def _read_actor_seeds(conn: asyncpg.Connection, hook_schema: str) -> None:
        rows = await conn.fetch(
            f'SELECT actor, queue FROM "{hook_schema}".actor_config'  # noqa: S608  # Why: schema is a fixture-owned validated identifier, no external input.
        )
        observed.extend(sorted((str(row["actor"]), str(row["queue"])) for row in rows))

    await templates.ensure(
        schema=schema,
        actors=["plain_actor", _billing_actor],
        extra_setup=_read_actor_seeds,
        extra_fingerprint="custom-actor-seeds-before-extra-setup",
    )

    assert observed == [("billing_actor", "billing"), ("plain_actor", "default")], (
        "extra_setup runs after actor seeding, so setup that depends on those rows "
        "must see the exact custom set"
    )


async def test_custom_actor_seeds_travel_from_build_to_every_clone(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    """One resolved actor set names the template, fills it, and reaches clones."""
    schema = "tq_custom_actors"
    materialized = ["plain_actor", _billing_actor]
    # Runtime-superset robustness: the typed public signature is Sequence, while
    # The resolver accepts runtime iterables and must consume a one-shot
    # generator exactly once so template name and rows cannot drift.
    mixed_seeds = (entry for entry in materialized)

    tpl_db = await templates.ensure(schema=schema, actors=mixed_seeds)
    assert tpl_db == _template_name(schema=schema, actors=materialized), (
        "public template_db_name(..., actors=...) must derive the exact name "
        "ensure_migrated_template_db built so teardown targets the right template"
    )
    first_state = await _template_state(pg_dsn, tpl_db)
    assert first_state is not None
    assert bool(first_state["datistemplate"]) is True
    assert bool(first_state["datallowconn"]) is False

    # Reversed and duplicated input is the same set, so it reuses the build.
    again = await templates.ensure(
        schema=schema, actors=[_billing_actor, "plain_actor", "plain_actor", _billing_actor]
    )
    assert again == tpl_db
    again_state = await _template_state(pg_dsn, again)
    assert again_state is not None
    assert int(again_state["oid"]) == int(first_state["oid"]), (
        "the resolved actor set is unordered and duplicate-free, so the second call "
        "must reuse the sealed template"
    )

    expected = [("billing_actor", "billing"), ("plain_actor", "default")]

    one_shot = _scratch_name("custom_actors_one_shot")
    one_shot_dsn = await templates.clone(
        one_shot, schema=schema, actors=["plain_actor", _billing_actor]
    )
    try:
        assert await _actor_seed_rows(one_shot_dsn, schema) == expected
    finally:
        await templates.drop_scratch(one_shot)

    direct = _scratch_name("custom_actors_direct")
    direct_dsn = await templates.clone_from_template(direct, template_db=tpl_db)
    try:
        assert await _actor_seed_rows(direct_dsn, schema) == expected, (
            "cloning a sealed template must carry the custom rows without repeating the actor input"
        )
    finally:
        await templates.drop_scratch(direct)


async def test_an_actor_seeded_on_two_queues_builds_distinct_templates(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    schema = "tq_actor_queues"
    default_queue = await templates.ensure(schema=schema, actors=["billing_actor"])
    billing_queue = await templates.ensure(schema=schema, actors=[_billing_actor])
    assert billing_queue != default_queue

    default_state = await _template_state(pg_dsn, default_queue)
    billing_state = await _template_state(pg_dsn, billing_queue)
    assert default_state is not None and billing_state is not None
    assert int(default_state["oid"]) != int(billing_state["oid"])

    for tpl_name, expected in (
        (default_queue, [("billing_actor", "default")]),
        (billing_queue, [("billing_actor", "billing")]),
    ):
        scratch = _scratch_name(f"actor_queue_{expected[0][1]}")
        dsn = await templates.clone_from_template(scratch, template_db=tpl_name)
        try:
            assert await _actor_seed_rows(dsn, schema) == expected
        finally:
            await templates.drop_scratch(scratch)


async def test_an_empty_actor_collection_reuses_the_unseeded_template(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    schema = "tq_empty_actor_set"
    unseeded = await templates.ensure(schema=schema)
    explicit_empty = await templates.ensure(schema=schema, actors=())

    assert explicit_empty == unseeded
    unseeded_state = await _template_state(pg_dsn, unseeded)
    empty_state = await _template_state(pg_dsn, explicit_empty)
    assert unseeded_state is not None and empty_state is not None
    assert int(empty_state["oid"]) == int(unseeded_state["oid"]), (
        "an empty actor set seeds nothing, so it must reuse the unseeded build"
    )

    scratch = _scratch_name("empty_actor_set")
    dsn = await templates.clone(scratch, schema=schema, actors=[])
    try:
        assert await _actor_seed_rows(dsn, schema) == []
    finally:
        await templates.drop_scratch(scratch)


async def test_chained_base_actor_queue_conflict_fails_closed(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    """A chained child fails closed when a base row uses a different queue."""

    @actor(name="x_actor", queue="billing")
    async def _x_billing_actor(payload: _ActorPayload) -> None:
        del payload

    schema = "tq_chain_actor_conflict"
    base = await templates.ensure(schema=schema, phase="pre", actors=["x_actor"])

    conflicting_child = _template_name(
        schema=schema,
        phase="post",
        base_template=base,
        actors=[_x_billing_actor],
    )
    with pytest.raises(ValueError, match=r"x_actor.*default.*billing"):
        await templates.ensure(
            schema=schema,
            phase="post",
            base_template=base,
            actors=[_x_billing_actor],
        )

    assert await _template_state(pg_dsn, conflicting_child) is None, (
        "a conflicting chained build must not leave a sealed or partial template behind"
    )

    same_queue_child = await templates.ensure(
        schema=schema,
        phase="post",
        base_template=base,
        actors=["x_actor", _billing_actor],
    )
    scratch = _scratch_name("chain_actor_same_queue")
    dsn = await templates.clone_from_template(scratch, template_db=same_queue_child)
    try:
        assert await _actor_seed_rows(dsn, schema) == [
            ("billing_actor", "billing"),
            ("x_actor", "default"),
        ]
    finally:
        await templates.drop_scratch(scratch)


async def test_chained_base_rejects_a_seed_differing_in_any_persisted_column(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    """A chained build may not let a base row silently win over its own seed."""
    schema = "tq_chain_actor_seed_conflicts"
    base = await templates.ensure(schema=schema, actors=[_TEMPLATE_CONFIG_ACTOR])

    for field, variant in _CONFLICTING_CHAIN_SEEDS:
        child = _template_name(schema=schema, base_template=base, actors=[variant])
        with pytest.raises(ValueError, match=rf"actor_a.*{field}"):
            await templates.ensure(schema=schema, base_template=base, actors=[variant])
        assert await _template_state(pg_dsn, child) is None, (
            f"a chained build conflicting on {field} must not leave a template behind"
        )

    # Key order is not a persisted difference: the identical row passes the
    # guard, and the base's own row survives the insert.
    reordered = _TEMPLATE_CONFIG_ACTOR.with_options(
        metadata={"nested": {"b": 2, "a": 1}, "tier": "gold"}
    )
    equivalent_child = await templates.ensure(schema=schema, base_template=base, actors=[reordered])
    scratch = _scratch_name("chain_actor_row_equivalent")
    dsn = await templates.clone_from_template(scratch, template_db=equivalent_child)
    try:
        row = await _actor_config_row(dsn, schema, "actor_a")
    finally:
        await templates.drop_scratch(scratch)
    assert row["max_concurrent"] == 2
    assert row["max_pending"] == 3
    assert row["queue"] == "default"
    assert row["result_ttl"] == 60.0
    assert row["metadata"] == {"nested": {"a": 1, "b": 2}, "tier": "gold"}
    assert row["retry_base"] == timedelta(seconds=4)
    assert row["max_attempts"] == 5
    assert row["default_priority"] == 7
    assert row["actor_tags"] == ["tier:gold", "team:platform"], (
        "the seeded row keeps the declaration order of the actor's tags"
    )

    # A JSON boolean is not a JSON number: jsonb keeps them distinct even
    # though Python's == says True equals 1, so the guard must still refuse.
    boolean_nested = _TEMPLATE_CONFIG_ACTOR.with_options(
        metadata={"tier": "gold", "nested": {"a": True, "b": 2}}
    )
    with pytest.raises(ValueError, match=r"actor_a.*metadata"):
        await templates.ensure(schema=schema, base_template=base, actors=[boolean_nested])

    # The default-actor path is guarded too: the base's actor_a row is not
    # the legacy stub seed_default_actors=True asks for.
    with pytest.raises(ValueError, match=r"actor_a.*max_concurrent"):
        await templates.ensure(schema=schema, base_template=base, seed_default_actors=True)


async def test_chained_seed_guard_does_not_reuse_a_legacy_conflicting_template(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    """An old sealed child must not bypass the full-row conflict guard."""
    schema = "tq_chain_actor_seed_cache"
    base = await templates.ensure(schema=schema, actors=[_TEMPLATE_CONFIG_ACTOR])
    inputs = template_module._validate_template_inputs(
        schema=schema,
        phase=None,
        base_template=base,
        owner=None,
        migrate_role=None,
    )
    legacy_payload = template_module._migration_fingerprint_payload(
        inputs,
        seed_default_actors=True,
        actor_seeds=None,
        extra_fingerprint="",
    )
    assert (
        legacy_payload.pop("chained_actor_seed_guard")
        == template_module._CHAINED_ACTOR_SEED_GUARD_FINGERPRINT
    )
    legacy_digest = template_module._fingerprint_digest(legacy_payload)
    legacy_child = (
        f"{_template_prefix()}{legacy_digest[: template_module._TEMPLATE_NAME_DIGEST_CHARS]}"
    )
    current_child = _template_name(schema=schema, base_template=base, seed_default_actors=True)
    assert current_child != legacy_child

    # This is the conflicting sealed child the previous fingerprint reused.
    await _create_database(pg_dsn, legacy_child, template=base)
    await _execute(
        pg_dsn,
        f'ALTER DATABASE "{legacy_child}" WITH IS_TEMPLATE = true ALLOW_CONNECTIONS = false',
    )
    templates.templates.extend((legacy_child, current_child))

    with pytest.raises(ValueError, match=r"actor_a.*max_concurrent"):
        await templates.ensure(schema=schema, base_template=base, seed_default_actors=True)

    assert await _template_state(pg_dsn, current_child) is None
    legacy_state = await _template_state(pg_dsn, legacy_child)
    assert legacy_state is not None and bool(legacy_state["datistemplate"]) is True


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


async def test_pre_phase_build_accepts_a_sealed_base_without_a_ledger(
    pg_dsn: str, templates: _TemplateHarness
) -> None:
    """A custom sealed base need not already contain a TaskQ schema or ledger."""
    schema = "tq_chain_without_ledger"
    base_db = f"{_template_prefix()}without_ledger"
    templates.templates.append(base_db)
    await _create_database(pg_dsn, base_db)
    base_conn = await asyncpg.connect(pg_dsn, database=base_db)
    try:
        await base_conn.execute("CREATE TABLE public.base_marker (id integer)")
    finally:
        await base_conn.close()
    await _execute(
        pg_dsn,
        f'ALTER DATABASE "{base_db}" WITH IS_TEMPLATE = true ALLOW_CONNECTIONS = false',
    )

    child_db = await templates.ensure(schema=schema, phase="pre", base_template=base_db)
    scratch_name = _scratch_name("chain_without_ledger")
    scratch_dsn = await templates.clone(
        scratch_name, schema=schema, phase="pre", base_template=base_db
    )

    assert child_db != base_db
    assert await _migration_keys(scratch_dsn, schema) == _bundled_keys(phase="pre")
    assert await _fetchval(scratch_dsn, "SELECT to_regclass('public.base_marker')") is not None
    await templates.drop_scratch(scratch_name)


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


class _TargetedDropFailingConnection:
    """Delegating connection that fails ``DROP DATABASE`` for specific database names."""

    def __init__(self, inner: asyncpg.Connection, *, errors_by_db: dict[str, Exception]) -> None:
        self._inner = inner
        self._errors_by_db = errors_by_db

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        normalized = query.lstrip().upper()
        if normalized.startswith("DROP DATABASE"):
            for db_name, error in self._errors_by_db.items():
                if f'"{db_name}"' in query:
                    raise error
        return await self._inner.execute(query, *args, **kwargs)


@pytest.mark.parametrize(
    "fail_template",
    [pytest.param(False, id="single-failure"), pytest.param(True, id="multiple-failures")],
)
async def test_template_harness_cleanup_attempts_every_drop_when_earlier_drops_fail(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    fail_template: bool,
) -> None:
    """Shared harness teardown drops every remaining database even after an earlier drop fails."""
    suffix = "multi" if fail_template else "single"
    sc_first = _scratch_name(f"harness_cleanup_{suffix}_1")
    sc_second = _scratch_name(f"harness_cleanup_{suffix}_2")
    tpl_first = f"{_template_prefix()}harness_cleanup_{suffix}_1"
    tpl_second = f"{_template_prefix()}harness_cleanup_{suffix}_2"

    scratch_error = asyncpg.exceptions.InsufficientPrivilegeError("injected scratch drop failure")
    template_error = asyncpg.exceptions.InsufficientPrivilegeError("injected template drop failure")
    errors_by_db: dict[str, Exception] = {sc_second: scratch_error}
    if fail_template:
        errors_by_db[tpl_second] = template_error

    harness = _TemplateHarness(
        admin_dsn=pg_dsn,
        templates=[tpl_first, tpl_second],
        scratch=[sc_first, sc_second],
    )
    real_connect = asyncpg.connect

    async def _connect(dsn: str, **kwargs: Any) -> Any:
        inner = await real_connect(dsn, **kwargs)
        return _TargetedDropFailingConnection(inner, errors_by_db=errors_by_db)

    try:
        for db_name in (sc_first, sc_second):
            await _drop_quietly(pg_dsn, db_name)
            await _create_database(pg_dsn, db_name)
        for tpl_db in (tpl_first, tpl_second):
            await _drop_template(pg_dsn, tpl_db)
            await _create_database(pg_dsn, tpl_db)
            await _execute(
                pg_dsn,
                f'ALTER DATABASE "{tpl_db}" WITH IS_TEMPLATE = true ALLOW_CONNECTIONS = false',
            )

        with monkeypatch.context() as scoped:
            scoped.setattr(asyncpg, "connect", _connect)
            if fail_template:
                with pytest.raises(ExceptionGroup) as group_info:
                    await harness.cleanup()
                assert group_info.value.exceptions == (scratch_error, template_error)
            else:
                with pytest.raises(asyncpg.exceptions.InsufficientPrivilegeError) as exc_info:
                    await harness.cleanup()
                assert exc_info.value is scratch_error

        assert await _template_state(pg_dsn, sc_first) is None, (
            "a failed earlier scratch drop must not skip dropping subsequent scratch databases"
        )
        assert await _template_state(pg_dsn, tpl_first) is None, (
            "a failed earlier drop must not skip dropping owned templates"
        )
        if fail_template:
            assert await _template_state(pg_dsn, tpl_second) is not None
        else:
            assert await _template_state(pg_dsn, tpl_second) is None, (
                "a failed scratch drop must not skip dropping any owned template"
            )
        assert await _template_state(pg_dsn, sc_second) is not None, (
            "positive control: the injected drop failure actually prevented dropping sc_second"
        )
    finally:
        for db_name in (sc_first, sc_second):
            await _drop_quietly(pg_dsn, db_name)
        for tpl_db in (tpl_first, tpl_second):
            with contextlib.suppress(Exception):
                await _drop_template(pg_dsn, tpl_db)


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


async def test_template_plain_concurrent_indexes_preserves_ledger_parity(
    pg_dsn: str,
    templates: _TemplateHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Building a template DB runs concurrent index migrations in plain mode
    while preserving a valid index, ``use_transaction=False``, and the exact
    rendered checksum in ``schema_migrations``."""
    from taskq import migrate as migrate_mod
    from taskq.migrate import Migration

    real_migrations = migrate_mod.discover()
    concurrent_migration = Migration(
        version="90.40.00_01",
        phase="pre",
        description="template_concurrent_index",
        filename="90.40.00_01_pre_template_concurrent_index.sql",
        sql_template=(
            "-- taskq:no-transaction\n"
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_template_plain_idx "
            'ON "{schema}".jobs (queue);\n'
        ),
        use_transaction=False,
    )
    monkeypatch.setattr(migrate_mod, "discover", lambda: [*real_migrations, concurrent_migration])

    schema = "tq_plain_cic"
    extra_fp = "plain-concurrent-index-parity"
    tpl_db = _template_name(schema=schema, extra_fingerprint=extra_fp)
    await _drop_template(pg_dsn, tpl_db)

    with structlog.testing.capture_logs() as captured:
        built = await templates.ensure(schema=schema, extra_fingerprint=extra_fp)
    assert built == tpl_db
    assert any(
        e.get("event") == "migration-no-transaction" and e.get("key") == concurrent_migration.key
        for e in captured
    ), f"expected migration-no-transaction log for synthetic migration: {captured}"
    assert not any(e.get("event") == "migration-concurrent-index-started" for e in captured), (
        "template build must run concurrent index migrations in plain mode without "
        f"emitting migration-concurrent-index-started: {captured}"
    )
    scratch_dsn = await templates.clone(
        _scratch_name("plain_cic"),
        schema=schema,
        extra_fingerprint=extra_fp,
    )
    conn = await asyncpg.connect(scratch_dsn)
    try:
        row = await conn.fetchrow(
            f'SELECT checksum, use_transaction FROM "{schema}".schema_migrations '  # noqa: S608
            "WHERE version = $1",
            concurrent_migration.key,
        )
        assert row is not None
        assert row["checksum"] == concurrent_migration.checksum(schema)
        assert row["use_transaction"] is False

        valid = await conn.fetchval(
            """
            SELECT ix.indisvalid AND ix.indisready AND ix.indislive
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
            WHERE n.nspname = $1 AND c.relname = 'jobs_template_plain_idx'
            """,
            schema,
        )
        assert valid is True
    finally:
        await conn.close()
