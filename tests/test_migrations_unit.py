"""Unit tests for the migration runner's pure functions (no PG required).

Covers ``discover``, ``render``, ``Migration`` dataclass behavior,
``split_statements``, and ``apply_pending``/``list_applied`` error paths
that don't need a live database connection.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import structlog.testing

from taskq import migrate
from taskq._migrate_concurrent import (
    ConcurrentIndexCreate,
    attach_failure_context,
    get_failure_context,
    preflight_concurrent_index_create,
    reject_transaction_control,
    validate_no_transaction_index_statements,
)
from taskq.migrate import Migration


def _fake_package(files: dict[str, str]) -> type:
    """Build a ``importlib.resources.files()`` stand-in for monkeypatching.

    Keys are filenames, values are file contents. Contents are stored as
    UTF-8 bytes and decoded with the requested encoding so tests exercise
    ``discover()``'s real decode path (e.g. ``utf-8-sig`` BOM handling).
    """

    class FakeEntry:
        def __init__(self, name: str, content: str) -> None:
            self.name = name
            self._content_bytes = content.encode("utf-8")

        def is_file(self) -> bool:
            return True

        def read_text(self, encoding: str = "utf-8") -> str:
            return self._content_bytes.decode(encoding)

    class FakePackage:
        def iterdir(self):
            return [FakeEntry(name, content) for name, content in files.items()]

    return FakePackage


def test_discover_returns_sorted_migrations() -> None:
    migrations = migrate.discover()
    assert migrations, "expected at least one bundled migration"
    # pre phase sorts before post for the same version
    sort_keys = [(m.version, 0 if m.phase == "pre" else 1) for m in migrations]
    assert sort_keys == sorted(sort_keys), "migrations must be sorted by version then phase"


def test_discover_all_filenames_match_convention() -> None:
    for m in migrate.discover():
        assert m.phase in ("pre", "post")
        assert m.description
        assert m.filename.endswith(".sql")


def test_migration_key_format() -> None:
    m = migrate.discover()[0]
    assert m.key == f"{m.version}:{m.phase}"


def test_migration_checksum_is_stable_for_same_schema() -> None:
    m = migrate.discover()[0]
    assert m.checksum("taskq") == m.checksum("taskq")


def test_migration_checksum_differs_for_different_schema() -> None:
    m = migrate.discover()[0]
    if "{schema}" in m.sql_template:
        assert m.checksum("taskq") != m.checksum("other")
    else:
        # If the template has no {schema} placeholder, checksums are equal
        assert m.checksum("taskq") == m.checksum("other")


def test_migration_render_substitutes_schema() -> None:
    m = migrate.discover()[0]
    rendered = m.render("myschema")
    assert "{schema}" not in rendered
    assert "myschema" in rendered


def test_render_substitutes_schema_placeholder() -> None:
    rendered = migrate.render('CREATE SCHEMA "{schema}";', "taskq")
    assert rendered == 'CREATE SCHEMA "taskq";'


def test_render_doubles_curly_braces_to_literals() -> None:
    """SQL files escape literal curly braces by doubling them."""
    rendered = migrate.render("SELECT '{{not a placeholder}}';", "taskq")
    assert rendered == "SELECT '{not a placeholder}';"


def test_render_rejects_invalid_schema_name() -> None:
    with pytest.raises(ValueError, match="invalid schema name"):
        migrate.render('CREATE SCHEMA "{schema}";', "invalid-schema!")


def test_render_rejects_schema_with_semicolon() -> None:
    with pytest.raises(ValueError, match="invalid schema name"):
        migrate.render('CREATE SCHEMA "{schema}";', "taskq; DROP SCHEMA")


def test_render_rejects_empty_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema name"):
        migrate.render('CREATE SCHEMA "{schema}";', "")


def test_render_accepts_underscore_schema() -> None:
    rendered = migrate.render('CREATE SCHEMA "{schema}";', "my_schema")
    assert rendered == 'CREATE SCHEMA "my_schema";'


def test_list_applied_rejects_invalid_schema() -> None:
    """list_applied validates schema before touching the DB."""
    with pytest.raises(ValueError, match="invalid schema name"):
        import asyncio

        asyncio.run(migrate.list_applied(object(), "invalid;schema"))  # type: ignore[arg-type]


def test_list_invalid_indexes_rejects_invalid_schema() -> None:
    """list_invalid_indexes validates schema before touching the DB."""
    with pytest.raises(ValueError, match="invalid schema name"):
        import asyncio

        asyncio.run(migrate.list_invalid_indexes(object(), "invalid;schema"))  # type: ignore[arg-type]


def test_apply_pending_rejects_invalid_schema() -> None:
    """apply_pending validates schema before touching the DB."""
    with pytest.raises(ValueError, match="invalid schema name"):
        import asyncio

        asyncio.run(migrate.apply_pending(object(), schema="bad schema!"))  # type: ignore[arg-type]


def test_migration_dataclass_is_frozen() -> None:
    from dataclasses import FrozenInstanceError

    m = migrate.discover()[0]
    with pytest.raises(FrozenInstanceError):
        m.version = "99.99.99_99"  # type: ignore[misc]


def test_migration_render_uses_render_function() -> None:
    """Migration.render delegates to the module-level render function."""
    m = Migration(
        version="01.00.00_01",
        phase="pre",
        description="test",
        filename="test.sql",
        sql_template='CREATE SCHEMA "{schema}";',
    )
    assert m.render("taskq") == 'CREATE SCHEMA "taskq";'


def test_discover_rejects_invalid_filename(monkeypatch: pytest.MonkeyPatch) -> None:
    """discover() raises ValueError for filenames that don't match convention."""

    class FakeEntry:
        def __init__(self, name: str, content: str = "-- empty\n") -> None:
            self.name = name
            self._content = content

        def is_file(self) -> bool:
            return True

        def read_text(self, encoding: str = "utf-8") -> str:
            return self._content

    class FakePackage:
        def iterdir(self):
            return [FakeEntry("bad_name.sql")]

    monkeypatch.setattr(migrate.resources, "files", lambda _pkg: FakePackage())
    with pytest.raises(ValueError, match="does not match convention"):
        migrate.discover()


def test_discover_skips_non_sql_files(monkeypatch: pytest.MonkeyPatch) -> None:
    """discover() ignores non-.sql files and directories."""

    class FakeEntry:
        def __init__(self, name: str, is_file: bool = True) -> None:
            self.name = name
            self._is_file = is_file

        def is_file(self) -> bool:
            return self._is_file

        def read_text(self, encoding: str = "utf-8") -> str:
            return "-- empty\n"

    class FakePackage:
        def iterdir(self):
            return [
                FakeEntry("__init__.py"),
                FakeEntry("__pycache__", is_file=False),
            ]

    monkeypatch.setattr(migrate.resources, "files", lambda _pkg: FakePackage())
    assert migrate.discover() == []


# ── ledger-identity uniqueness (schema_migrations' primary key) ────────────


def test_discover_refuses_two_files_on_one_ledger_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two bundled files sharing version-sequence and phase are one ledger row.

    The runner reads the ledger once up front, so both files count as pending,
    the first records the shared key, and the second's INSERT dies on
    ``schema_migrations_pkey`` mid-run: deterministic red on every fresh-schema
    apply (every CI leg that migrates a throwaway schema). discover() must
    refuse the bundle instead, naming both files, before any consumer touches
    the database. Reproduced from PR #429's board: it added
    ``01.00.19_01_pre_admin_audit.sql`` while main had just landed
    ``01.00.19_01_pre_fence_probe_index.sql``, and both legs that apply
    migrations failed with the pkey violation.
    """
    files = {
        "01.00.19_01_pre_fence_probe_index.sql": "SELECT 1;",
        "01.00.19_01_pre_admin_audit.sql": "SELECT 2;",
    }
    monkeypatch.setattr(migrate.resources, "files", lambda _pkg: _fake_package(files)())

    with pytest.raises(ValueError, match=r"01\.00\.19_01:pre.*fence_probe_index.*admin_audit"):
        migrate.discover()


def test_discover_allows_pre_and_post_at_one_version(monkeypatch: pytest.MonkeyPatch) -> None:
    """The legitimate pair shape: one version, one pre file, one post file.

    The ledger identity is ``{version}:{phase}``, so a pre/post pair at the
    same version is two distinct identities, not a collision. Refusing this
    shape would false-positive every phased migration the runner exists to
    support.
    """
    files = {
        "01.00.03_01_pre_idempotency_scope.sql": "SELECT 1;",
        "01.00.03_01_post_idempotency_scope_drop_old_index.sql": "SELECT 2;",
    }
    monkeypatch.setattr(migrate.resources, "files", lambda _pkg: _fake_package(files)())

    found = migrate.discover()

    assert [m.key for m in found] == ["01.00.03_01:pre", "01.00.03_01:post"]


def test_bundled_migrations_have_unique_ledger_keys() -> None:
    """The shipped tree's invariant: no two bundled files share a ledger identity.

    This is the pin that fails a PR adding a file whose version-sequence pair
    and phase duplicate an already-bundled file, in the fast matrix with a
    message naming both files, instead of red every migration-applying CI leg
    with a bare pkey violation from whichever file sorted second.
    """
    keys = [m.key for m in migrate.discover()]
    duplicates = sorted({key for key in keys if keys.count(key) > 1})
    assert not duplicates, (
        f"bundled migrations collide on ledger identity {duplicates}: "
        "schema_migrations' primary key is {version}:{phase}, so the second "
        "file of a collision violates it on every fresh-schema apply. "
        "Renumber one file's version-sequence pair."
    )


# ── bundled discovery & variant caches ───────────────────────────────────


def _count_path_io(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """Wrap ``pathlib.Path``'s traversal methods with delegating call counters.

    ``migrate.resources.files`` is left untouched, so the identity guard in
    ``taskq.migrate`` keeps serving the cached bundled helpers and the counts
    measure real filesystem traversal.
    """
    counts = {"iterdir": 0, "is_file": 0, "is_dir": 0, "read_text": 0}
    for name in counts:
        original: Callable[..., object] = getattr(Path, name)

        def counted(
            self: Path,
            *args: object,
            _original: Callable[..., object] = original,
            _name: str = name,
            **kwargs: object,
        ) -> object:
            counts[_name] += 1
            return _original(self, *args, **kwargs)

        monkeypatch.setattr(Path, name, counted)
    return counts


def _migration_with_bundled_variants() -> Migration:
    return next(
        m
        for m in migrate.discover()
        if migrate._variant_templates(m.filename)  # pyright: ignore[reportPrivateUsage]  # Why: the cache tests pin the bundled helper's warm behaviour directly.
    )


def test_warm_discovery_and_variant_reads_perform_no_filesystem_io() -> None:
    """Warm discover() and _variant_templates() serve the caches with zero
    filesystem traversal.

    Frequent readiness probes must not re-walk the 100+ bundled SQL files
    on the event loop. A cold positive-control window first proves the Path
    instrumentation observes real traversal on uncached reads; the warm
    counted window then repeats each call and must observe no traversal.
    """
    variant_migration = _migration_with_bundled_variants()
    migrate._bundled_migrations.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: clears the process cache so the positive-control window measures real cold traversal.
    migrate._bundled_variant_templates.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    with pytest.MonkeyPatch.context() as cold_patch:
        cold_counts = _count_path_io(cold_patch)
        cold_migrations = migrate.discover()
        cold_templates = migrate._variant_templates(variant_migration.filename)  # pyright: ignore[reportPrivateUsage]  # Why: exercises the bundled variant cache path directly.

    assert cold_migrations
    assert cold_templates
    assert cold_counts["iterdir"] > 0
    assert cold_counts["is_file"] > 0
    assert cold_counts["is_dir"] > 0
    assert cold_counts["read_text"] > 0

    with pytest.MonkeyPatch.context() as warm_patch:
        warm_counts = _count_path_io(warm_patch)
        repeated = [migrate.discover() for _ in range(2)]
        templates = migrate._variant_templates(variant_migration.filename)  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    assert repeated[0] == repeated[1] == cold_migrations
    assert templates == cold_templates
    assert warm_counts == {"iterdir": 0, "is_file": 0, "is_dir": 0, "read_text": 0}


def test_warm_drift_checks_perform_no_filesystem_io() -> None:
    """A warm readiness drift check caches missing variant directories too."""
    migrations = migrate.discover()
    applied = {m.key: m.checksum("taskq") for m in migrations}
    migrate._bundled_variant_templates.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: clears the variant cache so the positive-control window measures real cold traversal.

    with pytest.MonkeyPatch.context() as cold_patch:
        cold_counts = _count_path_io(cold_patch)
        assert migrate._detect_checksum_drifts(migrations, applied, "taskq") == []  # pyright: ignore[reportPrivateUsage]  # Why: drives the shared readiness/apply drift path without a database.

    assert cold_counts["is_dir"] > 0
    assert cold_counts["iterdir"] > 0
    assert cold_counts["is_file"] > 0
    assert cold_counts["read_text"] > 0

    with pytest.MonkeyPatch.context() as warm_patch:
        warm_counts = _count_path_io(warm_patch)
        assert migrate._detect_checksum_drifts(migrations, applied, "taskq") == []  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    assert warm_counts == {"iterdir": 0, "is_file": 0, "is_dir": 0, "read_text": 0}


def test_warm_evaluate_schema_status_performs_no_filesystem_io() -> None:
    """The pure readiness entry point rides the warm bundled caches.

    Hosts without an asyncpg connection evaluate readiness on every probe,
    including against a ledger holding a migration's published historical
    checksum, so neither the bundle nor the variant history may be re-walked.
    """
    migrations = migrate.discover()
    variant_migration = _migration_with_bundled_variants()
    historical_template = migrate._variant_templates(  # pyright: ignore[reportPrivateUsage]  # Why: reads a published historical template to construct the ledger checksum.
        variant_migration.filename
    )[0]
    applied = {m.key: m.checksum("taskq") for m in migrations}
    applied[variant_migration.key] = hashlib.sha256(
        migrate.render(historical_template, "taskq").encode("utf-8")
    ).hexdigest()
    migrate._bundled_migrations.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: clears both caches so the positive-control window measures real cold traversal.
    migrate._bundled_variant_templates.cache_clear()  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    with pytest.MonkeyPatch.context() as cold_patch:
        cold_counts = _count_path_io(cold_patch)
        cold_status = migrate.evaluate_schema_status(applied)

    assert cold_status.drifts == ()
    assert cold_status.is_current is True
    assert cold_counts["iterdir"] > 0
    assert cold_counts["is_file"] > 0
    assert cold_counts["is_dir"] > 0
    assert cold_counts["read_text"] > 0

    with pytest.MonkeyPatch.context() as warm_patch:
        warm_counts = _count_path_io(warm_patch)
        status = migrate.evaluate_schema_status(applied)

    assert status == cold_status
    assert warm_counts == {"iterdir": 0, "is_file": 0, "is_dir": 0, "read_text": 0}


def test_discover_returns_caller_isolated_copies_on_warm_calls() -> None:
    """Warm discover() returns equal sequences as distinct list instances.

    Callers receive fresh lists over the cached migrations, so mutating a
    returned list (clear, append) cannot corrupt cached process state.
    """
    first = migrate.discover()
    second = migrate.discover()
    assert first == second
    assert first is not second

    first.clear()
    third = migrate.discover()

    assert third == second
    assert len(third) > 0


def test_variant_templates_returns_caller_isolated_copies_on_warm_calls() -> None:
    """_variant_templates() returns fresh lists for a migration with
    bundled variants; mutating one result never alters later results."""
    target = _migration_with_bundled_variants()
    first = migrate._variant_templates(target.filename)  # pyright: ignore[reportPrivateUsage]  # Why: the cache tests pin the bundled helper's warm behaviour directly.
    second = migrate._variant_templates(target.filename)  # pyright: ignore[reportPrivateUsage]  # Why: as above.
    assert first == second
    assert first is not second

    first.clear()

    assert migrate._variant_templates(target.filename) == second  # pyright: ignore[reportPrivateUsage]  # Why: as above.
    assert second


def test_monkeypatched_resources_files_serves_fake_without_poisoning_bundled_cache(
    tmp_path: Path,
) -> None:
    """A patched resources.files is served uncached on every call — including
    when a synthetic variant collides with an already-warm bundled filename —
    and once it unwinds the real cached bundle is served again, unpolluted."""
    real = migrate.discover()
    variant_migration = _migration_with_bundled_variants()
    real_variants = migrate._variant_templates(variant_migration.filename)  # pyright: ignore[reportPrivateUsage]  # Why: the cache tests pin the bundled helper's warm behaviour directly.
    assert real_variants
    filename = "01.00.00_01_pre_cache_fake.sql"
    migration_file = tmp_path / filename
    migration_file.write_text("SELECT 1;", encoding="utf-8")
    variant_dir = tmp_path / "_variants" / Path(filename).stem
    variant_dir.mkdir(parents=True)
    variant_file = variant_dir / "00.sql"
    variant_file.write_text("SELECT 2;", encoding="utf-8")
    same_key_variant_dir = tmp_path / "_variants" / Path(variant_migration.filename).stem
    same_key_variant_dir.mkdir(parents=True)
    same_key_variant_file = same_key_variant_dir / "00.sql"
    same_key_variant_file.write_text("SELECT 5;", encoding="utf-8")

    with pytest.MonkeyPatch.context() as resources_patch:
        resources_patch.setattr(migrate.resources, "files", lambda _pkg: tmp_path)

        assert [m.filename for m in migrate.discover()] == [filename]
        assert migrate._variant_templates(filename) == ["SELECT 2;"]  # pyright: ignore[reportPrivateUsage]  # Why: as above.
        assert migrate._variant_templates(variant_migration.filename) == ["SELECT 5;"]  # pyright: ignore[reportPrivateUsage]  # Why: verifies same-key bypass against a warm bundled entry.

        migration_file.write_text("SELECT 3;", encoding="utf-8")
        variant_file.write_text("SELECT 4;", encoding="utf-8")
        same_key_variant_file.write_text("SELECT 6;", encoding="utf-8")

        assert [m.sql_template for m in migrate.discover()] == ["SELECT 3;"]
        assert migrate._variant_templates(filename) == ["SELECT 4;"]  # pyright: ignore[reportPrivateUsage]  # Why: as above.
        assert migrate._variant_templates(variant_migration.filename) == ["SELECT 6;"]  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    assert migrate.discover() == real
    assert migrate._variant_templates(variant_migration.filename) == real_variants  # pyright: ignore[reportPrivateUsage]  # Why: as above.


# ── use_transaction / no-transaction directive ─────────────────────────────


def _discover_with_content(monkeypatch: pytest.MonkeyPatch, content: str) -> Migration:
    files = {"90.00.00_01_post_directive.sql": content}
    monkeypatch.setattr(migrate.resources, "files", lambda _pkg: _fake_package(files)())
    (m,) = migrate.discover()
    return m


def test_migration_use_transaction_defaults_to_true() -> None:
    """Existing call sites construct Migration without the field: default True."""
    m = Migration(
        version="01.00.00_01",
        phase="pre",
        description="test",
        filename="test.sql",
        sql_template="SELECT 1;",
    )
    assert m.use_transaction is True


#: The shipped migrations (version <= 01.00.52_05) allowed to run outside a
#: transaction, by key. Pins shipped history so older transactional migrations
#: cannot be accidentally retrofitted, while allowing 01.00.53+ migrations to
#: adopt concurrent index creation validated by the runner's guards.
_NO_TRANSACTION_ALLOWLIST: frozenset[str] = frozenset(
    {"01.00.44_02:pre", "01.00.44_10:pre", "01.00.51_04:pre", "01.00.52_05:post"}
)
_SHIPPED_HISTORY_CEILING: str = "01.00.52_05"


def test_bundled_migrations_are_transactional_except_the_allowlist() -> None:
    """Shipped history (<= 01.00.52_05) keeps its exact no-transaction set;
    newer non-allowlisted ``-- taskq:no-transaction`` files must be validated
    concurrent-index migrations, and every bundled no-transaction migration
    passes both pre-execution guards."""
    discovered = migrate.discover()
    assert discovered, "expected bundled migrations"
    shipped_outside_tx = {
        m.key for m in discovered if m.version <= _SHIPPED_HISTORY_CEILING and not m.use_transaction
    }
    assert shipped_outside_tx == _NO_TRANSACTION_ALLOWLIST, (
        "the shipped history's no-transaction migrations drifted from the "
        f"allowlist (unexpected: {shipped_outside_tx - _NO_TRANSACTION_ALLOWLIST}, "
        f"stale: {_NO_TRANSACTION_ALLOWLIST - shipped_outside_tx})"
    )
    for m in discovered:
        if not m.use_transaction:
            statements = migrate.split_statements(m.render("taskq"))
            reject_transaction_control(m, statements)
            index_plan = validate_no_transaction_index_statements(m, statements, schema="taskq")
            if m.version > _SHIPPED_HISTORY_CEILING and m.key not in _NO_TRANSACTION_ALLOWLIST:
                assert index_plan.has_concurrently is True, (
                    f"non-allowlisted -- taskq:no-transaction migration {m.key} "
                    f"({m.filename}) must contain validated CREATE/DROP INDEX "
                    "CONCURRENTLY statements or be explicitly added to "
                    "_NO_TRANSACTION_ALLOWLIST"
                )


def test_partition_held_index_migration_is_one_online_build() -> None:
    """01.00.55_02 builds ``reservation_slots_partition_held_idx``
    CONCURRENTLY, as the file's only statement.

    The index is the partition-headroom access path on a hot table, so it must
    keep the concurrent form: a transactional build holds a write-blocking lock
    for the whole scan, and any second statement in the file loses that form
    altogether. ``reservation_slots`` is a plain table, never a hypertable, so
    the blocking fallback must stay off - opting in would only invite the
    lock-bounded scan this table never needs.
    """
    (migration,) = [m for m in migrate.discover() if m.key == "01.00.55_02:pre"]
    assert migration.use_transaction is False
    assert migration.hypertable_fallback_blocking is False

    statements = migrate.split_statements(migration.render("taskq"))
    assert len(statements) == 1, statements
    plan = validate_no_transaction_index_statements(migration, statements, schema="taskq")
    assert plan.has_concurrently is True
    assert plan.create is not None
    assert plan.create.index_name == "reservation_slots_partition_held_idx"
    assert plan.create.table_schema == "taskq"
    assert plan.create.table_name == "reservation_slots"


def test_archive_failure_index_migration_is_one_online_build() -> None:
    """01.00.56_01 builds ``jobs_archive_status_finished_at_idx``
    CONCURRENTLY, as the file's only statement, with the blocking fallback on.

    The archive is a hot table for the retention sweep and the admin reads, so
    a transactional build would hold a write-blocking lock for the whole scan.
    ``jobs_archive`` is also the table TimescaleDB deployments convert to a
    hypertable, and a hypertable rejects ``CONCURRENTLY``: without the opt-in
    directive the upgrade would fail closed on every already-converted fleet.
    """
    (migration,) = [m for m in migrate.discover() if m.key == "01.00.56_01:pre"]
    assert migration.use_transaction is False
    assert migration.hypertable_fallback_blocking is True

    statements = migrate.split_statements(migration.render("taskq"))
    assert len(statements) == 1, statements
    plan = validate_no_transaction_index_statements(migration, statements, schema="taskq")
    assert plan.has_concurrently is True
    assert plan.create is not None
    assert plan.create.index_name == "jobs_archive_status_finished_at_idx"
    assert plan.create.table_schema == "taskq"
    assert plan.create.table_name == "jobs_archive"


def test_batches_completed_at_index_migration_is_one_online_build() -> None:
    """01.00.57_01 builds ``batches_completed_at_idx`` CONCURRENTLY, as the
    file's only statement, with no blocking fallback.

    The daily prune seeks this index while batches keep completing, so a
    transactional build would hold a write-blocking lock for the whole scan.
    ``batches`` is never a TimescaleDB hypertable or a native partitioned
    table, so the concurrent form is always available here and the fallback
    must stay off: opting in would only invite the lock-bounded scan this table
    never needs.
    """
    (migration,) = [m for m in migrate.discover() if m.key == "01.00.57_01:pre"]
    assert migration.use_transaction is False
    assert migration.hypertable_fallback_blocking is False

    statements = migrate.split_statements(migration.render("taskq"))
    assert len(statements) == 1, statements
    plan = validate_no_transaction_index_statements(migration, statements, schema="taskq")
    assert plan.has_concurrently is True
    assert plan.create is not None
    assert plan.create.index_name == "batches_completed_at_idx"
    assert plan.create.table_schema == "taskq"
    assert plan.create.table_name == "batches"


def test_jobs_archive_batch_id_index_migration_is_one_online_build() -> None:
    """01.00.60_01 builds ``jobs_archive_batch_id_idx`` CONCURRENTLY, as the
    file's only statement, with the blocking fallback on.

    The archive probe of a batch lookup seeks this index while the archive
    sweep keeps writing, so a transactional build would hold a write-blocking
    lock for the whole scan. ``jobs_archive`` is also the table TimescaleDB
    deployments convert to a hypertable, and a hypertable rejects
    ``CONCURRENTLY``: without the opt-in directive the upgrade would fail
    closed on every already-converted fleet.
    """
    (migration,) = [m for m in migrate.discover() if m.key == "01.00.60_01:pre"]
    assert migration.use_transaction is False
    assert migration.hypertable_fallback_blocking is True

    statements = migrate.split_statements(migration.render("taskq"))
    assert len(statements) == 1, statements
    plan = validate_no_transaction_index_statements(migration, statements, schema="taskq")
    assert plan.has_concurrently is True
    assert plan.create is not None
    assert plan.create.index_name == "jobs_archive_batch_id_idx"
    assert plan.create.table_schema == "taskq"
    assert plan.create.table_name == "jobs_archive"


def test_discover_marks_directive_in_leading_comment_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m = _discover_with_content(
        monkeypatch,
        "-- Rebuild an index without locking writes.\n"
        "-- taskq:no-transaction\n"
        "-- The literal {schema} token is substituted at apply time.\n"
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS t_idx ON "{schema}".t (id);\n',
    )
    assert m.use_transaction is False


def test_discover_defaults_transactional_without_directive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m = _discover_with_content(
        monkeypatch,
        '-- Just a normal migration.\nCREATE TABLE "{schema}".t (id int);\n',
    )
    assert m.use_transaction is True


def test_discover_accepts_directive_whitespace_variants(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m = _discover_with_content(
        monkeypatch,
        "   --taskq:no-transaction   \nSELECT 1;\n",
    )
    assert m.use_transaction is False


def test_discover_ignores_directive_after_first_sql_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The directive only counts in the leading comment block, a stray
    ``-- taskq:no-transaction`` later in the file must not flip semantics."""
    m = _discover_with_content(
        monkeypatch,
        'CREATE TABLE "{schema}".t (id int);\n-- taskq:no-transaction\n',
    )
    assert m.use_transaction is True


def test_discover_ignores_directive_in_later_comment_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m = _discover_with_content(
        monkeypatch,
        "SELECT 1;\n-- a mid-file comment block\n-- taskq:no-transaction\nSELECT 2;\n",
    )
    assert m.use_transaction is True


def test_discover_honors_directive_in_bom_prefixed_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A UTF-8 BOM (Windows editors) must not silently disable the directive."""
    m = _discover_with_content(
        monkeypatch,
        "\ufeff-- taskq:no-transaction\nSELECT 1;\n",
    )
    assert m.use_transaction is False


def test_discover_accepts_directive_with_trailing_note(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real-world directives carry a reason after the token
    (``-- taskq:no-transaction  needed for CIC``); silently ignoring that
    form defeats the opt-out, the migration runs transactional anyway."""
    m = _discover_with_content(
        monkeypatch,
        "-- taskq:no-transaction  needed for CIC\nSELECT 1;\n",
    )
    assert m.use_transaction is False


def test_discover_accepts_directive_mixed_case(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m = _discover_with_content(
        monkeypatch,
        "-- TaskQ:No-Transaction\nSELECT 1;\n",
    )
    assert m.use_transaction is False


def test_discover_rejects_directive_lookalike_and_warns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``-- taskq:no-transactional`` must not match (the token boundary stops
    prefix drift), but it looks like a directive attempt, warn so the author
    notices instead of silently running transactional."""
    with structlog.testing.capture_logs() as captured:
        m = _discover_with_content(
            monkeypatch,
            "-- taskq:no-transactional\nSELECT 1;\n",
        )
    assert m.use_transaction is True
    warnings = [e for e in captured if e.get("event") == "migration-directive-unrecognized"]
    assert warnings, "expected an unrecognized-directive warning"
    assert warnings[0].get("filename") == "90.00.00_01_post_directive.sql"
    assert "taskq:no-transactional" in str(warnings[0].get("line"))


def test_discover_warns_on_directive_typo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with structlog.testing.capture_logs() as captured:
        m = _discover_with_content(
            monkeypatch,
            "-- taskq:no-transction\nSELECT 1;\n",
        )
    assert m.use_transaction is True
    assert any(e.get("event") == "migration-directive-unrecognized" for e in captured)


def test_discover_exact_directive_logs_no_unrecognized_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with structlog.testing.capture_logs() as captured:
        m = _discover_with_content(
            monkeypatch,
            "-- taskq:no-transaction\nSELECT 1;\n",
        )
    assert m.use_transaction is False
    assert not any(e.get("event") == "migration-directive-unrecognized" for e in captured)


def test_shipped_migrations_emit_no_unrecognized_directive_warnings() -> None:
    """Bundled migration comments must not trigger unrecognized-directive warnings."""
    with structlog.testing.capture_logs() as captured:
        migrations = migrate.discover()
    assert migrations
    warnings = [e for e in captured if e.get("event") == "migration-directive-unrecognized"]
    assert warnings == [], f"unexpected directive warnings in shipped migrations: {warnings!r}"


def test_directive_changes_checksum(monkeypatch: pytest.MonkeyPatch) -> None:
    """The directive lives inside the SQL template, so toggling it changes
    the checksum, drift detection catches an edited-in-place directive."""
    sql = "-- taskq:no-transaction\nSELECT 1;\n"
    with_directive = Migration(
        version="90.00.00_01",
        phase="post",
        description="d",
        filename="f.sql",
        sql_template=sql,
    )
    without_directive = Migration(
        version="90.00.00_01",
        phase="post",
        description="d",
        filename="f.sql",
        sql_template="SELECT 1;\n",
    )
    assert with_directive.checksum("taskq") != without_directive.checksum("taskq")


# ── split_statements ────────────────────────────────────────────────────────


def test_split_statements_empty_input() -> None:
    assert migrate.split_statements("") == []
    assert migrate.split_statements("   \n  ") == []


def test_split_statements_single_statement_without_semicolon() -> None:
    assert migrate.split_statements("SELECT 1") == ["SELECT 1"]


def test_split_statements_two_statements() -> None:
    assert migrate.split_statements("SELECT 1; SELECT 2;") == ["SELECT 1", "SELECT 2"]


def test_split_statements_ignores_semicolon_in_string_literal() -> None:
    assert migrate.split_statements("INSERT INTO t VALUES ('a;b'); SELECT 1;") == [
        "INSERT INTO t VALUES ('a;b')",
        "SELECT 1",
    ]


def test_split_statements_handles_doubled_quote_escape() -> None:
    assert migrate.split_statements("SELECT 'it''s;';") == ["SELECT 'it''s;'"]


def test_split_statements_handles_e_string_backslash_escape() -> None:
    # In E'...' strings a backslash escapes the next char, so the first '
    # here does not terminate the string.
    assert migrate.split_statements("SELECT E'a\\';b';") == ["SELECT E'a\\';b'"]


def test_split_statements_ignores_semicolon_in_quoted_identifier() -> None:
    assert migrate.split_statements('SELECT 1 AS "we;ird";') == ['SELECT 1 AS "we;ird"']


def test_split_statements_keeps_leading_comment_attached() -> None:
    assert migrate.split_statements("-- a;b\nSELECT 1;") == ["-- a;b\nSELECT 1"]


def test_split_statements_ignores_semicolons_in_block_comment() -> None:
    assert migrate.split_statements("/* one ; two ; */ SELECT 1; SELECT 2;") == [
        "/* one ; two ; */ SELECT 1",
        "SELECT 2",
    ]


def test_split_statements_handles_nested_block_comments() -> None:
    sql = "/* outer /* inner ; */ still outer ; */ SELECT 1;"
    assert migrate.split_statements(sql) == ["/* outer /* inner ; */ still outer ; */ SELECT 1"]


def test_split_statements_ignores_semicolons_in_dollar_quoted_body() -> None:
    sql = (
        "CREATE FUNCTION f() RETURNS void AS $$\n"
        "BEGIN\n"
        "    RAISE NOTICE 'x;y';\n"
        "END;\n"
        "$$ LANGUAGE plpgsql;\n"
        "SELECT 1;"
    )
    assert migrate.split_statements(sql) == [
        "CREATE FUNCTION f() RETURNS void AS $$\n"
        "BEGIN\n"
        "    RAISE NOTICE 'x;y';\n"
        "END;\n"
        "$$ LANGUAGE plpgsql",
        "SELECT 1",
    ]


def test_split_statements_handles_tagged_dollar_quotes() -> None:
    sql = "DO $body$\nBEGIN\n    PERFORM 1;\nEND\n$body$;\nSELECT 1;"
    assert migrate.split_statements(sql) == [
        "DO $body$\nBEGIN\n    PERFORM 1;\nEND\n$body$",
        "SELECT 1",
    ]


def test_split_statements_handles_dollar_quote_inside_other_tag() -> None:
    # A different tag inside a dollar-quoted body must not close it.
    sql = "SELECT $outer$ a $inner$ b $inner$ c $outer$; SELECT 1;"
    assert migrate.split_statements(sql) == [
        "SELECT $outer$ a $inner$ b $inner$ c $outer$",
        "SELECT 1",
    ]


def test_split_statements_drops_comment_only_chunks() -> None:
    assert migrate.split_statements("-- only a comment;\n") == []
    assert migrate.split_statements("SELECT 1; -- trailing\n; SELECT 2;") == [
        "SELECT 1",
        "SELECT 2",
    ]


def test_split_statements_strips_trailing_semicolon_and_whitespace() -> None:
    assert migrate.split_statements("\n SELECT 1 ;\n") == ["SELECT 1"]


def test_split_statements_handles_empty_dollar_quoted_string() -> None:
    assert migrate.split_statements("SELECT $$$$;") == ["SELECT $$$$"]


def test_split_statements_handles_unicode_dollar_tag() -> None:
    # Postgres dollar tags follow identifier rules and may be non-ASCII.
    assert migrate.split_statements("SELECT $é$a;b$é$; SELECT 2;") == [
        "SELECT $é$a;b$é$",
        "SELECT 2",
    ]


def test_split_statements_cr_only_line_ending_ends_line_comment() -> None:
    """Postgres ends ``--`` comments at ``\\r`` too; otherwise the comment
    swallows the rest of a CR-only file and statements are silently dropped."""
    assert migrate.split_statements("SELECT 1; -- c\rSELECT 2;") == [
        "SELECT 1",
        "-- c\rSELECT 2",
    ]


def test_split_statements_e_string_right_after_statement_boundary() -> None:
    assert migrate.split_statements("SELECT 1;E'\\'';") == ["SELECT 1", "E'\\''"]


def test_split_statements_dollar_sign_inside_identifier() -> None:
    """``a$b$c`` is a legal Postgres identifier; ``$b$`` must not be read as
    a dollar-quote opener here, a tag cannot immediately follow an
    identifier character (same rule as the E'...' detection)."""
    assert migrate.split_statements("SELECT a$b$c; SELECT 2;") == [
        "SELECT a$b$c",
        "SELECT 2",
    ]


def test_split_statements_dollar_quote_after_punctuation_still_parses() -> None:
    """The identifier-char gate must not block real dollar quotes: after
    whitespace, a comma, or an open paren there is no identifier char before
    the ``$``, so the tag still opens a quoted body."""
    assert migrate.split_statements("SELECT 1, $tag$x$tag$ FROM t; SELECT 2;") == [
        "SELECT 1, $tag$x$tag$ FROM t",
        "SELECT 2",
    ]
    assert migrate.split_statements("SELECT f($tag$x$tag$); SELECT 2;") == [
        "SELECT f($tag$x$tag$)",
        "SELECT 2",
    ]


def test_split_statements_unicode_escape_string_regression() -> None:
    """Regression pins for U&'...' literals: backslash is not an escape
    outside E'...', and '' still doubles."""
    assert migrate.split_statements("SELECT U&'d\\0061t\\+000061'; SELECT 2;") == [
        "SELECT U&'d\\0061t\\+000061'",
        "SELECT 2",
    ]
    assert migrate.split_statements("SELECT U&'x''y'; SELECT 2;") == [
        "SELECT U&'x''y'",
        "SELECT 2",
    ]


# ── transaction-control guard for non-transactional migrations ──────────────


def _nt_migration() -> Migration:
    return Migration(
        version="90.00.00_01",
        phase="post",
        description="d",
        filename="f.sql",
        sql_template="-- taskq:no-transaction\nSELECT 1;\n",
        use_transaction=False,
    )


def test_reject_transaction_control_accepts_plain_statements() -> None:
    reject_transaction_control(_nt_migration(), ["SELECT 1", "CREATE TABLE t (id int)"])


@pytest.mark.parametrize(
    "keyword", ["BEGIN", "begin", "COMMIT", "ROLLBACK", "END", "ABORT", "START"]
)
def test_reject_transaction_control_rejects_keywords(keyword: str) -> None:
    with pytest.raises(ValueError, match="transaction-control"):
        reject_transaction_control(_nt_migration(), [f"{keyword} WORK"])


def test_reject_transaction_control_rejects_after_leading_comments() -> None:
    """split_statements keeps leading comments attached; the guard must see
    past them or a ``-- comment\\nBEGIN`` would slip through."""
    with pytest.raises(ValueError, match="transaction-control"):
        reject_transaction_control(_nt_migration(), ["-- explain\n/* plus */\nBEGIN"])


def test_reject_transaction_control_message_names_migration_and_keyword() -> None:
    with pytest.raises(ValueError, match=r"f\.sql.*'COMMIT'"):
        reject_transaction_control(_nt_migration(), ["COMMIT"])


@pytest.mark.parametrize(
    "statement",
    [
        "SAVEPOINT sp1",
        "RELEASE SAVEPOINT sp1",
        "SET LOCAL statement_timeout = 0",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "set local statement_timeout = 0",  # lowercase variant
    ],
)
def test_reject_transaction_control_rejects_transaction_scoped_statements(
    statement: str,
) -> None:
    """``SAVEPOINT``/``RELEASE`` would fail loudly at execution outside a
    transaction, but the guard's value is rejecting the file before anything
    runs. ``SET LOCAL``/``SET TRANSACTION`` are worse: outside a transaction
    they are SILENT no-ops (server WARNING only), so the author believes e.g.
    the statement timeout was disabled for a long build when it was not."""
    with pytest.raises(ValueError, match="transaction-control"):
        reject_transaction_control(_nt_migration(), [statement])


def test_reject_transaction_control_rejects_set_local_after_leading_comments() -> None:
    with pytest.raises(ValueError, match="transaction-control"):
        reject_transaction_control(
            _nt_migration(), ["-- tune for the long build\nSET LOCAL statement_timeout = 0"]
        )


def test_reject_transaction_control_message_names_set_local_keyword() -> None:
    with pytest.raises(ValueError, match=r"f\.sql.*'SET LOCAL'"):
        reject_transaction_control(_nt_migration(), ["SET LOCAL statement_timeout = 0"])


def test_reject_transaction_control_accepts_session_set_and_checkpoint() -> None:
    # Deliberate allowlist: plain set / set session is session-scoped, it
    # behaves identically inside and outside a transaction, so opting out
    # changes nothing about it and it is not deceptive. checkpoint is a
    # cluster-level maintenance statement with no transaction semantics at
    # all. Neither pretends the runner is managing a transaction, so the
    # guard stays out of the way.
    reject_transaction_control(
        _nt_migration(),
        ["SET work_mem = '1GB'", "SET SESSION work_mem = '1GB'", "CHECKPOINT"],
    )


@pytest.mark.parametrize(
    "statement",
    [
        "SET /* x */ LOCAL statement_timeout = 0",
        "SET -- x\nLOCAL statement_timeout = 0",
        "SET/**/LOCAL statement_timeout = 0",
        "/* a /* b */ c */ SET LOCAL statement_timeout = 0",
    ],
)
def test_reject_transaction_control_rejects_comment_trivia_bypasses(statement: str) -> None:
    """Comments are valid trivia here because Postgres treats them as
    whitespace between keywords, ``SET /* x */ LOCAL`` is the same statement
    to the server as ``SET LOCAL`` (and /* */ comments NEST), so the guard
    must skip them too or these forms slip past as silent no-ops."""
    with pytest.raises(ValueError, match="transaction-control"):
        reject_transaction_control(_nt_migration(), [statement])


def test_reject_transaction_control_rejects_begin_after_nested_comment() -> None:
    """A nested /* ... /* ... */ ... */ block comment before BEGIN must not
    hide it, Postgres sees straight through to the keyword."""
    with pytest.raises(ValueError, match="transaction-control"):
        reject_transaction_control(_nt_migration(), ["/* a /* b */ c */ BEGIN"])


def test_reject_transaction_control_message_names_set_local_through_comments() -> None:
    """The rejection message names the keyword even when comments intervene."""
    with pytest.raises(ValueError, match=r"f\.sql.*'SET LOCAL'"):
        reject_transaction_control(_nt_migration(), ["SET /* tune */ LOCAL statement_timeout = 0"])


def test_reject_transaction_control_allows_session_set_through_comments() -> None:
    """Comments between SET and a session-scoped keyword keep it ALLOWED:
    the keyword is what decides, not the trivia around it."""
    reject_transaction_control(
        _nt_migration(),
        ["SET /* tune */ work_mem = '1GB'", "SET -- tune\nSESSION work_mem = '1GB'"],
    )


# ── apply-failure diagnosis rendering ────────────────────────────────────────

# The startup action line differs from the CLI's: a worker/startup apply
# failure is retried by restarting the process, not by re-running the CLI.
_STARTUP_ACTION_LINE = (
    "Action: restart is safe, migrations are idempotent and self-heal on retry; "
    "if the failure repeats, run `taskq migrate up` and report the output."
)


def _tx_diagnosis() -> migrate.ApplyFailureDiagnosis:
    return migrate.ApplyFailureDiagnosis(
        headline="deadlock detected",
        failed_filename="01.00.00_01_pre_failing.sql",
        use_transaction=True,
        invalid_indexes=(),
        schema="taskq",
    )


def _nt_diagnosis() -> migrate.ApplyFailureDiagnosis:
    return migrate.ApplyFailureDiagnosis(
        headline="canceling statement due to statement timeout",
        failed_filename="01.00.02_01_post_concurrent_idx.sql",
        use_transaction=False,
        invalid_indexes=("jobs_queue_idx",),
        schema="taskq",
    )


def _generic_diagnosis() -> migrate.ApplyFailureDiagnosis:
    return migrate.ApplyFailureDiagnosis(
        headline="boom",
        failed_filename=None,
        use_transaction=None,
        invalid_indexes=(),
        schema="taskq",
    )


def _guard_rejection_diagnosis() -> migrate.ApplyFailureDiagnosis:
    return migrate.ApplyFailureDiagnosis(
        headline="migration '01.00.02_01_post_txctl.sql' is marked no-transaction "
        "but contains transaction-control statement 'BEGIN'; remove it, "
        "the runner manages transactions",
        failed_filename="01.00.02_01_post_txctl.sql",
        use_transaction=False,
        invalid_indexes=(),
        schema="taskq",
        guard_rejected=True,
    )


# Expected line lists mirror tests/test_cli_migrate.py verbatim so CLI
# byte-identity is pinned at the renderer level.
_TX_DEFAULT_LINES = [
    "migration 01.00.00_01_pre_failing.sql failed: deadlock detected",
    "It ran in a transaction and rolled back: nothing from the migration was applied.",
    "Action: fix the error and re-run `taskq migrate up`.",
]
_NT_DEFAULT_LINES = [
    "migration 01.00.02_01_post_concurrent_idx.sql failed: canceling statement due to statement timeout",
    "It ran WITHOUT a transaction (-- taskq:no-transaction): statements "
    "before the failure remain applied, and the migration was NOT recorded "
    "in the ledger.",
    'INVALID index(es) in schema "taskq": jobs_queue_idx, an interrupted '
    "CREATE INDEX CONCURRENTLY left them behind.",
    "Action: re-run `taskq migrate up`, the migration is idempotent and "
    "drops/rebuilds the debris itself.",
]
_GENERIC_DEFAULT_LINES = [
    "migration failed: boom",
    "Action: fix the error and re-run `taskq migrate up`, already-applied migrations are skipped.",
]
# A guard rejection executed nothing and does not heal on re-run, so the
# report must say so instead of the (false) generic no-transaction wording ,
# and the startup restart-safe action line is equally false, so the guard
# variant renders identically for both surfaces.
_GUARD_REJECTION_LINES = [
    "migration 01.00.02_01_post_txctl.sql failed: migration '01.00.02_01_post_txctl.sql' "
    "is marked no-transaction but contains transaction-control statement 'BEGIN'; "
    "remove it, the runner manages transactions",
    "Nothing was executed: the file was rejected by the pre-execution "
    "migration guard before any statement ran.",
    "Action: fix the rejected migration file and re-run `taskq migrate up`.",
]


@pytest.mark.parametrize(
    ("make", "startup", "expected"),
    [
        pytest.param(_tx_diagnosis, False, _TX_DEFAULT_LINES, id="transactional-default"),
        pytest.param(
            _tx_diagnosis,
            True,
            [*_TX_DEFAULT_LINES[:-1], _STARTUP_ACTION_LINE],
            id="transactional-startup",
        ),
        pytest.param(_nt_diagnosis, False, _NT_DEFAULT_LINES, id="no-transaction-default"),
        pytest.param(
            _nt_diagnosis,
            True,
            [*_NT_DEFAULT_LINES[:-1], _STARTUP_ACTION_LINE],
            id="no-transaction-startup",
        ),
        pytest.param(_generic_diagnosis, False, _GENERIC_DEFAULT_LINES, id="generic-default"),
        pytest.param(
            _generic_diagnosis,
            True,
            [*_GENERIC_DEFAULT_LINES[:-1], _STARTUP_ACTION_LINE],
            id="generic-startup",
        ),
        pytest.param(
            _guard_rejection_diagnosis,
            False,
            _GUARD_REJECTION_LINES,
            id="guard-rejection-default",
        ),
        pytest.param(
            _guard_rejection_diagnosis,
            True,
            _GUARD_REJECTION_LINES,
            id="guard-rejection-startup-identical",
        ),
    ],
)
def test_render_apply_failure_lines(
    make: Callable[[], migrate.ApplyFailureDiagnosis],
    startup: bool,
    expected: list[str],
) -> None:
    """The renderer reproduces the CLI's three report variants verbatim and
    swaps only the action line for startup (worker/UI) failures."""
    assert migrate.render_apply_failure_lines(make(), startup=startup) == expected


def test_render_apply_failure_lines_omits_invalid_line_without_debris() -> None:
    """A no-transaction failure with no INVALID-index debris omits the
    INVALID line (mirrors the CLI's conditional)."""
    d = migrate.ApplyFailureDiagnosis(
        headline="connection was closed mid-build",
        failed_filename="01.00.02_01_post_concurrent_idx.sql",
        use_transaction=False,
        invalid_indexes=(),
        schema="taskq",
    )
    lines = migrate.render_apply_failure_lines(d)
    assert len(lines) == 3
    assert not any("INVALID" in line for line in lines)


def test_apply_failure_diagnosis_dataclass_is_frozen() -> None:
    from dataclasses import FrozenInstanceError

    d = _generic_diagnosis()
    with pytest.raises(FrozenInstanceError):
        d.headline = "changed"  # type: ignore[misc]


def test_apply_failure_diagnosis_rejects_filename_without_use_transaction() -> None:
    """The renderer branches on use_transaction whenever failed_filename is
    set, so the pair must be consistent: a filename with use_transaction=None
    would silently render the no-transaction wording. Fail fast instead."""
    with pytest.raises(ValueError, match="use_transaction"):
        migrate.ApplyFailureDiagnosis(
            headline="boom",
            failed_filename="01.00.00_01_pre_failing.sql",
            use_transaction=None,
            invalid_indexes=(),
            schema="taskq",
        )


# ── apply-failure diagnosis attribution ─────────────────────────────────────


def _phase_scenario_migrations() -> tuple[Migration, Migration]:
    """discover() order for the --phase misattribution scenario: an
    earlier-version pending :post sorts before a later-version :pre (the
    sort key is version first), so under ``migrate up --phase pre``, where
    only the :pre applies and fails, the first-unrecorded heuristic would
    blame the wrong file."""
    earlier_pending_post = Migration(
        version="01.00.00_01",
        phase="post",
        description="d",
        filename="01.00.00_01_post_pending.sql",
        sql_template="SELECT 1;",
    )
    later_failing_pre = Migration(
        version="01.00.02_01",
        phase="pre",
        description="d",
        filename="01.00.02_01_pre_failing.sql",
        sql_template="SELECT 1;",
    )
    return earlier_pending_post, later_failing_pre


async def test_diagnose_apply_failure_prefers_tagged_migration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under --phase the first unrecorded migration in discover() order is
    not necessarily the one that failed. apply_pending tags the exception
    with the failing migration; the diagnosis must trust the tag over the
    heuristic."""
    earlier_pending_post, later_failing_pre = _phase_scenario_migrations()
    monkeypatch.setattr(migrate, "discover", lambda: [earlier_pending_post, later_failing_pre])
    monkeypatch.setattr(migrate, "list_applied", AsyncMock(return_value=set()))
    exc = RuntimeError("boom")
    attach_failure_context(exc, failed_migration=later_failing_pre)

    d = await migrate.diagnose_apply_failure(object(), "taskq", exc)  # type: ignore[arg-type]  # Why: the tagged path never touches the conn (transactional tag), so a stand-in suffices.

    assert d.failed_filename == "01.00.02_01_pre_failing.sql"
    assert d.use_transaction is True


async def test_diagnose_apply_failure_untagged_falls_back_to_first_unrecorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An untagged exception (raised outside apply_pending's per-migration
    loop, e.g. the ledger ensure) keeps the original heuristic: first
    unrecorded in discover() order."""
    earlier_pending_post, later_failing_pre = _phase_scenario_migrations()
    monkeypatch.setattr(migrate, "discover", lambda: [earlier_pending_post, later_failing_pre])
    monkeypatch.setattr(migrate, "list_applied", AsyncMock(return_value=set()))

    d = await migrate.diagnose_apply_failure(object(), "taskq", RuntimeError("boom"))  # type: ignore[arg-type]  # Why: list_applied is monkeypatched, so the conn stand-in is never used.

    assert d.failed_filename == "01.00.00_01_post_pending.sql"
    assert d.use_transaction is True


async def test_diagnose_apply_failure_tagged_no_transaction_gathers_invalid_indexes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tagged path must still gather INVALID-index debris when the
    tagged migration opted out of the transaction wrapper, an interrupted
    CREATE INDEX CONCURRENTLY is exactly the failure the tag exists for."""
    tagged = Migration(
        version="01.00.02_01",
        phase="post",
        description="d",
        filename="01.00.02_01_post_concurrent_idx.sql",
        sql_template="SELECT 1;",
        use_transaction=False,
    )
    monkeypatch.setattr(migrate, "list_invalid_indexes", AsyncMock(return_value=["jobs_queue_idx"]))
    exc = RuntimeError("boom")
    attach_failure_context(exc, failed_migration=tagged)

    d = await migrate.diagnose_apply_failure(object(), "taskq", exc)  # type: ignore[arg-type]  # Why: list_invalid_indexes is monkeypatched, so the conn stand-in is never used.

    assert d.failed_filename == "01.00.02_01_post_concurrent_idx.sql"
    assert d.use_transaction is False
    assert d.invalid_indexes == ("jobs_queue_idx",)


async def test_diagnose_apply_failure_headline_falls_back_to_type_name() -> None:
    """An exception whose first str() line is empty/whitespace must not
    render ``migration failed: `` with an empty headline, use the
    exception's type name instead."""
    d = await migrate.diagnose_apply_failure(  # type: ignore[arg-type]  # Why: the generic path suppresses every read, so a conn stand-in is fine.
        object(), "taskq", RuntimeError("   \nDETAIL: something")
    )
    assert d.headline == "RuntimeError"


# ── concurrent-index SQL head parser, directives & error contracts ──────────


def test_discover_parses_hypertable_fallback_directive_with_no_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both leading directives are parsed in a single leading comment block."""
    with structlog.testing.capture_logs() as captured:
        m = _discover_with_content(
            monkeypatch,
            "-- taskq:no-transaction\n"
            "-- TaskQ:Hypertable-Fallback=Blocking  -- safe for jobs_archive\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_idx ON "{schema}".jobs (id);\n',
        )
    assert m.use_transaction is False
    assert m.hypertable_fallback_blocking is True
    assert not any(e.get("event") == "migration-directive-unrecognized" for e in captured)


def test_discover_warns_on_unknown_hypertable_fallback_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An invalid hypertable-fallback value fails closed and logs a warning."""
    with structlog.testing.capture_logs() as captured:
        m = _discover_with_content(
            monkeypatch,
            "-- taskq:no-transaction\n"
            "-- taskq:hypertable-fallback=skip\n"
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_idx ON "{schema}".jobs (id);\n',
        )
    assert m.use_transaction is False
    assert m.hypertable_fallback_blocking is False
    assert any(e.get("event") == "migration-directive-unrecognized" for e in captured)


@pytest.mark.parametrize(
    ("sql", "expected_index", "expected_table"),
    [
        pytest.param(
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_q_idx ON "taskq".jobs (queue)',
            "jobs_q_idx",
            "jobs",
            id="basic-create",
        ),
        pytest.param(
            "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS Jobs_Unique_Idx ON TASKQ.Jobs (id)",
            "jobs_unique_idx",
            "jobs",
            id="unquoted-case-folding-unique",
        ),
        pytest.param(
            "CREATE /* a /* b */ c */ UNIQUE INDEX /* d */ CONCURRENTLY\n"
            'IF /* e */ NOT -- line\nEXISTS "Mixed""Idx"\n'
            'ON "taskq"."MixedTable" (id)',
            'Mixed"Idx',
            "MixedTable",
            id="quoted-identifiers-and-nested-comments",
        ),
    ],
)
def test_validate_no_transaction_index_statements_parses_valid_creates(
    sql: str, expected_index: str, expected_table: str
) -> None:
    plan = validate_no_transaction_index_statements(_nt_migration(), [sql], schema="taskq")
    assert plan.has_concurrently is True
    assert plan.create is not None
    assert plan.create.index_name == expected_index
    assert plan.create.table_schema == "taskq"
    assert plan.create.table_name == expected_table


def test_validate_no_transaction_index_statements_accepts_multiple_drops_and_legacy_pair() -> None:
    multi_drop = validate_no_transaction_index_statements(
        _nt_migration(),
        [
            'DROP INDEX CONCURRENTLY IF EXISTS "taskq".idx_a',
            'DROP INDEX CONCURRENTLY IF EXISTS "taskq".idx_b',
        ],
        schema="taskq",
    )
    assert multi_drop.create is None
    assert multi_drop.has_concurrently is True
    assert len(multi_drop.drops) == 2

    legacy_pair = validate_no_transaction_index_statements(
        _nt_migration(),
        [
            'DROP INDEX CONCURRENTLY IF EXISTS "taskq".jobs_q_idx',
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_q_idx ON "taskq".jobs (queue)',
        ],
        schema="taskq",
    )
    assert legacy_pair.create is not None
    assert legacy_pair.create.index_name == "jobs_q_idx"
    assert len(legacy_pair.drops) == 1


@pytest.mark.parametrize(
    ("statements", "match"),
    [
        pytest.param(
            ['CREATE INDEX CONCURRENTLY ON "taskq".jobs (queue)'],
            "unnamed",
            id="unnamed-create",
        ),
        pytest.param(
            ['CREATE INDEX CONCURRENTLY IF NOT EXISTS ON "taskq".jobs (queue)'],
            "unnamed",
            id="unnamed-create-with-if-not-exists",
        ),
        pytest.param(
            ['CREATE INDEX CONCURRENTLY jobs_q_idx ON "taskq".jobs (queue)'],
            "IF NOT EXISTS",
            id="missing-if-not-exists",
        ),
        pytest.param(
            ['CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_q_idx ON ONLY "taskq".jobs (queue)'],
            "ONLY",
            id="on-only-rejected",
        ),
        pytest.param(
            ["CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_q_idx ON jobs (queue)"],
            "expected 'taskq'",
            id="unqualified-table-schema",
        ),
        pytest.param(
            ['CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_q_idx ON "other".jobs (queue)'],
            "expected 'taskq'",
            id="mismatched-table-schema",
        ),
        pytest.param(
            ['CREATE INDEX CONCURRENTLY IF NOT EXISTS "taskq".jobs_q_idx ON "taskq".jobs (queue)'],
            "schema-qualified the index name",
            id="schema-qualified-index-name",
        ),
        pytest.param(
            ['DROP INDEX CONCURRENTLY IF EXISTS "other".jobs_q_idx'],
            "expected 'taskq'",
            id="mismatched-drop-schema",
        ),
        pytest.param(
            ['DROP INDEX CONCURRENTLY "taskq".jobs_q_idx'],
            "IF EXISTS",
            id="drops-only-missing-if-exists",
        ),
        pytest.param(
            [
                'DROP INDEX CONCURRENTLY "taskq".jobs_q_idx',
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_q_idx ON "taskq".jobs (queue)',
            ],
            "IF EXISTS",
            id="legacy-pair-drop-missing-if-exists",
        ),
        pytest.param(
            [
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_a ON "taskq".jobs (queue)',
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_b ON "taskq".jobs (status)',
            ],
            "at most one",
            id="multiple-concurrent-creates",
        ),
        pytest.param(
            [
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_a ON "taskq".jobs (queue)',
                'CREATE TABLE "taskq".extra (id int)',
            ],
            "unrelated statements",
            id="mixed-unrelated-statement",
        ),
        pytest.param(
            [
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_a ON "taskq".jobs (queue)',
                'DROP INDEX CONCURRENTLY IF EXISTS "taskq".idx_a',
            ],
            "incompatible DROP INDEX CONCURRENTLY",
            id="drop-after-create",
        ),
        pytest.param(
            [
                'DROP INDEX CONCURRENTLY IF EXISTS "taskq".other_idx',
                'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_a ON "taskq".jobs (queue)',
            ],
            "incompatible DROP INDEX CONCURRENTLY",
            id="drop-different-index-with-create",
        ),
    ],
)
def test_validate_no_transaction_index_statements_rejects_unsafe_forms(
    statements: list[str], match: str
) -> None:
    with pytest.raises(ValueError, match=match) as exc_info:
        validate_no_transaction_index_statements(_nt_migration(), statements, schema="taskq")
    ctx = get_failure_context(exc_info.value)
    assert ctx is not None and ctx.is_guard_error is True


def test_migration_lock_timeout_error_rolled_back_wording() -> None:
    """rolled_back=False never falsely claims rollback and states re-run is self-healing."""
    m = _nt_migration()
    tx_err = migrate.MigrationLockTimeoutError(m, 5.0)
    assert tx_err.rolled_back is True
    assert "The migration rolled back and nothing was applied." in str(tx_err)

    nt_err = migrate.MigrationLockTimeoutError(m, 5.0, rolled_back=False)
    assert nt_err.rolled_back is False
    msg = str(nt_err)
    assert "The migration rolled back and nothing was applied." not in msg
    assert "WITHOUT a transaction" in msg
    assert "NOT roll back" in msg
    assert "self-healing" in msg


def test_new_migration_exceptions_are_exported_with_attributes() -> None:
    m = _nt_migration()
    assert "InvalidIndexAfterMigrationError" in migrate.__all__
    assert "HypertableConcurrentIndexError" in migrate.__all__

    inv_err = migrate.InvalidIndexAfterMigrationError(m, schema="taskq", index_name="jobs_idx")
    assert isinstance(inv_err, RuntimeError)
    assert inv_err.migration is m
    assert inv_err.schema == "taskq"
    assert inv_err.index_name == "jobs_idx"
    assert "jobs_idx" in str(inv_err)

    hyp_err = migrate.HypertableConcurrentIndexError(
        m,
        schema="taskq",
        table_name="jobs_archive",
        index_name="jobs_archive_idx",
        reason="timescaledb_hypertable",
    )
    assert isinstance(hyp_err, RuntimeError)
    assert hyp_err.migration is m
    assert hyp_err.schema == "taskq"
    assert hyp_err.table_name == "jobs_archive"
    assert hyp_err.index_name == "jobs_archive_idx"
    assert "-- taskq:hypertable-fallback=blocking" in str(hyp_err)


def test_render_apply_failure_lines_reports_concurrent_index_guard_message() -> None:
    d = migrate.ApplyFailureDiagnosis(
        headline=(
            "migration '90.00.00_01_post_bad.sql' contains CREATE INDEX CONCURRENTLY "
            "'jobs_idx' without IF NOT EXISTS"
        ),
        failed_filename="90.00.00_01_post_bad.sql",
        use_transaction=False,
        invalid_indexes=(),
        schema="taskq",
        guard_rejected=True,
    )
    lines = migrate.render_apply_failure_lines(d)
    joined = "\n".join(lines)
    assert "without IF NOT EXISTS" in joined
    assert "Nothing was executed" in joined
    assert "transaction-control statements" not in joined


@pytest.mark.parametrize("startup", [False, True], ids=["cli", "startup"])
@pytest.mark.parametrize(
    ("reason", "filename", "index_name"),
    [
        pytest.param(
            "timescaledb_hypertable",
            "90.30.00_01_pre_archive_create.sql",
            "jobs_archive_actor_idx",
            id="hypertable-create",
        ),
        pytest.param(
            "partitioned_table",
            "90.30.00_02_post_part_drop.sql",
            "part_events_id_idx",
            id="partitioned-drop",
        ),
    ],
)
async def test_diagnose_and_render_hypertable_concurrent_refusals(
    startup: bool,
    reason: str,
    filename: str,
    index_name: str,
) -> None:
    """Both create and drop HypertableConcurrentIndexError refusals diagnose
    as pre-execution guard rejections: nothing ran, directive remedy is named,
    and startup never prescribes a crash-looping restart."""
    m = Migration(
        version="90.30.00_01",
        phase="pre",
        description="hypertable_refusal",
        filename=filename,
        sql_template="-- taskq:no-transaction\nSELECT 1;",
        use_transaction=False,
    )
    exc = migrate.HypertableConcurrentIndexError(
        m,
        schema="taskq",
        table_name="jobs_archive",
        index_name=index_name,
        reason=reason,
    )

    d = await migrate.diagnose_apply_failure(object(), "taskq", exc)  # type: ignore[arg-type]  # Why: guard rejection skips connection reads.
    assert d.guard_rejected is True
    assert d.failed_filename == filename
    lines = migrate.render_apply_failure_lines(d, startup=startup)
    report = "\n".join(lines)
    assert "Nothing was executed" in report
    assert "-- taskq:hypertable-fallback=blocking" in lines[0]
    assert "-- taskq:hypertable-fallback=blocking" in lines[-1]
    assert "statements before the failure remain applied" not in report
    assert "restart is safe" not in report
    assert "self-heal on retry" not in report


@pytest.mark.parametrize("startup", [False, True], ids=["cli", "startup"])
@pytest.mark.parametrize(
    ("row", "expected_fragment"),
    [
        pytest.param(
            {
                "relkind": "r",
                "table_name": None,
                "table_schema": None,
                "indisvalid": None,
                "indisready": None,
                "indislive": None,
            },
            "non-index relation",
            id="preflight-non-index-relation",
        ),
        pytest.param(
            {
                "relkind": "i",
                "table_name": "other_tbl",
                "table_schema": "taskq",
                "indisvalid": True,
                "indisready": True,
                "indislive": True,
            },
            "different table",
            id="preflight-wrong-table-index",
        ),
    ],
)
async def test_diagnose_and_render_preflight_conflict_refusals(
    startup: bool,
    row: dict[str, object],
    expected_fragment: str,
) -> None:
    """Preflight non-index and wrong-table refusals diagnose as pre-execution
    guard rejections rather than partial no-transaction execution."""

    class _PreflightConn:
        async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
            return row

    m = _nt_migration()
    create = ConcurrentIndexCreate(
        index_name="jobs_q_idx",
        table_schema="taskq",
        table_name="jobs",
    )
    with pytest.raises(RuntimeError, match=expected_fragment) as exc_info:
        await preflight_concurrent_index_create(
            _PreflightConn(),  # type: ignore[arg-type]
            migration=m,
            schema="taskq",
            create=create,
            downgrade_reason=None,
            ddl_lock_timeout=5.0,
        )
    exc = exc_info.value
    attach_failure_context(exc, failed_migration=m)

    d = await migrate.diagnose_apply_failure(object(), "taskq", exc)  # type: ignore[arg-type]  # Why: guard rejection skips connection reads.
    assert d.guard_rejected is True
    lines = migrate.render_apply_failure_lines(d, startup=startup)
    report = "\n".join(lines)
    assert "Nothing was executed" in report
    assert expected_fragment in lines[0]
    assert "resolve the conflicting schema object" in lines[-1]
    assert "statements before the failure remain applied" not in report
    assert "restart is safe" not in report
    assert "drops/rebuilds the debris" not in report


async def test_diagnose_and_render_downgraded_transactional_fallback_rollback_states() -> None:
    """Downgraded transactional fallbacks report clean rollback when no prior
    preflight drop ran, and nuanced build-rollback + prior-debris-drop wording
    when an earlier preflight transaction already dropped INVALID debris."""
    m = _nt_migration()

    clean_rb = migrate.MigrationLockTimeoutError(m, 5.0, rolled_back=True)
    d_clean = await migrate.diagnose_apply_failure(object(), "taskq", clean_rb)  # type: ignore[arg-type]  # Why: transactional tag skips invalid-index scan.
    assert d_clean.ran_in_transaction is True
    assert d_clean.preflight_drop_committed is False
    clean_report = "\n".join(migrate.render_apply_failure_lines(d_clean))
    assert (
        "It ran in a transaction and rolled back: nothing from the migration was applied."
        in clean_report
    )
    assert "WITHOUT a transaction" not in clean_report

    partial_rb = migrate.MigrationLockTimeoutError(
        m, 5.0, rolled_back=True, prior_preflight_drop_committed=True
    )
    assert partial_rb.rolled_back is True
    assert partial_rb.prior_preflight_drop_committed is True
    assert "The migration rolled back and nothing was applied." not in str(partial_rb)
    assert "did NOT roll back" not in str(partial_rb)
    assert "downgraded transactional build rolled back" in str(partial_rb)
    assert "already dropped the pre-existing INVALID index debris" in str(partial_rb)

    d_partial = await migrate.diagnose_apply_failure(object(), "taskq", partial_rb)  # type: ignore[arg-type]  # Why: transactional tag skips invalid-index scan.
    assert d_partial.ran_in_transaction is True
    assert d_partial.preflight_drop_committed is True
    partial_report = "\n".join(migrate.render_apply_failure_lines(d_partial))
    assert "downgraded transactional build rolled back" in partial_report
    assert "already dropped the pre-existing INVALID index debris" in partial_report
    assert "nothing from the migration was applied" not in partial_report
    assert "WITHOUT a transaction" not in partial_report
