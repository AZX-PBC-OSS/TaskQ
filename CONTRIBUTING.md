# Contributing to TaskQ

Thank you for your interest in contributing to TaskQ! We appreciate your time and effort in making this library better for everyone.

## Development Setup

### Prerequisites

- Python 3.12 or higher (`.python-version` defaults local checkouts to Python `3.14`, which `uv` selects or downloads automatically)
- [uv](https://docs.astral.sh/uv/) - Fast Python package installer and resolver
- [mise](https://mise.jdx.dev/) *(optional)* - `mise.toml` pins `node` and `uv` to match CI; run `mise trust && mise install` after cloning to install the pinned versions
- [Docker](https://docs.docker.com/get-docker/) - Required for integration tests (uses testcontainers)

### Getting Started

1. **Clone the repository:**
   ```bash
   git clone https://github.com/AZX-PBC-OSS/TaskQ.git
   cd TaskQ
   ```

2. **Install dependencies:**

   This project uses `uv` for dependency management, and the Makefile is the supported entry point. Install the complete development environment (all optional extras plus the `dev`, `e2e` and `typeprobe` dependency groups) with:
   ```bash
   make install
   ```
   which runs `uv sync --locked --all-extras --group dev --group e2e --group typeprobe`. `--locked` is deliberate: it refuses to install anything `uv.lock` does not describe, and fails loudly telling you to run `uv lock` if `pyproject.toml` and the lockfile disagree. This creates a virtual environment with pytest, pyright, ty, ruff, testcontainers, hypothesis and every extra the full test suite needs.

## Running Tests

**IMPORTANT: Prefer the make targets, and never use a bare `uv run`.**

The Makefile routes every command through `uv run --no-sync` (`UVRUN` in the Makefile), the same discipline CI runs under. A bare `uv run` re-resolves the interpreter and implicitly re-syncs on every invocation — and when it decides the venv is on the wrong interpreter it *removes* that venv and rebuilds it from the default dependency set, silently dropping every extra and non-default group. Something as innocent as `make lint` on a bare `uv run` can wipe the environment. CI runs the same discipline (every project job uses `uv run --no-sync`), so a local run that bypasses it can pass while CI fails.

- `make install`: build the full environment (`uv sync --locked --all-extras --group dev --group e2e --group typeprobe`).
- `make test` — all tests, parallel (integration tests require Docker).
- `make test-fast` — non-integration tests only, parallel (no Docker needed).
- `make lint` — `ruff check .` plus `ruff format --check .`
- `make type-check` — `pyright src/taskq tests`
- `make dead-code` — `vulture` against `[tool.vulture]` in `pyproject.toml`

Every command target above takes an `env` prerequisite that verifies the environment matches before running. If you call `uv` directly, use `uv run --no-sync <command>` — and change the environment only via `make install` (or the same `uv sync --locked ...` arguments), never an unlocked `uv sync`.

The unit tier also drives the Admin UI's shipped JavaScript under Node (the `tests/web_admin/` runtime suites). On a developer machine without Node on `PATH` those tests skip; CI fails if Node is missing. With Node, they need the JS harness: run `npm ci` in the repository root once per checkout. A git worktree needs its own run, because `node_modules` is untracked and not shared with the main checkout, and CI installs the harness the same way before its test lanes. With Node but without the harness, the jsdom-dependent runtime tests fail rather than skip: the workflows page helper fails with a message naming `npm ci`, the strict CSP runtime suite surfaces Node's `Cannot find module 'jsdom'` through the child's stderr, and some other Node harnesses need no npm packages.

#### The `tors` dependency and the local `tors` checkout

`tors` (declared in `pyproject.toml`, currently `tors>=0.28.0`) is a core
dependency, like `dotenvmodel`: it is published by the same org (AZX PBC) as
TaskQ. It accelerates the escape-parity NUL scan that guards
`MAX_RESULT_BYTES` and provides the
Rust redaction primitives behind exception-text scrubbing
(`tests/test_json_deserialization.py` pins the scan against an independent
oracle). `make install` covers it: the requirement resolves `tors` from
PyPI or your configured index. To test against the tors source tree
instead of a released wheel, install it into the project venv from the
local checkout path (do NOT add a path dependency to `pyproject.toml` —
the requirement must keep referencing the published package):

```bash
uv pip install --python .venv/bin/python ../tors   # or wherever your tors checkout lives
```

Ownership split: `tors` owns its own Rust benchmarks and its complexity/scaling
suite (`tors/benches/`, `test_scaling_pins.py`, `test_gil_release.py`); TaskQ
owns behavioral and correctness parity — that the masks actually redact, that
clean text survives verbatim, and that TaskQ's rule selection is right. That
selection includes `cookie_headers` for `Cookie:`/`Set-Cookie:` values. The
`=`-delimited `aws_secret_access_key` query/conninfo forms are native rules;
TaskQ's remaining `Rule.kv` covers the colon, JSON, repr, and escaped-JSON
forms, matching the name as a whole segment with camelCase and separator
equivalence so `awsSecretAccessKey`, `aws-secret-access-key`, and
`aws.secret.access.key` mask while `aws_secret_access_key_id` rides. The
canonical chain runs `uri_userinfo` before
`pg_detail_lines`, with no TaskQ userinfo pre-pass. Do not re-add timing-ratio
tests or scaling microbenchmarks here for `tors` internals; express the
TaskQ-side contract behaviorally.

### Test Commands

```bash
# Run all tests (integration tests require Docker)
make test

# Run unit tests only (skip integration tests that need Docker)
make test-fast

# Run a specific test file
uv run --no-sync pytest tests/test_actor.py

# Run a specific test class
uv run --no-sync pytest tests/test_actor.py::TestActorRef

# Run a specific test function
uv run --no-sync pytest tests/test_batch.py::test_wait_for_batch

# Run tests in parallel beyond make's default
uv run --no-sync pytest -n auto

# Run with verbose output
uv run --no-sync pytest -v

# Run with coverage report
uv run --no-sync pytest --cov=taskq --cov-report=html

# Run tests matching a pattern
uv run --no-sync pytest -k "test_enqueue"

# Run tests with output from print statements
uv run --no-sync pytest -s
```

### Integration Tests

Integration tests are marked with `integration` and require Docker because they use [testcontainers](https://testcontainers.com/) to spin up real PostgreSQL and Redis instances. These tests verify behavior against actual database backends.

```bash
# Run only integration tests
uv run --no-sync pytest -m "integration"

# Skip integration tests (no Docker required) — same selection as make test-fast
uv run --no-sync pytest -m "not integration"
```

If you don't have Docker available, use `make test-fast` (or `uv run --no-sync pytest -m "not integration"`) to run the unit test suite.

### Tests Must Not Leave the Machine

Every lane is hermetic. The `integration`, `redis` and `e2e` tiers talk to testcontainers on this host; the unit tier talks to nothing. No test is allowed to call a live third-party service, and an autouse guard in the root `conftest.py` enforces it: a connection to a globally routable address fails the test with `OutboundNetworkBlockedError`. Anything not globally routable stays open, so loopback, Docker bridge and compose addresses, private LAN ranges and unix sockets (including `/var/run/docker.sock`) all keep working.

Two rules follow from it:

- **Point test fakes at unroutable names.** Use an RFC 2606 `.invalid` host (`https://idp.test.invalid`), never `example.com` or a real vendor domain. A fake on a routable domain turns a mock miss into a silent pass, because a real server answers and its response gets asserted against.
- **Do not re-mark a test to dodge the guard.** There is no lane here that is permitted to leave the machine, so a marker cannot make the call legitimate. If you believe a call genuinely must go out, add an explicit allowance in `conftest.py` with the reason written down.

#### The worked example: httpx and httpx2

`taskq-py[oidc]` ships **httpx2** as its HTTP client — nothing under `src/taskq` imports `httpx` — and the dev group keeps `httpx` installed too, so the test environment has both stacks. They cannot see each other's mocks:

- `src/taskq/web/admin/auth/oidc.py` does `import httpx2 as httpx` for the discovery and JWKS fetches.
- authlib's `AsyncOAuth2Client` (pinned `>=1.9.5,<2`; it has preferred `httpx2` whenever it is importable since 1.8.0) performs the token exchange.
- `respx` patches `httpcore` only. Out of the box it has no idea `httpx2` exists.

So a bare `respx.mock()` intercepts at most half of the OIDC flow, and the rest escapes the mock entirely — with no error from respx itself. This is not hypothetical. In a sibling repo the same shape (authlib 1.8 preferring `httpx2` whenever it is importable, so its OAuth client silently moved off the stack respx patched) sent unit-lane traffic to the real Microsoft Entra endpoint for months while the suite stayed green, because the fake issuer was a routable Microsoft domain and the live error response happened to satisfy the assertion.

The old workaround — a fixture in `tests/test_sso_oidc.py` monkeypatching `httpx2.AsyncClient` to `httpx.AsyncClient` — is retired: it made the mocks apply while exercising a client class production never constructs, hiding any httpx2-only difference in timeouts, redirects, TLS verification, proxies or exception types. `tests/http_mock.py` replaces it with `MultiCoreMocker`, a respx `Mocker` subclass whose targets cover every installed httpcore stack (`httpcore` and `httpcore2`), so ONE router with ONE route table mocks both stacks at once — the OIDC callback needs both mocked inside a single test. Route every HTTP mock through its `mock_http()` context manager, and assert which stack issued each request with `stacks_for(url)`:

```python
from tests.http_mock import mock_http, stacks_for

with mock_http() as router:
    router.get(url).mock(return_value=httpx.Response(200))
    ...
    assert stacks_for(url) == {"httpx2"}
```

Two things guard the runtime path now: the socket guard above blocks any call that slips past a mock, and `tests/test_http_mock.py` proves the interception itself — a real request on every installed stack must reach the route table. Direct `respx.mock()` prevention belongs to the native Ruff `TID251` banned-api rule, not a source-scanning test.

### Property-Based Tests

TaskQ uses [Hypothesis](https://hypothesis.readthedocs.io/) for property-based testing. These tests generate randomized inputs to find edge cases that hand-written tests might miss. Property-based tests live alongside the standard test suite and run as part of `make test` (or `make test-fast` for the unit tier).

When adding new functionality, consider writing property-based tests for invariants that should hold across a range of inputs (e.g., serialization round-trips, rate limiter correctness under concurrent access).

### Understanding Test Output

The project is configured with the following pytest settings (in `pyproject.toml`):
- Coverage is automatically collected for the `taskq` package
- HTML coverage reports are generated in `htmlcov/`
- Coverage does not fail local test runs; the 90% threshold is enforced as a separate CI job
- Coverage reports exclude test files and implementation details

## Code Quality

### Type Checking

The project uses `pyright` for type checking:

```bash
# Run type checking (same as CI)
make type-check

# Or directly
uv run --no-sync pyright src/taskq tests

# Type check specific file
uv run --no-sync pyright src/taskq/actor.py
```

### Linting and Formatting

The project uses `ruff` for both linting and formatting:

```bash
# Check for lint and formatting issues (same as CI)
make lint

# Auto-fix linting issues
make format

# Or directly
uv run --no-sync ruff check .
uv run --no-sync ruff check --fix .
uv run --no-sync ruff format .
uv run --no-sync ruff format --check .
```

The Admin UI's first-party JavaScript under `src/taskq/web/static` is linted by `oxlint`, pinned in `package.json`'s `devDependencies` and configured in `.oxlintrc.json` (which ignores vendored `*.min.js` bundles). `make lint-js` runs the same command CI runs (`npm ci` then `npm run lint:js`), so any new first-party Admin JS file in `src/taskq/web/static` is checked automatically.

### Running All Quality Checks

Before submitting a PR, run all quality checks:

```bash
make test          # tests with the parallel runner
make type-check    # pyright src/taskq tests
make lint          # ruff check . + ruff format --check .
make lint-js       # oxlint over the first-party Admin UI JavaScript
make dead-code     # vulture dead-code gate
```

## Making Changes

### Workflow

1. **Create a feature branch:**
   ```bash
   git checkout -b feat/your-feature-name
   ```

   Or for bug fixes:
   ```bash
   git checkout -b fix/bug-description
   ```

2. **Make your changes:**
   - Write clear, readable code
   - Follow existing code patterns and conventions
   - Add type hints to all functions and methods
   - Keep functions focused and modular

3. **Write tests:**
   - Add tests for all new functionality
   - Update existing tests if modifying behavior
   - Ensure tests are clear and well-documented
   - Test edge cases and error conditions
   - Run tests with `make test-fast` (or `make test` with Docker available)

4. **Update documentation:**
   - Update README.md if adding new features
   - Add docstrings to new functions and classes
   - Update type hints and examples

5. **Verify your changes:**
   ```bash
   make test        # all tests (Docker for the integration tier)
   make test-fast   # non-integration tests only
   make type-check  # pyright src/taskq tests
   make lint        # ruff check . + ruff format --check .
   make lint-js     # oxlint over the first-party Admin UI JavaScript
   make dead-code   # vulture dead-code gate
   ```

## Authoring Database Migrations

TaskQ's schema evolves through SQL migration files bundled with the package and applied by the runner in `src/taskq/migrate.py`. This section is for TaskQ developers adding or changing those files. End users never author migrations — they only apply them — so operator-facing guidance (upgrading, failure recovery) lives in [docs/guides/upgrading.md](docs/guides/upgrading.md) and is out of scope here.

### File Naming and Discovery

Migration files live in `src/taskq/migrations/` and follow one naming convention:

```
{ver}_{nn}_{pre|post}_{description}.sql     # e.g. 01.00.03_01_pre_idempotency_scope.sql
```

- `{ver}` is three two-digit groups joined by dots (`01.00.03`), `{nn}` is a two-digit sequence, and `{description}` is lowercase `[a-z0-9_]+`. A filename that does not match this pattern fails discovery with a `ValueError`.
- `discover()` finds every `*.sql` file in the package automatically — there is no registry or index to update — and returns them sorted by version, with `pre` before `post` at the same version. The zero-padding is what makes the lexicographic sort chronological, so keep the two-digit groups.
- Migration versions are numbered independently of the package version: releases v0.1.0–v0.2.2 all shipped the same two migrations (`01.00.00_01` and `01.00.01_01`). Pick the next free `{ver}_{nn}`; do not try to mirror the package's semver.

### The Default Transaction Wrapper

By default each migration file runs inside its own transaction, so a failure rolls the whole file back. Keep migrations transactional unless Postgres makes that impossible.

### Non-Transactional Migrations (`-- taskq:no-transaction`)

Postgres forbids some statements inside a transaction block — `CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY`, several `ALTER TYPE`/`VACUUM` forms. A migration that needs one of these opts out of the wrapper with a header directive:

```sql
-- taskq:no-transaction
```

The usual motivation is lock duration: a plain `CREATE INDEX` holds a `SHARE` lock that blocks writers for the whole build, which is not acceptable on hot tables such as `jobs` or `job_events`. The `CONCURRENTLY` forms avoid that lock but must run outside a transaction.

Directive parsing rules (implemented by `_parse_header_directives` in `src/taskq/migrate.py`):

- **Supported directives:** `-- taskq:no-transaction` (runs outside a wrapping transaction) and `-- taskq:hypertable-fallback=blocking` (explicitly allows concurrent index DDL targeting a TimescaleDB hypertable or native partitioned table to downgrade to a lock-bounded transactional plain `CREATE/DROP INDEX` while preserving true `CONCURRENTLY` on vanilla regular tables; for a multi-statement `DROP INDEX CONCURRENTLY` file that mixes hypertable or partitioned-table indexes with regular-table drops, opting in downgrades the **whole file** to one lock-bounded transactional plain `DROP INDEX` block so all drops succeed or roll back atomically).
- **Leading comment block only.** Only blank lines and `--` line comments before the first SQL token are scanned; a directive later in the file is ignored, so a stray mention cannot silently flip a migration's semantics.
- **`--` line comments only.** A `/* ... */` block comment is not scanned even at the top of the file: a leading `/* taskq:no-transaction */` is ignored by design of the scanner, which stops at the first non-`--` line — the migration runs transactional and no unrecognized-directive warning fires. Write directives as `--` lines.
- **Prefix match.** A trailing note after the token is fine and encouraged: `-- taskq:no-transaction — CIC cannot run inside a transaction`.
- **Case-insensitive**, like SQL itself.
- **Token-bounded.** A `\b` word boundary stops prefix drift, so `-- taskq:no-transactional` does NOT opt out.
- **Typos surface.** A `taskq:` header line that doesn't match a recognized directive (a typo, an unknown `hypertable-fallback=...` value, or a lookalike such as `no-transactional`) logs a `migration-directive-unrecognized` warning naming the file instead of failing silently.
- Files are decoded as `utf-8-sig`, so a BOM from a Windows editor cannot silently disable the directive.

A non-transactional file is executed statement by statement (a multi-statement string would run as one implicit transaction and defeat the opt-out). Key rules and runner-enforced protections:

1. **The migration must be idempotent and re-runnable.** Nothing rolls back on autocommit statements: a mid-file failure leaves earlier statements in place, the ledger records the migration only after every statement succeeds, and the migration is re-executed on the next `migrate up`. Write every statement to tolerate being re-run (`IF NOT EXISTS`, `IF EXISTS`, guarded inserts, ...).
2. **Write single-statement `CREATE INDEX CONCURRENTLY IF NOT EXISTS` migrations.** The runner owns `INVALID`-index recovery and post-flight validation: before building, it inspects `pg_class`/`pg_index`, preserves any already-valid index on the target table untouched for single-statement `CREATE INDEX CONCURRENTLY IF NOT EXISTS` migrations, drops any `INVALID` debris on that table first (`migration-dropping-invalid-index`), and afterwards verifies `indisvalid AND indisready AND indislive` atomically in the same transaction that writes `schema_migrations`:

   ```sql
   -- taskq:no-transaction
   CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_foo_idx
       ON "{schema}".jobs (foo);
   ```

   If the target table may be a TimescaleDB hypertable or native partitioned table (which reject `CONCURRENTLY`), opt into the lock-bounded transactional fallback explicitly with `-- taskq:hypertable-fallback=blocking` in the leading comment block; without it, the runner refuses before executing any DDL (`HypertableConcurrentIndexError`).

Pre-execution guards reject unsafe non-transactional files before any statement executes:

- **Transaction-control statements:** `BEGIN`, `COMMIT`, `ROLLBACK` (plus Postgres synonyms `END`, `ABORT`, `START`), `SAVEPOINT`, `RELEASE`, and `SET LOCAL` / `SET TRANSACTION`. The transaction-control group would silently re-open a transaction — defeating `CONCURRENTLY` and poisoning the connection on failure — while `SET LOCAL`/`SET TRANSACTION` are silent no-ops outside a transaction. Plain `SET` / `SET SESSION` and `CHECKPOINT` remain allowed.
- **Concurrent index grammar guards:** every `CREATE [UNIQUE] INDEX CONCURRENTLY` must carry an explicit index name, include `IF NOT EXISTS`, omit `ON ONLY`, target `"{schema}"`, and appear at most once per file with no unrelated statements alongside it. A preceding legacy `DROP INDEX CONCURRENTLY IF EXISTS` of the exact same index remains accepted when the target index is absent or `INVALID`, and **fails closed before any DDL runs** if a valid index with that name already exists on the target table (use single-statement `CREATE INDEX CONCURRENTLY IF NOT EXISTS` to preserve pre-built valid indexes, or separate migrations / a new index name to replace an index definition). Every `DROP INDEX CONCURRENTLY` statement must include `IF EXISTS` and qualify every target index with `"{schema}"`.

### The `{schema}` Placeholder

Always qualify objects with the literal `"{schema}"` token — the runner substitutes the configured schema name at apply time (after validating it as an identifier), which is what lets multiple TaskQ instances share one Postgres cluster. Never hardcode a schema name. Substitution uses `str.format`, so a literal curly brace in the SQL is written doubled (`{{` / `}}`).

### Pre and Post Phases for Rolling Deploys

Destructive changes are split across a deploy boundary:

- **`pre`** adds structures that BOTH old and new code tolerate (e.g. a new index alongside the old one). Safe to apply before or during the code rollout.
- **`post`** removes the old structures after every worker in the fleet has been upgraded.

The runner enforces the ordering: a post-phase migration is refused until its same-version pre-phase counterpart is applied (or applies earlier in the same run). See `01.00.03_01_pre_idempotency_scope.sql` for the canonical example, including the "PHASE OBLIGATIONS" header that spells out the deployment sequence.

### Never Edit a Released Migration

The ledger (`{schema}.schema_migrations`) records each applied migration under its `{ver}_{nn}:{phase}` key together with a SHA-256 checksum of the rendered SQL. Editing a file after it shipped makes the checksum drift, and the runner logs a `migration-checksum-drift` warning on every subsequent apply. Treat released migrations as frozen — releases v0.1.0 through v0.2.2 shipped only `01.00.00_01` and `01.00.01_01`, and those files have not changed since. Fix forward with a new migration instead.

`tests/data/released_migrations.sha256` pins the bytes of every shipped migration file and `tests/test_migrations_released_frozen.py` fails when one changes. When a release ships new migration files, append their `sha256sum` lines (run from `src/taskq/migrations`) to the manifest; never edit an existing line.

### File Header Convention

Every migration file opens with a `--` header comment block, modeled on the existing files:

1. One short paragraph stating what the migration does and why.
2. The forward-only reminder: "Forward-only; there is no down migration. To revert, restore from backup."
3. The substitution note: 'The literal "{schema}" token is substituted at apply time by the migration runner.'

Migrations with operational impact add named ops-note sections under banner comments — see the `-- ── Maintenance-window caveat ... ──` block in `01.00.02_01_pre_job_events_outbox.sql`. State the lock impact plainly: which lock the statement takes, on which table, how long it can be held (build time is proportional to row count), what it blocks (readers/writers, hot paths), and what operators of large deployments should do instead (e.g. build the index manually with `CONCURRENTLY` during a maintenance window). Phase-coupled migrations additionally document the deployment sequence and the failure modes of applying out of order (see "PHASE OBLIGATIONS" in `01.00.03_01_pre_idempotency_scope.sql`).

### What CI Proves for You

- **tests/test_migrations.py** applies the full bundled set to a real PostgreSQL and pins that a second `apply_pending` is a no-op.
- **tests/test_migrations_populated.py** applies every bundled migration one step at a time onto seeded data. New migrations join this harness automatically — unknown keys get the generic per-step invariants — and its seeder intersects live columns from `information_schema`, so a future NOT NULL-without-default column fails there as the alarm. Review `_MIGRATION_SPECIFIC_CHECKS` when adding a migration whose populated-DB effect deserves a sharper assertion.
- **`test_bundled_migrations_are_transactional_except_the_allowlist`** (tests/test_migrations_unit.py) pins the shipped history's exact no-transaction set, allows new `CREATE/DROP INDEX CONCURRENTLY` files that pass the concurrent-index validator without editing the allowlist, and requires an explicit allowlist entry (with the reason the transactional form cannot serve) for any other non-transactional migration (`VACUUM`, `ALTER TYPE`, etc.); retrofitting the directive onto an existing shipped file reds the pin.
- **Directive-parsing, transaction-control-guard, and statement-splitter unit tests** (tests/test_migrations_unit.py) pin every rule quoted above.
- **`test_discover_directive_parsing_applies_end_to_end`** (tests/test_migrate_no_transaction.py) exercises the real `discover()` parse against a real database, directive-with-trailing-note included.
- **`test_migrate_up_cli_reports_failed_no_transaction_migration`** (tests/test_migrate_no_transaction.py) proves the `migrate up` failure report end to end: what failed, what state it left the schema in, and the one action to take.
- **`test_single_statement_concurrent_index_recovers_staged_invalid_index` and `test_interrupted_concurrent_build_remedy_drop_and_rebuild`** (tests/test_migrate_no_transaction.py) stage a real interrupted `CREATE INDEX CONCURRENTLY` and prove the runner replaces the `INVALID` index with a valid one automatically.

### Local Loop

```bash
uv run --no-sync pytest tests/test_migrations.py tests/test_migrations_populated.py tests/test_migrations_unit.py tests/test_migrate_no_transaction.py -q
```

The integration files need Docker, like the rest of the integration suite.

### Non-Goals

- **No downgrade machinery.** There is no `down` operation and none is planned; reverting means restoring from a database backup.
- **No auto-retry in the runner.** Re-running `migrate up` (or restarting the worker) IS the heal — migrations are idempotent by contract, so a failed apply is fixed forward, not retried by the framework.
- **No `migrate status` schema repair.** `migrate status` is read-only: it lists applied and pending migrations, checksum drifts, and any `INVALID` indexes in the schema, and deliberately does not repair schema state.
- **End users never author migrations.** This section covers the bundled files only; there is no user-defined migration hook.

## Release Maintenance

Automated release PRs are managed by `release-please` (configured in `release-please-config.json` and `.github/workflows/release-please.yml`). On each release bump it updates:

- `pyproject.toml`
- `src/taskq/__init__.py`
- `uv.lock`
- `.release-please-manifest.json`
- `CHANGELOG.md`

The `uv.lock` entry under `extra-files` uses the TOML JSONPath selector `$.package[?(@.name.value=='taskq-py')].version`. Release-please's `GenericToml` updater wraps TOML scalar values, so a filter on `@.name` matches nothing and silently leaves `uv.lock` unchanged (causing `uv sync --locked` and `uv lock --check` to fail in CI).

When upgrading `release-please-action` or changing the `uv.lock` selector, run the real release-please updater against `uv.lock`, confirm that only the editable root `taskq-py` version line changes, and run `uv lock --check`.

## Pull Request Process

### Before Submitting

1. **Ensure all tests pass:**
   ```bash
   make test
   ```

2. **Ensure type checking passes:**
   ```bash
   make type-check
   ```

3. **Ensure code is properly formatted:**
   ```bash
   make format
   ```

4. **Verify coverage hasn't decreased:**
   ```bash
   uv run --no-sync pytest -n 4 --cov=taskq --cov-report=term-missing --cov-report=html --cov-fail-under=90
   ```

   Coverage should remain at or above 90%. CI enforces this via a dedicated `coverage` job; local test runs do not fail on coverage.

### Submitting Your PR

1. **Push your branch:**
   ```bash
   git push origin feat/your-feature-name
   ```

2. **Create a pull request on GitHub**

3. **In your PR description:**
   - Clearly describe what changes you made
   - Explain why the changes are needed
   - Reference any related issues
   - Include examples of new functionality (if applicable)
   - List any breaking changes

### PR Description Template

```markdown
## Summary
Brief description of what this PR does

## Changes
- Change 1
- Change 2
- Change 3

## Testing
Describe how you tested these changes

## Related Issues
Fixes <issue number>
```

## Code Review

### What to Expect

- All changes must pass automated tests and type checking
- Code reviewers will check for:
  - Implementation correctness
  - Code clarity and maintainability
  - Adequate test coverage
  - Documentation completeness
  - Adherence to project conventions

- You may be asked to make revisions
- Reviews are constructive - they help improve code quality

### Addressing Feedback

When reviewers request changes:

1. Make the requested changes in your branch
2. Run tests again: `make test-fast` (or `make test` with Docker available)
3. Push the updates: `git push origin feat/your-feature-name`
4. Respond to reviewer comments

## Development Tips

### Virtual Environment

The `uv run --no-sync` command (which every make target uses) executes in the project's virtual environment without touching it. You don't need to manually activate it.

If you prefer to activate the environment manually:
```bash
# uv creates a .venv directory
source .venv/bin/activate  # Linux/macOS
# or
.venv\Scripts\activate  # Windows
```

However, we recommend the make targets (or `uv run --no-sync`) for consistency.

### Debugging Tests

To debug a specific test with pdb:

```bash
# Add breakpoint() in your test or code
# Then run with -s to see output
uv run --no-sync pytest -s tests/test_actor.py::test_specific_function
```

### Coverage Reports

After running tests with coverage, view the HTML report:

```bash
uv run --no-sync pytest --cov=taskq --cov-report=html
# Open htmlcov/index.html in your browser
```

## Code Style Guidelines

### General Principles

- Write clear, self-documenting code
- Use meaningful variable and function names
- Keep functions short and focused (ideally under 50 lines)
- Avoid deep nesting (max 3-4 levels)
- Comments should explain "why", not "what"

### Type Hints

Always use type hints:

```python
# Good
def process_value(value: str, default: int = 0) -> int:
    return int(value) if value else default


# Bad
def process_value(value, default=0):
    return int(value) if value else default
```

### Docstrings

Use clear docstrings for public APIs:

```python
def enqueue(self, actor: ActorRef[...], *args: P.args, **kwargs: P.kwargs) -> JobHandle:
    """Enqueue a job for the given actor.

    Args:
        actor: The actor reference to invoke.
        *args: Positional arguments to pass to the actor.
        **kwargs: Keyword arguments to pass to the actor.

    Returns:
        A handle that can be awaited to retrieve the job result.

    Raises:
        QueueFullError: If the queue's max pending limit has been reached.
    """
```

### Error Messages

Write helpful error messages:

```python
# Good
raise ValueError(f"Invalid queue '{queue}'. Configured queues: {', '.join(sorted(self._queues))}")

# Bad
raise ValueError("Invalid queue")
```

## Getting Help

- **Questions?** Open a [GitHub Discussion](https://github.com/AZX-PBC-OSS/TaskQ/discussions)
- **Bug Reports?** Open an [Issue](https://github.com/AZX-PBC-OSS/TaskQ/issues)
- **Feature Requests?** Open an [Issue](https://github.com/AZX-PBC-OSS/TaskQ/issues) with the `enhancement` label

## License

By contributing, you agree that your contributions will be licensed under the MIT License.

## Thank You!

Your contributions help make TaskQ better for everyone. We appreciate your time and effort!
