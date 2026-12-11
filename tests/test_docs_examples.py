"""Executable documentation: run every published ```python fence against the real package.

Executing the fences against the real package catches API drift before the
published examples mislead adopters.

The extraction lives in :mod:`tests._docs_examples` (the one-off inventory
script, ``scripts/docs_example_inventory.py``, mirrors it). Each
```python fence is executed in its own subprocess — fresh interpreter, fresh
event loop, process-global registries never leak between examples — with:

- a **private Postgres schema** per example (``DROP SCHEMA IF EXISTS`` before
  and after), against the shared testcontainers-backed PG 18;
- the shared Redis container (examples run sequentially: the module's
  ``integration`` marker pins it to one xdist worker);
- an empty ``DOTENV_DIR`` and explicit environment loading, so a developer's
  ``.env`` or load-control settings cannot silently satisfy, poison, or
  disconnect an example from the harness configuration;
- only the harness's own ``TASKQ_*`` configuration. Ambient ``TASKQ_*``
  variables (split DSNs, the pooler flag, auth gates, credentials) are
  stripped, so a fence that resolves settings via ``TaskQSettings.load()``
  sees the harness's DSN and schema, never a developer's exported deployment;
- a hard :data:`EXAMPLE_TIMEOUT_S` wall-clock kill. An example that cannot
  finish in 45 s is broken documentation, not a slow machine.

Fence info-string convention (see :mod:`tests._docs_examples`): a bare
```python fence is executed; ``python no-exec <reason>`` marks fragments —
continuations of an earlier fence's scope, excerpts, placeholder connection
strings, and interactive/long-running snippets — deliberately, visibly in
the docs themselves. Any other tag is a collection error.

The example tier is opt-in because it needs Docker for the PG/Redis
containers: run it with ``TASKQ_DOCS_EXAMPLES=1``
(``make test-docs-examples``). The default suite skips the whole module, so
there is no collision with the fast tier. The corpus and env-hermeticity
tests need no containers but ride the same opt-in tier.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import random
import sys
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from tests._docs_examples import (
    REPO_ROOT,
    DocsExample,
    iter_examples,
    public_markdown_files,
    render_script,
)

#: Env var that opts into the docs-example tier. Unset → the module skips at
#: collection (one visible skip, never silent) and the fast tier is untouched.
DOCS_EXAMPLES_ENV = "TASKQ_DOCS_EXAMPLES"

#: Hard wall-clock kill per example. Generous: an example that legitimately
#: needs longer is long-running by design and must be tagged ``no-exec``.
EXAMPLE_TIMEOUT_S = 45

if not os.environ.get(DOCS_EXAMPLES_ENV):
    pytest.skip(
        f"docs examples execute only with {DOCS_EXAMPLES_ENV}=1 "
        "(needs Docker for the PG/Redis containers)",
        allow_module_level=True,
    )

pytestmark = [pytest.mark.integration, pytest.mark.docs_examples]


def _example_schema(example: DocsExample) -> str:
    """Private schema name for one example, stable across runs of one source."""
    digest = hashlib.sha256(example.example_id.encode()).hexdigest()[:10]
    stem = Path(example.example_id.split(":")[0]).stem.replace("-", "_")
    return f"docs_{stem[:40]}_{digest}"


@pytest.fixture(scope="module")
def docs_pg_dsn(pg_dsn: str) -> str:
    """The module's per-test database DSN; every example gets its own schema in it.

    Consumed through ``pg_dsn`` (the per-module database, force-dropped at
    module teardown), never through the raw ``pg_container`` DSN - the
    suite-hygiene guard forbids that, and rightly: a bare container DSN
    would leave example schemas in the shared default database.
    """
    return pg_dsn


@pytest.fixture
async def example_schema(docs_pg_dsn: str, example: DocsExample) -> AsyncIterator[str]:
    """Drop the example's private schema before and after its run.

    Before: a rerun never sees the previous run's jobs. After: the shared
    test database does not accumulate one schema per example per run.
    """
    import asyncpg

    schema = _example_schema(example)
    conn = await asyncpg.connect(docs_pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        yield schema
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


async def _run_example(
    example: DocsExample, schema: str, pg_dsn: str, redis_url: str | None
) -> None:
    """Execute one fence in a subprocess; fail with its stderr on any exit."""
    try:
        script = render_script(example.code)
    except SyntaxError as exc:
        pytest.fail(
            f"{example.example_id}: example does not compile: {exc.msg} "
            f"(line {exc.lineno}); fix it or tag the fence 'python no-exec'"
        )
    with tempfile.TemporaryDirectory(prefix="docs-example-") as tmp:
        source = Path(tmp) / "example.py"
        source.write_text(script, encoding="utf-8")
        env = {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}
        env.update(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                # The adoption guides' fences import the repo's own examples
                # (examples/docshelf/*) — the adopter's checkout is the
                # environment the fence teaches from; the scenarios' worker
                # spawn carries the same discipline (the tests/conftest's
                # pythonpath: REPO_ROOT).
                "PYTHONPATH": str(REPO_ROOT),
                # Hermetic: no developer dotfiles, and the harness's own
                # TASKQ_* values stay readable under ambient load controls.
                "DOTENV_DIR": tmp,
                "DOTENV_READ_ENVIRON": "true",
            }
        )
        # Redis is optional (the readiness example also runs without it), so
        # only the harness's own URL is injected. Ambient TASKQ_* topology,
        # auth, and credential overrides are stripped above: a fence that
        # resolves its configuration through TaskQSettings.load() sees this
        # harness's DSN and schema, never a developer's exported deployment.
        if redis_url is not None:
            env["TASKQ_REDIS_URL"] = redis_url
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(source),
            cwd=tmp,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            _, stderr = await asyncio.wait_for(proc.communicate(), timeout=EXAMPLE_TIMEOUT_S)
        except TimeoutError:
            proc.kill()
            await proc.wait()
            pytest.fail(
                f"{example.example_id}: no exit within {EXAMPLE_TIMEOUT_S}s — an "
                "example must terminate; tag it 'python no-exec' if long-running"
            )
        if proc.returncode != 0:
            fence = f"{REPO_ROOT / example.path}:{example.open_line}"
            pytest.fail(
                f"{example.example_id} (fence at {fence}) failed with exit code "
                f"{proc.returncode}:\n{stderr.decode(errors='replace')[-3000:]}"
            )


#: Collected once at import; the two guards below pin the population sizes.
_EXECUTED_EXAMPLES: list[DocsExample] = [e for e in iter_examples() if e.executed]
_NO_EXEC_EXAMPLES: list[DocsExample] = [e for e in iter_examples() if not e.executed]
_REDIS_HEALTH_EXAMPLE = next(
    e
    for e in _EXECUTED_EXAMPLES
    if e.path == "docs/guides/jobs-clients.md" and "ping_redis(" in e.code
)


@pytest.mark.parametrize("example", _EXECUTED_EXAMPLES, ids=lambda e: e.example_id)
async def test_docs_example(
    example: DocsExample,
    docs_pg_dsn: str,
    redis_url: str,
    example_schema: str,
) -> None:
    """One ```python fence from the docs runs green against the real package."""
    await _run_example(example, example_schema, docs_pg_dsn, redis_url)


@pytest.mark.parametrize(
    "example", [_REDIS_HEALTH_EXAMPLE], ids=lambda e: f"{e.example_id}-without-redis"
)
async def test_redis_health_example_supports_postgres_only_configuration(
    example: DocsExample,
    docs_pg_dsn: str,
    example_schema: str,
) -> None:
    """The optional-Redis readiness example also runs when Redis is absent."""
    await _run_example(example, example_schema, docs_pg_dsn, redis_url=None)


async def test_subprocess_ignores_ambient_taskq_topology_and_auth_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fence's own ``TaskQSettings.load()`` sees only the harness's env.

    A developer with a real deployment exported (split DSNs, a pooler flag, a
    dev label, auth gates switched off) must not change what an example
    resolves: the injected DSN and schema win, and the auth posture keeps its
    fail-closed defaults.
    """
    harness_dsn = "postgresql://harness@localhost:5432/docs_examples"
    schema = "docs_harness_environment"
    ambient = {
        "DOTENV_READ_ENVIRON": "false",
        "TASKQ_PG_DSN": "postgresql://ambient@ambient-host:5432/ambient",
        "TASKQ_PG_DSN_DIRECT": "postgresql://ambient@ambient-host:5432/ambient",
        "TASKQ_PG_DSN_POOLED": "postgresql://ambient@ambient-host:5432/ambient",
        "TASKQ_PG_IS_POOLED": "true",
        "TASKQ_REDIS_URL": "redis://ambient-host:6379/15",
        "TASKQ_ENVIRONMENT": "dev",
        "TASKQ_ADMIN_UI_REQUIRE_AUTH": "false",
        "TASKQ_PROGRESS_REQUIRE_AUTH": "false",
        "TASKQ_HEALTH_REQUIRE_TOKEN": "false",
    }
    for name, value in ambient.items():
        monkeypatch.setenv(name, value)

    example = DocsExample(
        example_id="virtual/ambient-env.md:1",
        path="virtual/ambient-env.md",
        open_line=1,
        close_line=12,
        info="python",
        code=(
            "from taskq.settings import TaskQSettings\n"
            "\n"
            "settings = TaskQSettings.load()\n"
            f"assert str(settings.resolved_pg_dsn_direct) == {harness_dsn!r}\n"
            f"assert str(settings.resolved_pg_dsn_pooled) == {harness_dsn!r}\n"
            f"assert settings.schema_name == {schema!r}\n"
            "assert settings.pg_is_pooled is False\n"
            "assert settings.redis_url is None\n"
            "assert settings.is_dev_environment is False\n"
            "assert settings.admin_ui_require_auth is True\n"
            "assert settings.progress_require_auth is True\n"
            "assert settings.health_require_token is True\n"
        ),
    )

    await _run_example(example, schema, harness_dsn, redis_url=None)


def test_retry_spread_example_varies_delay_across_workers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Independent workers must not replay one jitter sequence.

    A fixed seed in this copy-pasteable classifier makes every worker apply
    the same multipliers to the same server hints, synchronizing the retry
    cohort the example is meant to spread.
    """
    example = next(
        item
        for item in _EXECUTED_EXAMPLES
        if item.path == "docs/guides/retries.md" and "def spread_rate_limit_hint" in item.code
    )
    random_class = random.Random
    fresh_seeds = iter(range(2))

    def fresh_process_random(
        seed: int | float | str | bytes | bytearray | None = None,
    ) -> random.Random:
        return random_class(next(fresh_seeds) if seed is None else seed)

    monkeypatch.setattr(random, "Random", fresh_process_random)

    spreads: list[object] = []
    for _ in range(2):
        namespace: dict[str, object] = {}
        exec(example.code, namespace)  # noqa: S102  # trusted repo example; the harness runs it too
        assert "spread" in namespace, (
            "retries.md spread example no longer binds 'spread'; "
            "update this test's subject to the example's new binding"
        )
        spreads.append(namespace["spread"])

    assert spreads[0] != spreads[1]


def test_public_markdown_corpus_skips_scratch_directories(tmp_path: Path) -> None:
    """Only published markdown joins the corpus, in path order.

    The gitignored ``docs/superpowers/`` scratch tree is local workflow
    state: including it would collect, anchor-sweep, and surface-scan pages
    that never ship. A page merely *named* for it still publishes.
    """
    docs_root = tmp_path / "docs"
    (docs_root / "guides").mkdir(parents=True)
    (docs_root / "superpowers" / "plans").mkdir(parents=True)
    (docs_root / "index.md").write_text("# Index\n", encoding="utf-8")
    (docs_root / "guides" / "ops.md").write_text("# Ops\n", encoding="utf-8")
    (docs_root / "guides" / "superpowers.md").write_text("# Published\n", encoding="utf-8")
    (docs_root / "superpowers" / "scratch.md").write_text("# Scratch\n", encoding="utf-8")
    (docs_root / "superpowers" / "plans" / "draft.md").write_text("# Draft\n", encoding="utf-8")

    found = public_markdown_files(docs_root)

    assert [path.relative_to(docs_root).as_posix() for path in found] == [
        "guides/ops.md",
        "guides/superpowers.md",
        "index.md",
    ]


def test_no_exec_tag_is_deliberate() -> None:
    """The no-exec population is explicit and bounded, never a silent skip.

    Guards the convention itself: if a future refactor marks every fence
    ``no-exec`` (or the extractor stops seeing fences), this fails instead of
    the suite quietly rotting back to the 0/N the review found.
    """
    assert _NO_EXEC_EXAMPLES, "no no-exec fences: the convention is not in use"
    assert _EXECUTED_EXAMPLES, "no executed fences: the harness would prove nothing"
    total = len(_EXECUTED_EXAMPLES) + len(_NO_EXEC_EXAMPLES)
    executed_ratio = len(_EXECUTED_EXAMPLES) / total
    # 75/309 at introduction (the rest are tagged fragments — continuations,
    # excerpts, placeholder DSNs). The floor only has to catch rot toward
    # zero, not police a target ratio.
    assert executed_ratio >= 0.2, (
        f"only {len(_EXECUTED_EXAMPLES)}/{total} docs examples are executed; "
        "growing the no-exec population without running anything is rot"
    )


def test_every_python_fence_has_a_known_tag() -> None:
    """Unknown info-string tags fail loudly (see ``_docs_examples._tag``).

    Pins ``_tag``'s contract directly rather than re-calling it on the
    inventory: a regression that made ``_tag`` silently accept an unknown
    tag (e.g. mapping it to ``no-exec``) would defeat the extraction's own
    fail-fast too, and this probe is what reds that instead of waving the
    fence through as a skip.
    """
    from tests._docs_examples import _tag

    assert _tag("python") == "exec"
    assert _tag("python no-exec — some reason") == "no-exec"
    with pytest.raises(ValueError, match="unknown docs-example tag"):
        _tag("python maybe-skippable")  # type: ignore[arg-type]
