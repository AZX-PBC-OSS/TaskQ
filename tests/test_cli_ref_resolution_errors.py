"""Error-path pins for the CLI's ``module:attr`` reference resolution.

``--actors`` and the credential-provider flags resolve a ``module:attr``
ref at startup. The refusal paths are operator-facing contracts: each
must print a message naming the ref and the shape problem and exit 1,
never a traceback and never a silent fallback to defaults (a credential
path that silently fell back to the DSN would authenticate with a static
password and look healthy until the first reconnect after the deploy).

The loaders are called directly (the established tier,
tests/test_silent_failure_guards.py); the message goes to stderr via
``typer.echo`` and the refusal is the raised ``typer.Exit(code=1)``.
"""

import gc
import sys
import warnings
from pathlib import Path

import pytest
import typer

from taskq._cli_common import load_pg_credential_provider
from taskq.cli import _load_actor_registry


@pytest.fixture
def module_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A scratch directory on sys.path for ref-target modules."""
    monkeypatch.syspath_prepend(str(tmp_path))
    return tmp_path


def _write_module(directory: Path, name: str, body: str) -> str:
    """Write an importable module and return its ``module:attr``-ready name.

    A failed import must not leave a poisoned entry in sys.modules to
    mask a later test's refusal, so each write starts from a clean name.
    """
    sys.modules.pop(name, None)
    (directory / f"{name}.py").write_text(body)
    return name


def _ref(module: str, attr: str) -> str:
    return f"{module}:{attr}"


# ── _import_ref's refusals ───────────────────────────────────────────────


def test_a_module_that_raises_at_import_names_the_cause_and_exits_1(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The generic-import-failure arm: ModuleNotFoundError gets its own
    message ("module not found"); every other import-time exception must
    name the cause, or an operator debugs a config bug from a bare exit
    code."""
    module = _write_module(
        module_dir, "cli_ref_boom_module", "raise RuntimeError('boom at import')\n"
    )

    with pytest.raises(typer.Exit):
        _load_actor_registry(_ref(module, "ACTORS"))

    err = capsys.readouterr().err
    assert "failed to import module" in err
    assert "boom at import" in err


def test_a_module_with_a_missing_dependency_names_the_dependency(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """An installed ref target with a missing import is not itself missing."""
    module = _write_module(
        module_dir,
        "cli_ref_missing_dependency",
        "import taskq_test_missing_credential_dependency\n",
    )

    with pytest.raises(typer.Exit):
        _load_actor_registry(_ref(module, "ACTORS"))

    err = capsys.readouterr().err
    assert "failed to import module" in err
    assert "taskq_test_missing_credential_dependency" in err
    assert f"module not found: {module}" not in err


def test_an_iterable_of_non_actor_refs_is_refused(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``[1, 2, 3]`` is iterable, so the Mapping arm skips it and the
    element-type guard must catch the non-ActorRef items: an unvetted
    registry would dispatch jobs to callables the ``@actor`` decorator
    never validated."""
    module = _write_module(module_dir, "cli_ref_nonref_module", "ACTORS = [1, 2, 3]\n")

    with pytest.raises(typer.Exit):
        _load_actor_registry(_ref(module, "ACTORS"))

    assert "expected Mapping[str, ActorRef] or Iterable[ActorRef]" in capsys.readouterr().err


def test_an_empty_registry_refuses_to_boot(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """An empty mapping passes every type guard and would boot a worker
    that dispatches nothing — the one silent failure mode worse than a
    crash. The loader must refuse it."""
    module = _write_module(module_dir, "cli_ref_empty_module", "ACTORS = {}\n")

    with pytest.raises(typer.Exit):
        _load_actor_registry(_ref(module, "ACTORS"))

    err = capsys.readouterr().err
    assert "is empty" in err
    assert "refusing to boot" in err


# ── the workflow-only module boots ──────────────────────────────────────


def test_a_workflow_only_module_boots_with_an_empty_registry(
    module_dir: Path,
) -> None:
    """A module whose only content is a mounted WorkflowApp (its import
    registers the app; ``ACTORS`` stays empty) is a bootable worker: the
    workflow cohorts' dispatch rides the boot projection's capability
    stamp, so the loader returns the empty registry instead of refusing.
    """
    module = _write_module(
        module_dir,
        "cli_ref_wf_only_module",
        """from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

app = WorkflowApp()


async def probe_body(ctx: StepContext) -> dict[str, str]:
    return {}


@app.workflow("workerless-probe")
def workerless_probe() -> Promise[object]:
    return build(step(probe_body, key="noop"))


ACTORS = {}
""",
    )
    # A previous import of the same app object can linger in the
    # projection's weak set from another test's module; the module's own
    # import is what matters and it is fresh here.
    registry = _load_actor_registry(_ref(module, "ACTORS"))
    assert registry == {}


def test_the_empty_refusal_names_both_dispatch_ingredients(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A module with an empty registry and no mounted app genuinely has
    nothing to dispatch: the refusal names both ingredients (the actor
    registry and the workflow app), so an operator reading the error
    knows which one to add."""
    module = _write_module(module_dir, "cli_ref_bare_empty_module", "ACTORS = {}\n")

    with pytest.raises(typer.Exit):
        _load_actor_registry(_ref(module, "ACTORS"))

    err = capsys.readouterr().err
    assert "refusing to boot" in err
    assert "actor" in err
    assert "workflow" in err


def test_an_empty_mounted_app_refuses_the_boot(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """An imported-but-empty app mounts nothing dispatchable: the boot
    gate counts RUNNABLE workflow cohorts (the projection's actual
    output), so a module whose only content is an empty WorkflowApp is
    the both-ingredients-empty refusal, naming both ingredients."""
    module = _write_module(
        module_dir,
        "cli_ref_empty_app_module",
        """from taskq.workflows import WorkflowApp

app = WorkflowApp()

ACTORS = {}
""",
    )
    with pytest.raises(typer.Exit):
        _load_actor_registry(_ref(module, "ACTORS"))

    err = capsys.readouterr().err
    assert "refusing to boot" in err
    assert "actor" in err
    assert "workflow" in err


def test_an_app_whose_workflows_all_fail_compile_refuses_with_the_failure_named(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A mounted app whose only workflow fails its compile projects no
    runnable cohort: the boot refuses at the earliest stage and the
    refusal NAMES the compile failure (the operator reads what to fix,
    not just that the worker sat down)."""
    module = _write_module(
        module_dir,
        "cli_ref_broken_compile_module",
        """from taskq.workflows import Promise, WorkflowApp, build, step

app = WorkflowApp()


async def body(ctx):
    return None


@app.workflow("broken-probe")
def broken_probe() -> Promise[object]:
    return build(step(body, key="probe"))


ACTORS = {}
""",
    )
    with pytest.raises(typer.Exit):
        _load_actor_registry(_ref(module, "ACTORS"))

    err = capsys.readouterr().err
    assert "refusing to boot" in err
    assert "broken-probe" in err


# ── the provider shapes ─────────────────────────────────────────────────


def test_a_provider_factory_that_raises_surfaces_the_exception_and_exits_1(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A zero-arg factory the CLI calls at startup must surface the call's
    exception and exit 1 — never fall back to the DSN and look healthy
    until the first reconnect after the deploy."""
    module = _write_module(
        module_dir,
        "cli_ref_bad_factory",
        "def make_provider():\n    raise RuntimeError('vault is down')\n",
    )

    with pytest.raises(typer.Exit):
        load_pg_credential_provider(
            _ref(module, "make_provider"), option="--pg-credential-provider"
        )

    err = capsys.readouterr().err
    assert "--pg-credential-provider" in err
    assert "calling" in err and "raised RuntimeError: vault is down" in err


def test_a_provider_object_without_the_method_is_refused(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """An instance without the async ``get_pg_credential()`` method (the
    wrong provider wired to the wrong flag) must be refused at startup
    with the shape guidance, not at the first credential rotation."""
    module = _write_module(
        module_dir,
        "cli_ref_wrong_shape",
        "class NotAProvider:\n    pass\n\nPROVIDER = NotAProvider()\n",
    )

    with pytest.raises(typer.Exit):
        load_pg_credential_provider(_ref(module, "PROVIDER"), option="--pg-credential-provider")

    err = capsys.readouterr().err
    assert "--pg-credential-provider" in err
    assert "does not implement async get_pg_credential()" in err


def test_a_provider_factory_returning_none_is_refused(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A factory whose missing ``return`` yields ``None`` must not downgrade
    the deployment to static passwords; the refusal names the sentinel that
    expresses that intent deliberately."""
    module = _write_module(
        module_dir,
        "cli_ref_none_factory",
        "def make_provider():\n    return None\n",
    )

    with pytest.raises(typer.Exit):
        load_pg_credential_provider(
            _ref(module, "make_provider"), option="--pg-credential-provider"
        )

    err = capsys.readouterr().err
    assert "resolved to None" in err
    assert "taskq.auth:USE_STATIC_CREDENTIALS" in err


def test_a_provider_with_a_synchronous_method_is_refused(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A provider whose ``get_pg_credential`` is synchronous must exit 1 with
    pointed flag guidance instead of failing later with a raw TypeError."""
    module = _write_module(
        module_dir,
        "cli_ref_sync_method_provider",
        "class SyncProvider:\n"
        "    def get_pg_credential(self):\n"
        "        return None\n"
        "\n"
        "PROVIDER = SyncProvider()\n",
    )

    with pytest.raises(typer.Exit):
        load_pg_credential_provider(_ref(module, "PROVIDER"), option="--pg-credential-provider")

    err = capsys.readouterr().err
    assert "--pg-credential-provider" in err
    assert "async get_pg_credential()" in err


def test_an_async_provider_factory_is_refused_without_coroutine_warning(
    module_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """An ``async def`` factory must be refused cleanly at the CLI boundary
    without leaking an unawaited coroutine warning."""
    module = _write_module(
        module_dir,
        "cli_ref_async_factory",
        "async def make_provider():\n    return object()\n",
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        with pytest.raises(typer.Exit):
            load_pg_credential_provider(
                _ref(module, "make_provider"), option="--pg-credential-provider"
            )
        gc.collect()

    err = capsys.readouterr().err
    assert "--pg-credential-provider" in err
    unawaited = [
        w
        for w in caught
        if issubclass(w.category, RuntimeWarning) and "was never awaited" in str(w.message)
    ]
    assert unawaited == [], (
        f"leaked unawaited coroutine warning: {[str(w.message) for w in unawaited]}"
    )
