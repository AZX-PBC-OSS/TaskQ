"""Resolution contract for DI-registry references.

``taskq worker --di-registry`` / ``TASKQ_DI_REGISTRY`` name an application's
``ProviderRegistry``. Resolution happens during synchronous startup, before any
credential provider or OTel exporter is touched, and it fails closed: a
deployment whose actor expects an application-supplied ``Clock``, pool, or
``ErrorReporter`` must not start on the built-in defaults and look healthy.

The shared syntax guard in :mod:`taskq._refs` and the Typer-free resolver in
:mod:`taskq._di._resolve` are the two surfaces under test here, plus the
``--di-registry`` translation of a refusal into an operator-facing stderr line.
"""

from __future__ import annotations

import gc
import importlib
import os
import subprocess
import sys
import warnings
from pathlib import Path

import pytest
import typer

import taskq.di as public_di
from taskq._cli_common import load_di_registry
from taskq._di._resolve import NO_DI_REGISTRY, DIRegistryResolutionError, resolve_di_registry
from taskq._di.registry import ProviderRegistry
from taskq._refs import RefResolutionError, resolve_ref, validate_ref_syntax
from taskq.constants import NO_DI_REGISTRY_REF
from taskq.testing.assertions import plain_cli_output

# ── Ref targets ──────────────────────────────────────────────────────────
#
# Resolution imports ``module:attr``, so every accepted and refused shape is a
# real attribute of this module.


def build_registry() -> ProviderRegistry:
    """The documented factory shape: a plain zero-arg ``def``."""
    return ProviderRegistry()


def declares_no_registry() -> object:
    return NO_DI_REGISTRY


def no_registry() -> None:
    """A factory with a missing ``return``: the accident the sentinel rules out."""
    return None


def raising_factory() -> ProviderRegistry:
    raise RuntimeError("settings service unavailable")


def factory_raising_a_type_error() -> ProviderRegistry:
    """A correctly shaped factory whose body raises TypeError."""
    raise TypeError("unsupported operand type(s) for +: 'int' and 'str'")


def build_with_a_required_argument(prefix: str) -> ProviderRegistry:
    return ProviderRegistry()


async def async_factory() -> ProviderRegistry:
    return ProviderRegistry()


def generator_factory() -> object:
    yield ProviderRegistry()


async def async_generator_factory() -> object:
    yield ProviderRegistry()


def factory_returning_a_coroutine() -> object:
    return async_factory()


class _AsyncCallableFactory:
    """An ``async def __call__`` factory: its awaitable appears only after the call."""

    async def __call__(self) -> ProviderRegistry:
        return ProviderRegistry()


class _DuckTypedRegistry:
    """Registry-shaped but not the class the worker registers into and validates."""

    def register_value(self, *args: object) -> None: ...

    def has_provider(self, type_: type) -> bool:
        return False

    def validate(self) -> None: ...


class _SyncContextManager:
    """A resource shape the resolver must refuse: it owns a lifecycle."""

    def __enter__(self) -> ProviderRegistry:
        return ProviderRegistry()

    def __exit__(self, *exc_info: object) -> None: ...


class _NotARegistry:
    pass


def sealed_registry() -> ProviderRegistry:
    """A registry its application already validated; bootstrap cannot add to it."""
    registry = ProviderRegistry()
    registry.validate()
    return registry


def factory_returning_a_sealed_registry() -> ProviderRegistry:
    return sealed_registry()


def factory_returning_a_context_manager() -> _SyncContextManager:
    return _SyncContextManager()


class _EqualitySpoofedSentinel:
    """An object whose equality claims it is the opt-out; identity must win."""

    def __eq__(self, other: object) -> bool:
        return True


def factory_returning_an_equality_spoofed_sentinel() -> object:
    return _EQUALITY_SPOOFED_SENTINEL


_REGISTRY = ProviderRegistry()
_SEALED_REGISTRY = sealed_registry()
_ASYNC_CALLABLE_FACTORY = _AsyncCallableFactory()
_NOT_A_REGISTRY = _NotARegistry()
_DUCK_TYPED_REGISTRY = _DuckTypedRegistry()
_SECOND_SENTINEL_INSTANCE = type(NO_DI_REGISTRY)()
_EQUALITY_SPOOFED_SENTINEL = _EqualitySpoofedSentinel()


def _ref(attr: str) -> str:
    return f"{__name__}:{attr}"


# ── The shared syntax guard ──────────────────────────────────────────────


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("myapp.di:build_registry", ("myapp.di", "build_registry")),
        ("mod:attr", ("mod", "attr")),
        ("myapp.app.di.v2:REGISTRY", ("myapp.app.di.v2", "REGISTRY")),
        ("_private:__dunder__", ("_private", "__dunder__")),
    ],
)
def test_a_well_formed_reference_splits_into_module_and_attribute(
    ref: str, expected: tuple[str, str]
) -> None:
    assert validate_ref_syntax(ref, example="myapp.di:build_registry") == expected


@pytest.mark.parametrize(
    ("ref", "expected_reason"),
    [
        pytest.param("", "module:attr syntax", id="empty"),
        pytest.param("nocolon", "module:attr syntax", id="no-colon"),
        pytest.param(":build_registry", "module:attr syntax", id="empty-module"),
        pytest.param("myapp.di:", "module:attr syntax", id="empty-attr"),
        pytest.param("a:b:c", "module:attr syntax", id="multiple-colons"),
        pytest.param(" myapp.di:build_registry", "identifiers", id="leading-whitespace"),
        pytest.param("myapp.di:build_registry ", "identifiers", id="trailing-whitespace"),
        pytest.param(".myapp.di:build_registry", "identifiers", id="relative-import"),
        pytest.param("myapp..di:build_registry", "identifiers", id="empty-segment"),
        pytest.param("myapp.di:build-registry", "identifiers", id="non-identifier-attr"),
        pytest.param("myapp.di:build_registry()", "identifiers", id="call-syntax"),
        pytest.param("1myapp:build_registry", "identifiers", id="digit-initial-module"),
        pytest.param("myapp.di:1registry", "identifiers", id="digit-initial-attr"),
    ],
)
def test_a_malformed_reference_is_refused_with_the_accepted_shape(
    ref: str, expected_reason: str
) -> None:
    """Every surface shares this guard, so its reason names the accepted shape.

    A relative import is refused rather than handed to ``importlib``: the
    worker runs from the operator's working directory, so ``.myapp.di`` would
    resolve against whatever package happens to be the import parent instead of
    the module the reference literally names.
    """
    with pytest.raises(RefResolutionError, match=expected_reason) as refusal:
        validate_ref_syntax(ref, example="myapp.di:build_registry")
    assert "myapp.di:build_registry" in str(refusal.value)


@pytest.mark.parametrize(
    ("ref", "expected_reason"),
    [
        pytest.param(" myapp.di:build_registry", "identifiers", id="padded-whole-ref"),
        pytest.param("taskq.constants:MAX_QUEUE_MAX_CONCURRENT ", "identifiers", id="padded-attr"),
        pytest.param(".taskq.constants:NO_DI_REGISTRY_REF", "identifiers", id="relative-import"),
        pytest.param(
            "taskq.constants:NO_DI_REGISTRY_REF; import os",
            "identifiers",
            id="statement-injection",
        ),
        pytest.param("taskq.constants:a:b", "module:attr syntax", id="multiple-colons"),
    ],
)
def test_resolve_ref_guards_syntax_before_importing(
    ref: str, expected_reason: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ref that is not a plain ``module:attr`` never reaches ``importlib``.

    Each of these would otherwise import or blame the module: a relative name
    asks ``importlib`` for a package-relative module, and a padded or
    statement-shaped attribute fails at ``getattr`` with a message about the
    module rather than the reference the operator wrote.
    """
    real_import = importlib.import_module
    imported: list[str] = []

    def recording_import(module_name: str) -> object:
        imported.append(module_name)
        return real_import(module_name)

    monkeypatch.setattr("taskq._refs.importlib.import_module", recording_import)

    with pytest.raises(RefResolutionError, match=expected_reason):
        resolve_ref(ref, example="myapp.di:build_registry")

    assert imported == [], "syntax validation must run before module execution"


def test_an_importable_ref_with_an_absent_attribute_fails_on_the_attribute() -> None:
    """Control: a syntactically valid ref reaches the module and names its gap."""
    with pytest.raises(RefResolutionError, match="attribute 'shout' not found"):
        resolve_ref("taskq.constants:shout", example="myapp.di:build_registry")


def test_resolve_ref_returns_a_well_formed_attribute() -> None:
    """The guard is a split, not a refusal path: a valid ref still resolves."""
    assert resolve_ref("taskq.constants:NO_DI_REGISTRY_REF", example="myapp.di:build_registry") == (
        NO_DI_REGISTRY_REF
    )


# ── The explicit opt-out sentinel ────────────────────────────────────────


def test_the_opt_out_sentinel_is_an_identity_only_marker() -> None:
    """``NO_DI_REGISTRY`` is compared with ``is``, never equality or truthiness."""
    assert repr(NO_DI_REGISTRY) == "NO_DI_REGISTRY"
    attr = "x"
    with pytest.raises(AttributeError):
        setattr(NO_DI_REGISTRY, attr, 1)
    # A second instance has the same shape but is not the sentinel's identity.
    assert _SECOND_SENTINEL_INSTANCE is not NO_DI_REGISTRY


def test_the_published_ref_names_the_sentinel_the_resolver_knows() -> None:
    """``taskq.di:NO_DI_REGISTRY`` is the ref operators write; it must resolve.

    Producer (``constants.NO_DI_REGISTRY_REF``) and consumer (the attribute
    ``taskq.di`` exports) are two spellings of one fact, so the literal is
    exercised through the real resolver rather than compared as a string.
    """
    assert NO_DI_REGISTRY_REF == "taskq.di:NO_DI_REGISTRY"
    assert resolve_di_registry(NO_DI_REGISTRY_REF) is None


def test_a_second_sentinel_instance_is_not_the_opt_out() -> None:
    """Equality or same-shape spoofing cannot opt a worker out of its providers."""
    with pytest.raises(DIRegistryResolutionError, match="neither a"):
        resolve_di_registry(_ref("_SECOND_SENTINEL_INSTANCE"))


# ── Accepted reference shapes ────────────────────────────────────────────


def test_a_registry_instance_resolves_as_is() -> None:
    assert resolve_di_registry(_ref("_REGISTRY")) is _REGISTRY


def test_a_zero_arg_factory_resolves_its_registry() -> None:
    resolved = resolve_di_registry(_ref("build_registry"))

    assert isinstance(resolved, ProviderRegistry)
    assert resolved.is_sealed is False, "bootstrap still has its own providers to register"


def test_a_factory_may_declare_no_registry() -> None:
    """A conditional factory opts out by returning the sentinel, exactly as a ref does."""
    assert resolve_di_registry(_ref("declares_no_registry")) is None


# ── Refused reference shapes ─────────────────────────────────────────────


@pytest.mark.parametrize(
    ("ref", "expected_reason"),
    [
        pytest.param("", "module:attr syntax", id="empty-string"),
        pytest.param("myapp.di", "module:attr syntax", id="missing-colon"),
        pytest.param("no.such.module:REGISTRY", "module not found", id="missing-module"),
        pytest.param(_ref("MISSING_VALUE"), "not found in module", id="missing-attribute"),
        pytest.param("taskq.di:ProviderRegistry", "names the class", id="bare-provider-registry"),
        pytest.param(_ref("_NotARegistry"), "names the class", id="bare-application-class"),
        pytest.param(_ref("_NOT_A_REGISTRY"), "neither a", id="wrong-instance-type"),
        pytest.param(_ref("_DUCK_TYPED_REGISTRY"), "neither a", id="duck-typed-registry"),
        pytest.param(
            _ref("_EQUALITY_SPOOFED_SENTINEL"), "neither a", id="equality-spoofed-sentinel"
        ),
        pytest.param(
            _ref("factory_returning_an_equality_spoofed_sentinel"),
            "expected a ProviderRegistry",
            id="factory-returning-equality-spoofed-sentinel",
        ),
        pytest.param(_ref("async_factory"), "async or generator", id="async-def"),
        pytest.param(_ref("generator_factory"), "async or generator", id="sync-generator"),
        pytest.param(_ref("async_generator_factory"), "async or generator", id="async-generator"),
        pytest.param(
            _ref("_ASYNC_CALLABLE_FACTORY"), "async or generator", id="awaitable-returned"
        ),
        pytest.param(_ref("no_registry"), "resolved to None", id="factory-returning-none"),
        pytest.param(_ref("raising_factory"), "settings service unavailable", id="factory-raised"),
        pytest.param(
            _ref("build_with_a_required_argument"), "zero-arg", id="factory-needs-arguments"
        ),
        pytest.param(
            _ref("factory_returning_a_context_manager"),
            "expected a ProviderRegistry",
            id="factory-returning-context-manager",
        ),
        pytest.param(_ref("_SEALED_REGISTRY"), "already sealed", id="sealed-instance"),
        pytest.param(
            _ref("factory_returning_a_sealed_registry"),
            "already sealed",
            id="factory-returning-sealed-instance",
        ),
    ],
)
def test_a_reference_that_cannot_build_a_registry_is_refused(
    ref: str, expected_reason: str
) -> None:
    """Every refused shape fails closed at resolution, before any I/O.

    A worker that started on whichever providers its bootstrap defaults to
    would dispatch an actor with an application ``Clock`` replaced by
    ``SystemClock`` and a registered pool missing - a healthy-looking process
    running the wrong dependencies.
    """
    with pytest.raises(DIRegistryResolutionError, match=expected_reason):
        resolve_di_registry(ref)


def test_a_sealed_registry_refusal_names_the_pre_validation_mistake() -> None:
    """The operator is told to stop calling ``validate()``, not just that it failed."""
    with pytest.raises(DIRegistryResolutionError, match="already sealed") as refusal:
        resolve_di_registry(_ref("_SEALED_REGISTRY"))

    message = str(refusal.value)
    assert "validate()" in message
    assert "unsealed" in message


def test_a_factory_that_raises_keeps_its_cause_attached() -> None:
    """The underlying failure reaches the operator, not just a wrapper type."""
    with pytest.raises(DIRegistryResolutionError, match="RuntimeError") as refusal:
        resolve_di_registry(_ref("raising_factory"))

    assert isinstance(refusal.value.__cause__, RuntimeError)
    assert "settings service unavailable" in str(refusal.value)


def test_a_factory_needing_arguments_is_told_the_contract() -> None:
    """A signature ``TypeError`` reads as the zero-arg contract, not a bug report."""
    with pytest.raises(DIRegistryResolutionError, match="zero-arg callable") as refusal:
        resolve_di_registry(_ref("build_with_a_required_argument"))

    assert isinstance(refusal.value.__cause__, TypeError)


def test_a_type_error_from_inside_a_zero_arg_factory_is_reported_verbatim() -> None:
    """The arity hint must not be pinned on a well-shaped factory's own fault.

    Both failures surface as ``TypeError``; the signature is what tells them
    apart, so a bug inside the factory body keeps its own message and is not
    answered with advice about arguments it accepts fine.
    """
    with pytest.raises(DIRegistryResolutionError, match="unsupported operand") as refusal:
        resolve_di_registry(_ref("factory_raising_a_type_error"))

    assert "zero-arg" not in str(refusal.value)


@pytest.mark.parametrize(
    "ref",
    [
        pytest.param(_ref("async_factory"), id="async-def"),
        pytest.param(_ref("factory_returning_a_coroutine"), id="sync-wrapper"),
        pytest.param(_ref("_ASYNC_CALLABLE_FACTORY"), id="async-callable-instance"),
    ],
)
def test_an_awaitable_result_is_refused_without_leaking_an_unawaited_coroutine(
    ref: str,
) -> None:
    """Resolution is synchronous, so an awaitable is closed, not abandoned.

    Left to the collector, the leak surfaces as a ``RuntimeWarning`` from an
    unrelated stack - the real misconfiguration buried under warning noise.
    """
    gc.collect()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        with pytest.raises(DIRegistryResolutionError):
            resolve_di_registry(ref)
        gc.collect()

    unawaited = [
        str(warning.message)
        for warning in caught
        if issubclass(warning.category, RuntimeWarning)
        and "was never awaited" in str(warning.message)
    ]
    assert unawaited == [], f"leaked unawaited coroutine warning: {unawaited}"


# ── Operator-facing translation ──────────────────────────────────────────


def test_a_resolved_registry_is_returned_to_the_command() -> None:
    assert load_di_registry(_ref("_REGISTRY"), option="--di-registry") is _REGISTRY


def test_an_opt_out_returns_none_to_the_command() -> None:
    assert load_di_registry(NO_DI_REGISTRY_REF, option="--di-registry") is None


def test_a_refusal_becomes_a_flag_prefixed_stderr_line_and_exit_1(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A bad ref is a usage error at the door, never a traceback.

    The line is prefixed with the option that carried the ref, so an operator
    looking at a startup log knows which of several module:attr flags to fix.
    """
    with pytest.raises(typer.Exit) as refusal:
        load_di_registry("no.such.module:REGISTRY", option="--di-registry")

    assert refusal.value.exit_code == 1
    err = plain_cli_output(capsys.readouterr().err)
    assert err.startswith("--di-registry: ")
    assert "module not found" in err


# ── The public surface ───────────────────────────────────────────────────


def test_the_public_di_surface_exports_the_resolution_contract() -> None:
    """``from taskq.di import ...`` is the documented door for these names."""
    for name in public_di.__all__:
        assert hasattr(public_di, name), f"taskq.di.{name} is missing from __all__"

    assert public_di.DIRegistryResolutionError is DIRegistryResolutionError
    assert public_di.NO_DI_REGISTRY is NO_DI_REGISTRY
    assert public_di.NO_DI_REGISTRY_REF == NO_DI_REGISTRY_REF
    assert public_di.resolve_di_registry is resolve_di_registry


def test_importing_the_public_di_surface_does_not_load_the_cli_framework() -> None:
    """The library resolver stays usable without Typer or ``taskq.cli``.

    Resolution is a library call: an application embedding a worker resolves
    its own registry without paying for (or coupling to) the operator CLI.
    """
    repo_root = Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(repo_root / "src"), env.get("PYTHONPATH")) if part
    )

    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import taskq.di; "
            "assert 'typer' not in sys.modules, 'typer imported'; "
            "assert 'taskq.cli' not in sys.modules, 'taskq.cli imported'",
        ],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
