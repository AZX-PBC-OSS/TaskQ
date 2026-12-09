"""Resolve a ``module:attr`` reference to an application's DI registry.

``taskq worker --di-registry`` and ``TASKQ_DI_REGISTRY`` name an application's
:class:`~taskq.di.ProviderRegistry` here. Resolution is synchronous startup work
that happens before any credential provider or OTel exporter is touched, so this
module must stay free of both Typer and :mod:`taskq.cli`: a library caller
importing :mod:`taskq.di` gets the same classification without dragging the
operator CLI's dependency in.

Failure is closed. A reference that resolves to ``None``, to a bare class, to
an already-sealed registry, or to anything that is not a ``ProviderRegistry``
raises :class:`DIRegistryResolutionError` rather than starting a worker with no
application providers: the failure mode that hides is a worker happily
dispatching actors whose ``Clock`` or ``asyncpg.Pool`` silently defaulted, or
whose custom ``ErrorReporter`` was never registered.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from types import CoroutineType
from typing import Final, cast

from taskq._di.registry import ProviderRegistry
from taskq._refs import RefResolutionError, resolve_ref
from taskq._text import DI_REGISTRY_EXAMPLE
from taskq.constants import NO_DI_REGISTRY_REF

__all__ = ["NO_DI_REGISTRY", "DIRegistryResolutionError", "resolve_di_registry"]

_LIFECYCLE_GUIDANCE: Final[str] = (
    "a DI registry reference resolves during synchronous startup, where an "
    "async or generator factory cannot be awaited or iterated. Export a "
    "ProviderRegistry instance or a plain `def` factory returning one; async "
    "and generator lifecycles belong on ProviderRegistry.register_factory."
)


class DIRegistryResolutionError(ValueError):
    """A DI-registry reference that cannot be used safely.

    Raised by :func:`resolve_di_registry`. A CLI translates it into an
    operator-facing stderr line and exit 1; a library caller lets it propagate,
    because a worker that started anyway would dispatch with whichever
    providers its bootstrap defaults to.
    """


class _NoDIRegistry:
    """Identity-only marker type for :data:`NO_DI_REGISTRY`.

    Not an ``Enum`` or a string: a reference is compared with ``is``, so no
    equality-spoofed object and no unrelated instance of this class can opt a
    worker out of its application's providers.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "NO_DI_REGISTRY"


#: Returned by - or named as - a DI-registry reference to declare that this
#: worker has no application providers at all. Deliberately distinct from a
#: factory that accidentally returns ``None``, which fails closed.
NO_DI_REGISTRY: Final[_NoDIRegistry] = _NoDIRegistry()


def resolve_di_registry(ref: str) -> ProviderRegistry | None:
    """Resolve a DI-registry reference, or ``None`` for no application providers.

    Accepts the shapes an application naturally exports: a
    :class:`~taskq.di.ProviderRegistry` instance (``myapp.di:REGISTRY``) or a
    synchronous zero-arg factory returning one (``myapp.di:build_registry``),
    plus :data:`NO_DI_REGISTRY` - directly or returned by the factory - to
    declare that no application providers exist.

    Every other shape is :class:`DIRegistryResolutionError`: an invalid or
    unresolvable reference, a factory that raised, a bare class (including
    ``ProviderRegistry`` itself, which the caller must populate), an already
    sealed registry (bootstrap still has providers to register), an
    async/generator factory, and - most importantly - ``None``. A factory with
    a missing ``return`` must not silently start a worker on the default
    providers, so opting out is an explicit sentinel and never an accident.
    """
    try:
        obj: object = resolve_ref(ref, example=DI_REGISTRY_EXAMPLE)
    except RefResolutionError as exc:
        raise DIRegistryResolutionError(str(exc)) from exc

    if obj is NO_DI_REGISTRY:
        return None

    if isinstance(obj, ProviderRegistry):
        return _accept_unsealed(obj, ref)

    if isinstance(obj, type):
        raise DIRegistryResolutionError(
            f"{ref} names the class {obj.__qualname__}; a DI registry reference must "
            f"resolve to a ProviderRegistry instance or a zero-arg factory returning "
            "one, so the application registers its providers explicitly."
        )

    if (
        inspect.iscoroutinefunction(obj)
        or inspect.isgeneratorfunction(obj)
        or inspect.isasyncgenfunction(obj)
    ):
        raise DIRegistryResolutionError(
            f"{ref} is an async or generator factory; {_LIFECYCLE_GUIDANCE}"
        )

    if not callable(obj):
        raise DIRegistryResolutionError(
            f"{ref} resolved to {type(obj).__name__}, which is neither a "
            f"ProviderRegistry instance nor a zero-arg factory returning one; "
            f"provide one of those (e.g. {DI_REGISTRY_EXAMPLE})."
        )

    factory = cast("Callable[[], object]", obj)
    try:
        built = factory()
    except TypeError as exc:
        # A zero-arg contract violation and a TypeError raised inside a
        # correctly shaped factory surface identically, so consult the
        # signature before attaching the contract hint to the second.
        if _accepts_no_arguments(factory):
            raise DIRegistryResolutionError(f"calling {ref} raised TypeError: {exc}") from exc
        raise DIRegistryResolutionError(
            f"{ref} is not a zero-arg factory: {exc}; a DI registry factory must be "
            "a zero-arg callable"
        ) from exc
    except Exception as exc:
        raise DIRegistryResolutionError(
            f"calling {ref} raised {type(exc).__name__}: {exc}"
        ) from exc

    if built is NO_DI_REGISTRY:
        return None
    if inspect.isawaitable(built):
        # Close the coroutine instead of leaving it for the garbage collector
        # to warn about. Async callable instances (``async def __call__``) land
        # here rather than at the iscoroutinefunction gate, which does not see
        # through ``__call__``.
        awaitable_kind = type(built).__name__
        if isinstance(built, CoroutineType):
            built.close()
        raise DIRegistryResolutionError(
            f"the factory at {ref} returned an awaitable ({awaitable_kind}); {_LIFECYCLE_GUIDANCE}"
        )
    if built is None:
        raise DIRegistryResolutionError(
            f"{ref} resolved to None; a factory that forgets to return its registry "
            f"must not silently start a worker on the default providers. Return the "
            f"ProviderRegistry, or name {NO_DI_REGISTRY_REF} to declare that no "
            "application providers exist."
        )
    if not isinstance(built, ProviderRegistry):
        raise DIRegistryResolutionError(
            f"{ref} returned {type(built).__name__}, expected a ProviderRegistry "
            f"instance (e.g. {DI_REGISTRY_EXAMPLE})."
        )
    return _accept_unsealed(built, ref)


def _accepts_no_arguments(factory: Callable[..., object]) -> bool:
    """Whether *factory*'s signature permits a zero-argument call.

    Consulted only after a call raised ``TypeError``, to tell a zero-arg
    contract violation (the operator wired an argument-taking factory) from a
    ``TypeError`` raised inside a correctly shaped one. A signature the
    inspector cannot read proves nothing, so it leaves the factory's own error
    untouched rather than guessing.
    """
    try:
        inspect.signature(factory).bind()
    except TypeError:
        return False
    except ValueError:
        return True
    return True


def _accept_unsealed(registry: ProviderRegistry, ref: str) -> ProviderRegistry:
    """Return *registry*, refusing one that ``validate()`` already sealed."""
    if registry.is_sealed:
        raise DIRegistryResolutionError(
            f"{ref} is a ProviderRegistry already sealed by validate(); pass it "
            f"unsealed and let the worker run validation, because bootstrapping "
            f"still registers the providers it owns (WorkerSettings, Clock) and a "
            "sealed registry refuses them."
        )
    return registry
