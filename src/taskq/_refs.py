"""Resolve the ``module:attr`` references TaskQ's flags and settings accept.

Two surfaces resolve the same reference: the operator CLI, which renders a
refusal on stderr and exits 1, and :mod:`taskq.auth`, whose credential-provider
resolver raises for a library or workgroup caller. Both must classify *why* a
reference failed identically, so the import and the message live here, once and
Typer-free. A caller that owns a presentation layer translates the error; a
caller that owns a resource translates it to its own domain error.
"""

from __future__ import annotations

import importlib

__all__ = ["RefResolutionError", "resolve_ref"]


class RefResolutionError(ValueError):
    """A ``module:attr`` reference that cannot be resolved."""


def resolve_ref(ref: str, *, example: str) -> object:
    """Import *ref* and return the attribute it names.

    *example* supplies the shape hint for a malformed reference, so the
    message names the syntax the surface that received it actually accepts
    (``myapp.actors:registry`` for ``--actors``, ``myapp.auth:make_provider``
    for a credential provider).
    """
    module_name, sep, attr_name = ref.partition(":")
    if not sep or not module_name or not attr_name:
        raise RefResolutionError(f"expected module:attr syntax (e.g. {example}); got {ref!r}")

    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        missing_name = exc.name
        if missing_name is not None and (
            module_name == missing_name or module_name.startswith(f"{missing_name}.")
        ):
            raise RefResolutionError(f"module not found: {module_name}") from None
        # The target module exists, but one of its own imports is absent. Keep
        # that dependency and its traceback visible instead of blaming the ref.
        raise RefResolutionError(f"failed to import module {module_name}: {exc}") from exc
    except Exception as exc:
        raise RefResolutionError(f"failed to import module {module_name}: {exc}") from exc

    try:
        return getattr(module, attr_name)
    except AttributeError:
        raise RefResolutionError(
            f"attribute {attr_name!r} not found in module {module_name}"
        ) from None
