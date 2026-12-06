"""The admin package's zero-dependency ``app.state`` lookup leaf.

``_factory.py``'s dependencies and ``auth/saml.py``'s replay-store wiring
both resolve TaskQ's namespaced ``app.state`` keys with the same
legacy-fallback rule. The rule lives in this leaf rather than in
``_factory`` because the factory imports the auth package, whose
``__init__`` imports ``saml`` — importing the factory from saml would be
an import cycle, so the shared mechanism sits below both, importing
nothing from the admin package.
"""

from typing import Any

__all__ = [
    "resolve_state_attr",
    "resolve_state_optional",
]


def resolve_state_attr(state: Any, namespaced: str, legacy: str) -> Any:
    """Read TaskQ's namespaced ``app.state`` key, falling back to the legacy key only when absent."""
    if hasattr(state, namespaced):
        return getattr(state, namespaced)
    return getattr(state, legacy)


def resolve_state_optional(state: Any, namespaced: str, legacy: str, default: Any = None) -> Any:
    """Read an optional TaskQ-namespaced ``app.state`` key with legacy fallback when absent."""
    if hasattr(state, namespaced):
        return getattr(state, namespaced)
    return getattr(state, legacy, default)
