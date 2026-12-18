"""Shared validation exception for caller-supplied inspection queries."""

from __future__ import annotations

__all__ = ["InvalidQueryError"]


class InvalidQueryError(ValueError):
    """A caller-supplied cursor, filter, or target value is malformed.

    Subclasses :class:`ValueError` so direct Python callers keep the existing
    validation contract; HTTP adapters translate only this subtype to a
    client error and let stored-row decode failures reach their generic 500
    boundary.
    """
