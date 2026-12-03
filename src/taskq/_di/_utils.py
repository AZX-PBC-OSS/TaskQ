"""Shared DI internal helpers."""

from typing import get_origin

from taskq.context import JobContext


def origin_is_job_context(annotation: object) -> bool:
    """Return ``True`` if ``annotation`` resolves to ``JobContext[...]``."""
    origin = get_origin(annotation)
    if origin is JobContext:
        return True
    return annotation is JobContext
