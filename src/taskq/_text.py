"""``... (N more characters)`` truncation marker, one implementation.

The marker reports how many characters a bound dropped. Computing the count
and the kept prefix separately gets it wrong: ``dropped = len(text) - limit``
followed by ``text[: limit - len(marker)]`` keeps ``limit - len(marker)``
characters, so it drops ``dropped + len(marker)`` and reports too few by the
marker's own width. Adding ``len(marker)`` once fixes most lengths but breaks
where the count widens by a decimal digit (99 -> 101). The loop below solves
the count and the kept prefix together.

Three callers read this: ``audit.bound_reason`` (``admin_audit.reason``) and
the two admin display bounds, ``web.admin.jobs._truncate_traceback`` and
``web.admin._wf_rows._truncate_error_text``. Each had its own copy of the
arithmetic above.
"""

from __future__ import annotations

__all__ = ["truncate_with_dropped_count"]


def truncate_with_dropped_count(text: str, limit: int, *, marker_prefix: str = "") -> str:
    """Cut *text* to *limit* characters and append ``... (N more characters)``.

    ``N`` is the number of characters actually dropped: ``len(text)`` minus
    the length of the kept prefix. ``marker_prefix`` is placed before the
    marker (the job page puts it on its own line) and counts toward the
    marker's width, so the result stays within *limit*.

    The count and the kept prefix are iterated to a fixed point: the marker's
    width depends on the count, and the count depends on how much the marker
    takes. Two or three passes; a ``kept`` clamped to 0 is immediately
    consistent, so the loop always terminates.

    When *limit* is narrower than the marker, the result is the marker alone
    (longer than *limit* rather than a slice from the end of the text).
    """
    if len(text) <= limit:
        return text
    dropped = max(0, len(text) - limit)
    while True:
        marker = f"{marker_prefix}... ({dropped} more characters)"
        kept = max(0, limit - len(marker))
        actual_dropped = len(text) - kept
        if actual_dropped == dropped:
            return text[:kept] + marker
        dropped = actual_dropped
