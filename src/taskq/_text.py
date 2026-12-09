"""Display-text and copy-pasteable-command hygiene for the operator surfaces.

Three helpers, each with exactly one implementation because several surfaces
render or hand the operator the same text:

* :func:`truncate_with_dropped_count` — the ``... (N more characters)``
  truncation marker.
* :func:`bounded_line` — the one-line rule for a free-text value: strip
  terminal escapes and nonprintable characters, collapse whitespace, cap
  the length.
* :func:`append_shell_option` — append a shell-quoted ``flag value`` to a
  copy-pasteable remedy command, so the pasted command re-selects the
  credential path the inspecting command used.

``truncate_with_dropped_count``: computing the count and the kept prefix
separately gets it wrong: ``dropped = len(text) - limit`` followed by
``text[: limit - len(marker)]`` keeps ``limit - len(marker)`` characters, so
it drops ``dropped + len(marker)`` and reports too few by the marker's own
width. Adding ``len(marker)`` once fixes most lengths but breaks where the
count widens by a decimal digit (99 -> 101). The loop below solves the count
and the kept prefix together.

Three callers read it: ``audit.bound_reason`` (``admin_audit.reason``) and
the two admin display bounds, ``web.admin.jobs._truncate_traceback`` and
``web.admin._wf_rows._truncate_error_text``. Each had its own copy of the
arithmetic above.
"""

from __future__ import annotations

import re
import shlex
from typing import Final

__all__ = [
    "DI_REGISTRY_EXAMPLE",
    "PG_CREDENTIAL_PROVIDER_FLAG",
    "append_shell_option",
    "bounded_line",
    "truncate_with_dropped_count",
]

#: Example ``module:attr`` reference shown in DI-registry help text and refusals.
DI_REGISTRY_EXAMPLE: Final[str] = "myapp.di:build_registry"

#: The credential-provider option every Postgres-backed command shares.
PG_CREDENTIAL_PROVIDER_FLAG: Final[str] = "--pg-credential-provider"

_ANSI_ESCAPE_RE: Final = re.compile(r"\x1b(?:\[[0-9;]*[a-zA-Z]|\][^\x07\x1b]*(?:\x07|\x1b\\))")


def bounded_line(text: object, limit: int = 120) -> str:
    """Strip ANSI CSI/OSC escapes and nonprintable characters, collapse whitespace, cap length.

    ``strip_controls(mode="nonprintable")`` collapses C0/DEL, C1
    (``U+0080-U+009F``), line/paragraph separators, bidi/format controls, and
    non-ASCII spaces -- a DB-sourced or workflow-authored string can carry any
    of them into a terminal line -- and neutralizes a lone surrogate to
    ``U+FFFD`` (collapsed by the same pass) instead of letting it reach a
    UTF-8 renderer.
    """
    if text is None:
        return ""
    from tors import strip_controls

    cleaned = " ".join(
        strip_controls(_ANSI_ESCAPE_RE.sub("", str(text)), mode="nonprintable").split()
    )
    if len(cleaned) <= limit:
        return cleaned
    remaining = len(cleaned) - limit
    suffix = f"... (+{remaining} characters)"
    return cleaned[: limit - len(suffix)] + suffix


def append_shell_option(command: str, flag: str, value: str | None) -> str:
    """Append ``flag value`` to a copy-pasteable *command*, quoting the value.

    A remedy must re-select the credential path the inspecting command used,
    or pasting it falls back to whatever the next shell's environment happens
    to select. ``None`` means the configured default is already the right
    selection, so the command is returned unchanged. The value is shell-quoted:
    a ``module:attr`` ref is arbitrary text.
    """
    if value is None:
        return command
    return f"{command} {flag} {shlex.quote(value)}"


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
