"""The workflow failure IO-capture writer (the policy).

The capture WRITE belongs at failure-finalize (tx1 — a row already being
updated; the success path writes NOTHING extra). The failed node's input +
error are captured per the workflow's ``none | errors-only | all`` policy
(**default ``errors-only``**), truncated at the configurable byte cap with
the explicit ``"__truncated__": N`` marker via tors ``truncate_to_bytes``
(byte-exact, grapheme-safe, trimmed to a word edge; its verified ``tors.aio``
twin exists if the payload path ever goes async, and a GIL-holding call here
would be the ``kind=gil_held`` stall the watchdog attributes), and passed
through the redact chain before persistence.

The DEFAULT redactor is the
vetted chain — the tors ``scrub_secrets`` pre-pass → TaskQ's remaining
credential masks — exactly :func:`taskq.obs._redact_exc.mask_credentials`, the public
wrapper of the exception-rendering paths' chain (its composition with the
tors pre-pass is pinned by ``tests/test_obs_exception_redaction.py``). The
workflow's user ``redact=fn`` hook POST-COMPOSES on the chain's output and
never REPLACES it — the pipeline is CHAIN → HOOK, unconditionally:

* the asymmetry doctrine — over-redaction is the safe failure;
* a hook that no-ops still leaves the chain's masks on the row;
* a hook receives already-scrubbed text, so it cannot recover the masked
  bytes from that input. Its own return value is what persists, though: the
  hook must preserve the chain's masks and must not introduce sensitive text
  from elsewhere.

The capture runs on the worker's event loop inside tx1, so every call in the
pipeline must be GIL-free or short-input by construction (the chain's
credential scans all run in GIL-free tors code on already-scrubbed text — the
measured house shape).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Final, cast

import structlog
from tors import truncate_to_bytes, utf8_byte_len

from taskq._io_redact import apply_redact_hook as _apply_redact_hook
from taskq._io_redact import redact_json_doc
from taskq.obs import get_logger

# Why: private import -- ``mask_credentials`` (the vetted redact chain, tors
# pre-pass included) is the public wrapper of the exception-rendering paths'
# chain but is not re-exported through ``taskq.obs``; the capture pipeline
# composes the same chain, not a copy (a copy could drift from the masks the
# composition pin holds). Same package, behavior pinned by
# tests/test_obs_exception_redaction.py.
from taskq.obs._redact_exc import mask_credentials  # pyright: ignore[reportPrivateUsage]

__all__ = ["build_capture", "redact_capture"]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The failure-persistence event a raising user hook emits (anomaly class: it
#: survives every ``TASKQ_LOG_EVENTS_LEVEL``). The row still settles: a
#: broken hook must never wedge a failure in reclaim.
REDACT_HOOK_FAILED_EVENT: Final[str] = "workflow-redact-hook-failed"

#: The exact persisted text a failed hook persists in fail-closed mode. A
#: constant, never a rendering of the hook's own failure: the exception's
#: message could itself embed the text the hook was meant to mask.
REDACT_HOOK_FAILED_TEXT: Final[str] = "[redacted: redaction hook failed]"

CAPTURE_POLICY_NONE: Final[str] = "none"
CAPTURE_POLICY_ERRORS_ONLY: Final[str] = "errors-only"
CAPTURE_POLICY_ALL: Final[str] = "all"
_CAPTURE_POLICIES: Final[frozenset[str]] = frozenset(
    {CAPTURE_POLICY_NONE, CAPTURE_POLICY_ERRORS_ONLY, CAPTURE_POLICY_ALL}
)

#: The truncation marker tors ``truncate_to_bytes`` cannot add: the capture
#: records how much was cut, explicitly, so a renderer can say so.
TRUNCATED_MARKER: Final[str] = "__truncated__"

#: The default capture byte cap (the configurable cap, the settings row).
DEFAULT_CAPTURE_MAX_BYTES: Final[int] = 8 * 1024


def _truncate_to_byte_cap(text: str, max_bytes: int) -> tuple[str, int | None]:
    """Truncate *text* to fit *max_bytes* (byte-exact via tors), returning
    ``(text, truncated_chars)`` — the explicit ``__truncated__`` count, or
    ``None`` when nothing was cut.

    ``truncate_to_bytes`` bounds the UTF-8 byte length directly and never
    splits a grapheme cluster, so the whole budget is usable; its
    ``boundary="word"`` trims to a word edge instead of cutting mid-word.
    Truncation only ever removes characters, so an unchanged character count
    means the text already fit.
    """
    candidate = truncate_to_bytes(text, max_bytes, boundary="word")
    if len(candidate) == len(text):
        return text, None
    return candidate, len(text) - len(candidate)


def redact_capture(
    text: str,
    *,
    redact: Callable[[str], str] | None = None,
    fail_closed: bool = False,
    flow_id: str | None = None,
    step_key: str | None = None,
) -> str:
    """The CHAIN → HOOK pipeline, unconditionally.

    The chain (the vetted mask chain, tors pre-pass included) runs first and
    always; the user hook receives the chain's already-scrubbed output and
    cannot recover the masked bytes from that input. The hook's own return
    value must be a ``str`` and is what persists, so it must preserve the
    masks and must not introduce sensitive text from elsewhere.

    *fail_closed* is the failure-persistence mode. A raising hook or a hook
    returning a non-``str`` value must not crash the terminal write and leave
    the row to wedge in reclaim, so the hook's ``Exception`` (including
    ``TypeError`` for a non-string return) is caught, one anomaly warning
    naming only the exception's class plus any safe correlation identifiers
    (*flow_id*, *step_key*) is emitted, and :data:`REDACT_HOOK_FAILED_TEXT`
    is returned. ``BaseException`` (cancellation, shutdown) always propagates.
    The default stays loud, and the hold-context surface (which never persists
    a failure) leaves it off: a broken authoring hook surfaces there while the
    body still runs.
    """
    chained = mask_credentials(text)
    if redact is None:
        return chained
    if not fail_closed:
        return _apply_redact_hook(chained, redact)
    try:
        return _apply_redact_hook(chained, redact)
    except Exception as exc:  # Why: fail-closed failure persistence catches hook errors (including non-str returns) only; BaseException (cancellation, shutdown) must propagate.
        fields: dict[str, str] = {"hook_error_class": type(exc).__name__}
        if flow_id is not None:
            fields["flow_id"] = flow_id
        if step_key is not None:
            fields["step_key"] = step_key
        logger.warning(REDACT_HOOK_FAILED_EVENT, **fields)
        return REDACT_HOOK_FAILED_TEXT


def build_capture(
    *,
    policy: str,
    node_input: str | None,
    error: str | None,
    max_bytes: int = DEFAULT_CAPTURE_MAX_BYTES,
    redact: Callable[[str], str] | None = None,
    fail_closed: bool = False,
    error_already_redacted: bool = False,
    flow_id: str | None = None,
    step_key: str | None = None,
) -> dict[str, Any] | None:
    """Build the capture payload for a failure-finalize, or ``None``.

    *policy* ``none`` captures nothing (even on failure); ``errors-only``
    (the default) and ``all`` capture input + error on the failure path.
    Every captured field is REDACTED first (chain → hook), then truncated —
    masks are irreversible, so truncating scrubbed text cannot reveal a
    suffix the mask hid. The hook's returned fields persist, so it must
    preserve the masks and must not introduce sensitive text from elsewhere.

    *error_already_redacted* is the engine's shape: ``finalize_node`` runs the
    chain → hook pipeline over the error once (the same value it persists as
    ``jobs.error_message``), so the capture runs the built-in chain over it
    again but never the hook, so a non-idempotent hook does not transform one
    string twice. *fail_closed* and optional correlation identifiers
    (*flow_id*, *step_key*) are threaded to :func:`redact_capture` for every
    field the builder still redacts.
    """
    if policy not in _CAPTURE_POLICIES:
        raise ValueError(
            f"capture policy must be one of {sorted(_CAPTURE_POLICIES)}, got {policy!r}"
        )
    if policy == CAPTURE_POLICY_NONE:
        return None
    if error is None and node_input is None:
        return None

    capture: dict[str, Any] = {}
    if node_input is not None:
        capture["input"] = redact_capture(
            node_input,
            redact=redact,
            fail_closed=fail_closed,
            flow_id=flow_id,
            step_key=step_key,
        )
    if error is not None:
        capture["error"] = redact_capture(
            error,
            redact=None if error_already_redacted else redact,
            fail_closed=fail_closed,
            flow_id=flow_id,
            step_key=step_key,
        )

    total = sum(utf8_byte_len(v) for v in capture.values())
    if total > max_bytes:
        # Truncate the largest field until the whole payload fits — the
        # error (the reason the capture exists) survives a bloated input.
        # the marker is not payload (the second-pass crash's fix): the
        # truncation count is an int — summing it into the byte total
        # crashed utf8_byte_len on the second pass (the loop re-entered
        # with the marker present); the marker is metadata, excluded
        # from both the sort and the total.
        for key in sorted(
            (k for k in capture if k != TRUNCATED_MARKER),
            key=lambda k: utf8_byte_len(capture[k]),
            reverse=True,
        ):
            overflow = total - max_bytes
            field_max = max(1, utf8_byte_len(capture[key]) - overflow)
            capture[key], cut = _truncate_to_byte_cap(capture[key], field_max)
            if cut is not None:
                capture[TRUNCATED_MARKER] = capture.get(TRUNCATED_MARKER, 0) + cut
            total = sum(utf8_byte_len(v) for k, v in capture.items() if k != TRUNCATED_MARKER)
            if total <= max_bytes:
                break
    return capture


def redact_hold_context(
    context: dict[str, Any],
    *,
    redact: Callable[[str], str] | None = None,
) -> dict[str, Any]:
    """the HOLD CONTEXT through the redact pipeline (chain → the
    token-head pass → the workflow's hook), before persistence
    (REDACT-before-PERSIST extended to the hold row — the smuggle
    fix): reason/tool/args pass the built-in masks before the row is
    written, and the default ``HitlClient`` applies them again on read.
    The composition is the capture pipeline's own verdict: the vetted chain
    runs first and always; the token-head pass narrows it for the hold
    surface; the author's hook receives already-masked values. Its returned
    values persist, so it must preserve the masks and must not introduce
    sensitive text from elsewhere.
    String object keys take the two built-in passes too (a ``{"sk-…": …}``
    key masks like the value it held) but not the hook; see
    :func:`redact_json_doc`."""
    return cast("dict[str, Any]", redact_json_doc(context, redact=redact))
