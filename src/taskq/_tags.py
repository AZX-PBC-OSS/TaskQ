"""Tag grammar, validation, and order-preserving merge for job tags.

A tag is an opaque label stored on a job (``jobs.tags``) and on an actor's
declared defaults (``actor_config.actor_tags``). This module is the single
source of truth for the grammar and for the merge algebra every surface uses
to combine tag groups.

It is deliberately stdlib-only: the actor declaration, the client enqueue
path, the worker, and the admin package all need the same rules, and a leaf
module is what lets every layer depend on them without an import cycle or
dragging ``asyncpg`` into a consumer that only wants the grammar.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from typing import Final, cast

__all__ = ["MAX_TAG_LENGTH", "TAG_RE", "merge_tags", "validate_and_dedup_tags"]

MAX_TAG_LENGTH: Final[int] = 255
"""Longest tag accepted at any declaration or enqueue boundary, in characters.

``jobs.tags`` and ``actor_config.actor_tags`` are unbounded ``text[]``, so this
is the only real bound on one tag.
"""

TAG_RE: Final[re.Pattern[str]] = re.compile(r"\A\w(?:[\w\-:]*\w)?\Z")
"""Tag validation regex: word chars and interior hyphens/colons, one char or longer.

A tag starts and ends with a word character (``[A-Za-z0-9_]`` plus Unicode
letters/digits) and may carry hyphens and colons between them; whitespace,
other punctuation and a leading/trailing hyphen or colon are rejected.
Interior colons admit the standard namespace-delimited convention
(``tenant:acme``, ``env:us-east:1``): the tag columns are ``text[]`` bound
with exact-match overlap filtering on every backend, so a colon is stored and
compared as an opaque character. No downstream surface splits on it (the
Admin UI's tag filter is comma-delimited, the CLI's ``--tag`` is a repeatable
option).

The optional ``(?:...)?`` group is what admits a single-character tag: a
``[\\w][\\w\\-]+[\\w]`` pattern imposed a three-character minimum that rejected
``ci``, ``qa``, ``v1`` and ``p0`` for no storage reason.
:data:`MAX_TAG_LENGTH` is the only real bound.

``\\A``/``\\Z``, not ``^``/``$``: Python's ``$`` also matches immediately
before a trailing newline, so ``"tag\\n"`` satisfied ``^...$`` (see
``_IDENT_RE``'s docstring in taskq.constants, same trap, same fix).
"""


def validate_and_dedup_tags(tags: Sequence[str] | None, *, what: str = "tags") -> tuple[str, ...]:
    """Validate ``tags`` and return them deduplicated, order preserved.

    Accepts ``None`` (no tags) and any sequence of tag strings; returns an
    immutable tuple with the first occurrence of each tag kept. Raises
    :class:`TypeError` for a bare string-like value or a non-string element
    and :class:`ValueError` for a tag that is empty, too long, or does not
    match :data:`TAG_RE`.

    A bare ``str``/``bytes``/``bytearray`` is refused rather than iterated:
    ``validate_and_dedup_tags("ci")`` would otherwise silently become the two
    one-character tags ``("c", "i")``, the failure being invisible at enqueue
    time. ``what`` names the declaration site in every refusal.
    """
    if tags is None:
        return ()
    if isinstance(tags, str | bytes | bytearray):
        raise TypeError(
            f"{what} must be a sequence of tag strings, not a single "
            f"{type(tags).__name__}; wrap it in a list"
        )

    seen: set[str] = set()
    result: list[str] = []
    # Cast away the element type the annotation promises: callers that bypass
    # the type checker (or feed untyped JSON) must be refused with a clear
    # error here rather than with an attribute error deep in a regex match.
    for tag in cast("Sequence[object]", tags):
        if not isinstance(tag, str):
            raise TypeError(
                f"{what} must contain only strings; got {type(tag).__name__} element {tag!r}"
            )
        if not tag:
            raise ValueError(f"{what}: tag must not be empty")
        if len(tag) > MAX_TAG_LENGTH:
            raise ValueError(f"{what}: tag exceeds {MAX_TAG_LENGTH} characters: {tag!r}")
        if not TAG_RE.match(tag):
            raise ValueError(
                f"{what}: invalid tag {tag!r}: must match pattern {TAG_RE.pattern} "
                "(word chars plus interior hyphens/colons only, no "
                "leading/trailing hyphen or colon)"
            )
        if tag not in seen:
            seen.add(tag)
            result.append(tag)
    return tuple(result)


def merge_tags(*groups: Iterable[str] | None) -> tuple[str, ...]:
    """Union tag groups, keeping the first occurrence of each tag in order.

    The single composition rule for tag defaults: actor tags first, then any
    inherited parent tags, then per-call tags. ``None`` and empty groups are
    the identity element, so a caller's empty list never suppresses another
    group's tags.
    """
    merged: dict[str, None] = {}
    for group in groups:
        if group is None:
            continue
        for tag in group:
            merged.setdefault(tag, None)
    return tuple(merged)
