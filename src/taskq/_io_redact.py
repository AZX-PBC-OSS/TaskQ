"""Bounded JSON display walks and the shared secret-redaction pipeline.

One redaction pipeline serves every display surface that serves jsonb
documents: workflow failure captures and hold contexts, the Admin node I/O
panel, and the decision records and inspection views in neutral core. Keeping
one walker here is what stops the surfaces' masks from drifting apart.

The default chain is the vetted ``tors``-backed one: ``mask_credentials``
(scrub-secrets pre-pass plus TaskQ's credential masks) followed by the
bare-token pass and the optional caller hook, which post-composes on values
only (never on object keys). Over-redaction is the safe failure.

Two walk kinds live here, in the only order that bounds the work:

* :func:`redact_json_doc` masks an already-materialized document (used at
  write time for hold contexts and capture payloads);
* :func:`bounded_value_view` runs bounded projections before and after
  redaction, so a multi-megabyte value never pays an unbounded redaction
  walk, every served character passes through the chain, and JSON escaping
  or hook growth cannot defeat the display budget.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final, cast

from tors import CompiledRedactor, Rule, truncate_to_bounds

from taskq._json import dumps_str
from taskq.obs._redact_exc import mask_credentials

__all__ = [
    "WALK_PRUNED_MARKER",
    "BoundedValueView",
    "WalkBudget",
    "apply_redact_hook",
    "bounded_value_view",
    "mask_document_string",
    "mask_hold_token",
    "redact_json_doc",
    "redact_text",
]

#: The marker a walk-budget cut writes at its own site, so a renderer can name
#: the omission without parsing the census note.
WALK_PRUNED_MARKER: Final[str] = "… [walk budget exceeded, the rest is not shown]"
#: The JSON punctuation a node's own render can carry (quotes, colon, comma,
#: braces) beside its content length: the flat per-node charge the served-size
#: accounting adds.
_WALK_NODE_SYNTAX_CHARS: Final[int] = 4
#: The worst cut's own served render (the marker riding a dict entry's key and
#: value, quoted and coloned, plus the nodes' syntax frames). The char budget
#: reserves it so a cut lands the census at or under the budget.
_WALK_CUT_RESERVE: Final[int] = 2 * len(WALK_PRUNED_MARKER) + 4 * _WALK_NODE_SYNTAX_CHARS


def apply_redact_hook(text: str, redact: Callable[[str], str]) -> str:
    """Invoke *redact* and require a ``str`` return value.

    A non-string return (``None``, an integer, or an unawaited coroutine) is
    rejected with ``TypeError`` naming only the returned type, never the value.
    Any unawaited coroutine is closed before raising so Python emits no
    unawaited-coroutine warning.
    """
    result: object = cast("object", redact(text))
    if not isinstance(result, str):
        if inspect.iscoroutine(result):
            result.close()
        raise TypeError(f"redact hook must return str, got {type(result).__name__}")
    return result


#: bearer/key-shaped VALUES the vetted chain's credential-family patterns
#: deliberately do not model (the chain's own doctrine: broader name lists
#: would redact non-credential parameters, while the hold context and
#: document display are operator-facing surfaces where a canary key rode a
#: field named ``account``). The pass keeps the same necessary-condition
#: discipline: a bare token head (the nine ``sk``/``pk``/``rk``
#: ``-``/``_``/``.`` prefixes + the shape's length floor) is the anchor,
#: left-bounded so alphanumeric-prefixed words (``desk-``, ``task_``,
#: ``disk.``) cannot match, so ordinary context values (``approve``, ``d1``,
#: ``100``) cannot match either. The chain's own ``sk_live_~<12-hex>``
#: correlation tokens survive: the ``~`` is outside ``token_dot``, so their
#: tails never reach the length floor. Over-redaction is the safe failure for
#: these surfaces: the durable row keeps the truth and the operator reads the
#: masked one. One module-level ``CompiledRedactor`` (GIL-free Rust,
#: zero-allocation identity return on clean text) serves every surface; a
#: second instance could drift from the masks they are all pinned to. No
#: ``max_input_chars``: the callers already bound the document, and either
#: overflow mode would break this path's contract (``"throw"`` raises inside a
#: failure path, ``"redact"`` collapses a large legitimate capture to one
#: mask).
_HOLD_TOKEN_REDACTOR: Final[CompiledRedactor] = CompiledRedactor(
    [
        Rule.prefix(
            "hold_token",
            ("sk-", "sk_", "sk.", "pk-", "pk_", "pk.", "rk-", "rk_", "rk."),
            min_tail=7,
            tail_charset="token_dot",
            left_boundary={"exclude": "alnum"},
            replace="***",
        )
    ]
)


def mask_hold_token(text: str) -> str:
    """One string through the token-head pass (the chain's own mask literal,
    ``***``). Clean text returns the identical object (the compiled
    redactor's zero-allocation fast path)."""
    return _HOLD_TOKEN_REDACTOR.scrub(text)


def mask_document_string(text: str) -> str:
    """The document walk's one string mask: the chain, then the token-head
    pass."""
    return mask_hold_token(mask_credentials(text))


def redact_text(text: str, *, redact: Callable[[str], str] | None = None) -> str:
    """One scalar string through the shared chain, then the optional hook."""
    masked = mask_document_string(text)
    return masked if redact is None else apply_redact_hook(masked, redact)


def redact_json_doc(
    doc: object,
    *,
    redact: Callable[[str], str] | None = None,
) -> object:
    """Walk *doc*, masking every string value and string object key.

    The ONE recursive walker for the redaction surfaces that read jsonb
    documents: the hold row (:func:`taskq.workflows._capture.redact_hold_context`),
    the Admin node-I/O panel, and the decision pipeline. Dicts and list/tuple
    sequences recurse; tuples become the lists their JSON encoding produces.
    Every other leaf (a scalar, a non-string key) passes through unchanged.

    The masked-key collision law: two keys that mask to the same ``***`` must
    not overwrite each other (a dict keyed on the masked name keeps only the
    last); colliding masked keys are disambiguated ``***[2]``, ``***[3]``,
    ... until unique: every masked entry survives, no raw key byte rides, and
    the ordinal keeps the count on the record. Non-string keys (not a JSON
    object shape) are left as they are.

    *redact* is the workflow author's hook and runs on string VALUES only,
    after the built-in masks. Running it on keys would let a hook that formats
    every string it sees rename the hold envelope's structural keys
    (``reason``/``tool``/``args``) in persisted ``wf_signals.payload`` (the
    document ``HitlClient._context`` reads ``payload.get("reason")`` from).
    """
    return _redact_json_doc_tracked(doc, redact=redact)[0]


def _redact_json_doc_tracked(
    doc: object,
    *,
    redact: Callable[[str], str] | None = None,
) -> tuple[object, bool]:
    """:func:`redact_json_doc`'s walk, also reporting whether masking changed anything.

    The flag is true when any string value or string object key was modified
    (including a collision ordinal). Container normalization alone — a tuple
    becoming the list its JSON encoding produces — is not redaction and does
    not set it, so a presentation surface can refuse to pre-fill a value as
    if it were the operator's own text exactly when the served text is masked.
    """
    changed = False

    def _walk(value: object) -> object:
        nonlocal changed
        if isinstance(value, str):
            masked = redact_text(value, redact=redact)
            if masked != value:
                changed = True
            return masked
        if isinstance(value, dict):
            # The cast is the jsonb boundary's declared contract (RFC 8259:
            # the wire's object keys are strings), matching the decode's shape.
            walked: dict[object, object] = {}
            for key, item in cast("dict[object, object]", value).items():
                masked_key = mask_document_string(key) if isinstance(key, str) else key
                if isinstance(key, str) and masked_key != key:
                    changed = True
                unique = masked_key
                ordinal = 2
                while unique in walked:
                    unique = f"{masked_key}[{ordinal}]"
                    ordinal += 1
                if unique != masked_key:
                    changed = True
                walked[unique] = _walk(item)
            return walked
        if isinstance(value, list | tuple):
            return [_walk(item) for item in cast("list[object] | tuple[object, ...]", value)]
        return value

    return _walk(doc), changed


@dataclass(frozen=True, slots=True)
class WalkBudget:
    """Bounds for one bounded display walk.

    ``max_depth`` bounds nesting, ``max_nodes`` bounds how many JSON nodes
    the walk visits, and ``max_chars`` bounds the served size (keys,
    structure, and values counted, an honest proxy for the json-serialized
    length). All three default to the display pipeline's house budget.
    """

    max_depth: int = 32
    max_nodes: int = 2_048
    max_chars: int = 8_000

    def __post_init__(self) -> None:
        if self.max_depth < 0:
            raise ValueError(f"max_depth must be >= 0, got {self.max_depth}")
        if self.max_nodes < 0:
            raise ValueError(f"max_nodes must be >= 0, got {self.max_nodes}")
        if self.max_chars < _WALK_CUT_RESERVE:
            raise ValueError(
                f"max_chars must be >= {_WALK_CUT_RESERVE} so a truncation marker fits, "
                f"got {self.max_chars}"
            )


@dataclass(frozen=True, slots=True)
class BoundedValueView:
    """One display value after the bounded pre-trim and the redaction chain.

    ``value`` is the served, redacted document; ``truncated`` is true when
    either bounded projection cut anything; ``redacted`` is true when the
    redaction chain actually modified a string value or object key (a
    presentation surface must never offer the masked text as if it were the
    operator's own); ``note`` names the cut in plain language (``None`` when
    the whole document fit). ``nodes_walked`` and ``chars_served`` are the
    final projection census the note reports.
    """

    value: object
    truncated: bool
    note: str | None = None
    nodes_walked: int = 0
    chars_served: int = 0
    redacted: bool = False


def _walk_note(chars: int, nodes: int, cut_sites: int) -> str:
    return (
        f"the value exceeded the walk budget; showing the first "
        f"{chars} characters of the served value (keys, structure, "
        f"and values counted; {nodes} nodes walked, "
        f"{cut_sites} cut sites)"
    )


def _truncate_string_to_served_chars(value: str, max_chars: int) -> str:
    """Longest grapheme-safe prefix whose JSON rendering fits *max_chars*."""
    low, high = 0, min(len(value), max(max_chars, 0))
    best = ""
    while low <= high:
        mid = (low + high) // 2
        candidate = truncate_to_bounds(value, mid, boundary="grapheme")
        if len(dumps_str(candidate)) <= max_chars:
            best = candidate
            low = mid + 1
        else:
            high = mid - 1
    return best


def _project_bounded(doc: object, budget: WalkBudget) -> tuple[object, str | None, int, int, int]:
    """Pre-trim *doc* into *budget*, returning
    ``(projected, note, nodes, chars, cut_sites)``.

    The trim runs before redaction (a multi-megabyte doc never pays the
    multi-megabyte walk) and the served content still goes through the chain
    afterwards. Every cut site carries the named marker (never a silent
    discard); the first cut ends the walk so markers cannot out-grow the
    budget they bound. The size budget counts keys, structure, and values
    (the served size, not the string values alone)."""
    nodes = 0
    chars = 0
    cut_sites = 0
    done = False
    char_ceiling = max(budget.max_chars - _WALK_CUT_RESERVE, 0)

    def _budget_out() -> bool:
        return done or nodes >= budget.max_nodes or chars > char_ceiling

    def _mark() -> str:
        nonlocal cut_sites, done, chars
        cut_sites += 1
        done = True
        chars += len(WALK_PRUNED_MARKER)
        return WALK_PRUNED_MARKER

    def _marker_key(out: dict[object, object]) -> str:
        # Collision-safe marker key: a doc whose own entry's key equals the
        # marker string keeps that entry beside the prune marker.
        marker_key = WALK_PRUNED_MARKER
        ordinal = 2
        while marker_key in out:
            marker_key = f"{WALK_PRUNED_MARKER}[{ordinal}]"
            ordinal += 1
        return marker_key

    def _walk(value: object, depth: int) -> object:
        nonlocal nodes, chars
        if depth > budget.max_depth or _budget_out():
            chars += _WALK_NODE_SYNTAX_CHARS
            return _mark()
        nodes += 1
        chars += _WALK_NODE_SYNTAX_CHARS
        if isinstance(value, str):
            remaining = char_ceiling - chars
            # A raw-length miss avoids serializing a multi-megabyte string;
            # strings that can fit pay the bounded JSON-escape measurement.
            rendered = len(dumps_str(value)) if len(value) + 2 <= remaining else remaining + 1
            if rendered > remaining:
                head = _truncate_string_to_served_chars(value, max(remaining, 0))
                chars += len(dumps_str(head))
                _mark()
                return head + WALK_PRUNED_MARKER
            chars += rendered
            return value
        if isinstance(value, dict):
            out: dict[object, object] = {}
            for k, v in cast("dict[str, object]", value).items():
                key_chars = _WALK_NODE_SYNTAX_CHARS + len(k)
                raw_key_would_fit = chars + key_chars + _WALK_NODE_SYNTAX_CHARS <= char_ceiling
                if raw_key_would_fit:
                    # As with values, only a raw-length fit pays the JSON
                    # escape measurement; an oversized key is discarded whole.
                    key_chars = _WALK_NODE_SYNTAX_CHARS + len(dumps_str(k))
                value_frame_would_cut = (
                    depth + 1 > budget.max_depth
                    or nodes + 1 >= budget.max_nodes
                    or chars + key_chars + _WALK_NODE_SYNTAX_CHARS > char_ceiling
                )
                if _budget_out() or value_frame_would_cut:
                    # Replace an entry that cannot fit instead of charging its
                    # raw key: the census describes the served marker, never a
                    # multi-megabyte key the projection discarded.
                    chars += 2 * _WALK_NODE_SYNTAX_CHARS + len(WALK_PRUNED_MARKER)
                    out[_marker_key(out)] = _mark()
                    return out
                nodes += 1
                chars += key_chars
                out[k] = _walk(v, depth + 1)
                if done:
                    return out
            return out
        if isinstance(value, list | tuple):
            # Tuples encode as JSON arrays, so they walk and charge as lists.
            out_list: list[object] = []
            for v in cast("list[object] | tuple[object, ...]", value):
                if _budget_out():
                    chars += _WALK_NODE_SYNTAX_CHARS
                    out_list.append(_mark())
                    return out_list
                out_list.append(_walk(v, depth + 1))
                if done:
                    return out_list
            return out_list
        if value is None or isinstance(value, bool | int | float):
            rendered = dumps_str(value)
            if len(rendered) > char_ceiling - chars:
                return _mark()
            chars += len(rendered)
        return value

    projected = _walk(doc, 0)
    if cut_sites == 0:
        return projected, None, nodes, chars, cut_sites
    return projected, _walk_note(chars, nodes, cut_sites), nodes, chars, cut_sites


def bounded_value_view(
    doc: object,
    *,
    budget: WalkBudget | None = None,
    redact: Callable[[str], str] | None = None,
) -> BoundedValueView:
    """Return the redacted, walk-budgeted presentation view of *doc*.

    The bounded pre-trim runs first so a multi-megabyte input never pays an
    unbounded walk; every kept character then passes through the vetted
    redaction chain plus the optional post-composing hook. A second bounded
    projection accounts for JSON escaping and redaction growth, so the served
    JSON respects the same character budget. Every cut carries the named
    marker and ``note`` reports the final projection's census.
    """
    effective_budget = budget if budget is not None else WalkBudget()
    projected, _, _, _, first_cuts = _project_bounded(doc, effective_budget)
    redacted, redacted_changed = _redact_json_doc_tracked(projected, redact=redact)
    value, _, nodes, chars, second_cuts = _project_bounded(redacted, effective_budget)
    cut_sites = first_cuts + second_cuts
    return BoundedValueView(
        value=value,
        truncated=cut_sites > 0,
        redacted=redacted_changed,
        note=_walk_note(chars, nodes, cut_sites) if cut_sites > 0 else None,
        nodes_walked=nodes,
        chars_served=chars,
    )
