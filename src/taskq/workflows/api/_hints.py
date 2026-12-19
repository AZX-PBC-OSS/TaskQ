"""The body-hint resolution seam (one home): the compile's compatibility
rule (E5) and the runner's payload codec (the typed boundary) read the
same resolution — a body's annotations, RESOLVED (modules run under
``from __future__ import annotations``, so every annotation arrives a
string). A name the function's globals cannot resolve is looked up in the
body's CLOSURE (a locally-declared model the body captured — the wiring
shape). Unresolvable → {}: the rule that needs a type SKIPS (the
zero-false-positive doctrine — a name the compile cannot resolve is never
rejected on a guess)."""

from __future__ import annotations

import ast
import inspect
import re
import textwrap
import tokenize
import typing
from collections.abc import Callable
from typing import cast, overload

from taskq.workflows.api._reflect import CallableMemo

__all__ = ["body_hint_namespaces", "body_hints", "ctx_input_reads", "inner_fn", "own_source"]

#: The two reflection reads the claim path repeats per step: the body's own
#: source and its resolved hints, computed once per function object (the
#: bindings are weak — a body defined per test is collected with its graph).
_source_memo: CallableMemo[str | None] = CallableMemo()
_hints_memo: CallableMemo[dict[str, object]] = CallableMemo()
#: The lossless projection (``include_extras=True``) for consumers that hand
#: the annotation to a ``TypeAdapter``: Annotated validation metadata must
#: survive the resolution. Memoized separately from the default view.
_hints_extras_memo: CallableMemo[dict[str, object]] = CallableMemo()


@overload
def inner_fn(body: Callable[..., object]) -> Callable[..., object]: ...


@overload
def inner_fn(body: object) -> object: ...


def inner_fn(body: object) -> object:
    """The body's INNER function: the ``@app.actor`` canonical path wires
    the ``WorkflowActor`` HANDLE into the node (``node.body`` rides the
    wrapper — the F3 carrier), and every read that needs the body's own
    identity (the source text, the canonical hash) must unwrap it. The
    wrapper delegates attribute reads (``__getattr__`` → the inner fn),
    so the ANNOTATION reads (E4/E9's faces) work through it — but the
    SOURCE reads (``inspect.getsource``) refuse an instance outright
    ("code object was expected, got WorkflowActor" — the stamp loss the
    teardown round rejected). This seam is the one unwrap: the
    validator's static walk and the runner's code-version stamper read
    through it, never around it."""
    from taskq.workflows.api._app import WorkflowActor

    if isinstance(body, WorkflowActor):
        return body.fn
    return body


def own_source(body: object) -> str | None:
    """The body's own source text, VERIFIED (the source reads' one home):
    ``inspect.getsource`` unwrapped (:func:`inner_fn`), dedented — and
    the slice PROVEN to be this function's.

    the SLICE-IDENTITY GUARD (the teardown round's doc-fence
    finding): a body defined by ``exec(code, FENCE_PATH)`` (the docs
    fences) carries the .md's filename and a ``co_firstlineno`` in the
    .md's own line numbering, not the extracted code's — the re-sliced
    text is PROSE (a one-line fragment, the bash fence's text): the
    wrong slice either fails the tokenizer loudly or — the dangerous
    half — PARSES as a fragment nobody can reproduce. The guard demands
    the slice actually DECLARE the function's name; anything else
    returns ``None`` (the unreadable source — the caller SKIPS: a guess
    is never rejected, a prose stamp is never written)."""
    fn = inner_fn(body)
    return _source_memo.get(fn, lambda: _read_own_source(fn))


def _read_own_source(fn: object) -> str | None:
    """The verification behind :func:`own_source` (memoized per body)."""
    try:
        # The callable-shaped cast is the seam's boundary: the source
        # reader refuses every non-sourceable shape (builtin, partial,
        # the wrapper) — the TypeError is the skip's face.
        source = inspect.getsource(cast("Callable[..., object]", fn))
        dedented = textwrap.dedent(source)
        name = getattr(fn, "__name__", "")
        if not name or not re.search(
            rf"^\s*(?:async\s+)?def\s+{re.escape(name)}\s*\(", dedented, re.MULTILINE
        ):
            return None
        ast.parse(
            dedented
        )  # the parse check rides the read (the TokenError face — getblock re-tokenizes the slice)
        return dedented
    except (
        OSError,
        TypeError,
        ValueError,
        SyntaxError,
        tokenize.TokenError,
    ):
        return None


def ctx_input_reads(body: object) -> bool | None:
    """the BODY'S STATIC ``ctx.input`` READ (the cross-run cache's
    address-scope fence): an AST walk over the body's own source —
    ``True`` when any ``<ctx>.input`` attribute chain appears (the ctx
    parameter's own name read first: the runner invokes the body
    ``body(ctx, …)`` first-positional), ``False`` when none does,
    ``None`` when the source is not readable (a builtin, a partial, an
    exec'd fragment — the caller SKIPS: the zero-false-positive
    doctrine, a guess is never rejected).

    It reads the
    body's own source only — a helper the body calls may read
    ``ctx.input`` unseen (the same closure boundary the address's
    helper-closure law states), and an aliased ctx (``c = ctx`` then
    ``c.input``) reads unseen. The wiring refusal names the fix
    regardless of the scan's blind spots: wire the value as a PARAM so
    it enters the address. Both the wiring verb (:func:`taskq.workflows.step`)
    and the validator's E18 re-proof read THIS walk — one home."""
    source = own_source(body)
    if source is None:
        return None
    fn = inner_fn(body)
    ctx_name = "ctx"
    try:
        sig = inspect.signature(cast("Callable[..., object]", fn))
    except (TypeError, ValueError):
        pass
    else:
        params = [
            p
            for p in sig.parameters.values()
            if p.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        ]
        if params:
            ctx_name = params[0].name
    found = False

    def walk(node: ast.AST) -> None:
        nonlocal found
        if isinstance(node, ast.Attribute) and node.attr == "input":
            value = node.value
            if isinstance(value, ast.Name) and value.id == ctx_name:
                found = True
        for child in ast.iter_child_nodes(node):
            walk(child)

    walk(ast.parse(source))
    return found


def body_hints(body: Callable[..., object], *, include_extras: bool = False) -> dict[str, object]:
    """The body's resolved annotation hints (see the module docstring).

    Memoized per body; the returned dict is the CALLER's copy, so mutating
    it cannot corrupt the resolution every later rule and codec reads.

    ``include_extras=True`` is the LOSSLESS projection — ``Annotated``
    shells (Field constraints, discriminators) survive for consumers that
    hand the annotation to a ``TypeAdapter``. The default metadata-free
    view is for structural inspection; :func:`unwrap_type_alias` extends
    that view to also see through PEP 695 alias shells.
    """
    memo = _hints_extras_memo if include_extras else _hints_memo
    return dict(memo.get(body, lambda: _read_body_hints(body, include_extras=include_extras)))


def body_hint_namespaces(
    body: Callable[..., object],
) -> tuple[dict[str, object], dict[str, object]]:
    """Return ``(globalns, localns)`` for resolving forward references in *body*."""
    raw_globals: object = getattr(body, "__globals__", None)
    globalns: dict[str, object] = (
        dict(cast("dict[str, object]", raw_globals)) if isinstance(raw_globals, dict) else {}
    )
    localns: dict[str, object] = {}
    for cell in getattr(body, "__closure__", None) or ():
        try:
            value = cell.cell_contents
        except ValueError:  # pragma: no cover - an emptied cell
            continue
        name = getattr(value, "__name__", None)
        if isinstance(name, str):
            localns[name] = value
    return globalns, localns


def _read_body_hints(
    body: Callable[..., object], *, include_extras: bool = False
) -> dict[str, object]:
    """The resolution behind :func:`body_hints` (memoized per body)."""
    try:
        return dict(typing.get_type_hints(body, include_extras=include_extras))
    except NameError:
        _, localns = body_hint_namespaces(body)
        if not localns:
            return {}
        try:
            return dict(typing.get_type_hints(body, localns=localns, include_extras=include_extras))
        except Exception:
            return {}
    except Exception:
        return {}
