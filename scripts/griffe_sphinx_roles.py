"""Normalize Sphinx inline roles in docstrings to Markdown inline code.

TaskQ's Google-style docstrings quote reST inline roles in their prose
(`` :class:`taskq.Thing` ``, `` :meth:`~Thing.method` ``, ...). Griffe's Google
parser passes the ``:role:`` prefix through verbatim, so the rendered API
reference showed the marker as literal ``:class:`` text instead of a
readable name. This Griffe extension rewrites every role to plain Markdown
inline code at load time, before the docstring parser sees the text: unqualified,
private, and third-party names stay readable instead of failing the strict
MkDocs build the way an unresolved cross-reference would.

Registered in ``mkdocs.yml`` beside ``docstring_style: google``:

    extensions:
      - scripts/griffe_sphinx_roles.py:SphinxRoleNormalizer

Griffe loads file-path specs directly, and mkdocstrings resolves them against
the ``mkdocs.yml`` directory, so the script needs no packaging.
"""

from __future__ import annotations

import re
from typing import Any

from griffe import Extension, GriffeLoader, Module, Object

_ROLE_NAMES = "attr|class|const|data|exc|func|meth|mod|obj"
# A role body may wrap across lines but never across a blank line, so an
# unclosed role cannot swallow the next paragraph.
_ROLE_BODY = r"(?:[^`\n]|\n(?!\s*\n))+"
_ROLE_RE = re.compile(rf":(?:py:)?(?:{_ROLE_NAMES}):`({_ROLE_BODY})`")
# ``Display <target>``: the target is inside the final angle brackets, and the
# label may reach the ``<`` with zero spaces (``RetryAfter<...>``).
_LABEL_RE = re.compile(r"^(?P<label>.*?)\s*<(?P<target>[^<>]*)>\s*$", re.DOTALL)
# A blank line ends a paragraph, so inline code spans cannot cross it.
_PARAGRAPH_BREAK_RE = re.compile(r"\n[ \t]*\n")


def _render_role(match: re.Match[str]) -> str:
    """Return the Markdown inline code for one role, or the match verbatim."""
    body = match.group(1)
    label = _LABEL_RE.match(body)
    if label:
        # Explicit display label: keep it, collapsing wrapped whitespace.
        display = re.sub(r"\s+", " ", label.group("label")).strip()
    elif body.startswith("~"):
        # ``~target`` displays only the final dotted component.
        display = re.sub(r"\s+", "", body[1:]).rsplit(".", 1)[-1]
    else:
        # Bare target: line-wrapped dotted identifiers rejoin without spaces.
        display = re.sub(r"\s+", "", body)
    return f"`{display}`" if display else match.group(0)


def _closing_backticks(
    text: str,
    start: int,
    limit: int,
    run_length: int,
) -> int | None:
    """Return the index just past a matching inline-code closer, if any."""
    i = start
    while i < limit:
        if text[i] != "`":
            i += 1
            continue
        run_end = i
        while run_end < limit and text[run_end] == "`":
            run_end += 1
        if run_end - i == run_length:
            return run_end
        i = run_end
    return None


def _normalize_paragraph(text: str) -> str:
    """Normalize roles in one paragraph while preserving inline code spans."""
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == "`":
            run_end = i
            while run_end < len(text) and text[run_end] == "`":
                run_end += 1
            close_end = _closing_backticks(text, run_end, len(text), run_end - i)
            if close_end is not None:
                out.append(text[i:close_end])
                i = close_end
            else:
                out.append(text[i:run_end])
                i = run_end
            continue
        match = _ROLE_RE.match(text, i) if text[i] == ":" else None
        if match is not None:
            out.append(_render_role(match))
            i = match.end()
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def _normalize_prose(text: str) -> str:
    """Normalize prose paragraphs without letting spans cross a blank line."""
    out: list[str] = []
    last = 0
    for paragraph_break in _PARAGRAPH_BREAK_RE.finditer(text):
        out.append(_normalize_paragraph(text[last : paragraph_break.start()]))
        out.append(paragraph_break.group(0))
        last = paragraph_break.end()
    out.append(_normalize_paragraph(text[last:]))
    return "".join(out)


def normalize_docstring(text: str) -> str:
    """Rewrite Sphinx roles outside inline code spans and fenced code blocks."""
    out: list[str] = []
    prose: list[str] = []
    fence: str | None = None  # the opening fence marker while inside a block

    def flush_prose() -> None:
        if prose:
            out.append(_normalize_prose("\n".join(prose)))
            prose.clear()

    for line in text.split("\n"):
        stripped = line.lstrip()
        if fence is None and stripped.startswith(("```", "~~~")):
            flush_prose()
            fence = stripped[:3]
            out.append(line)
        elif fence is not None and stripped.startswith(fence):
            fence = None
            out.append(line)
        elif fence is not None:
            out.append(line)
        else:
            prose.append(line)
    flush_prose()
    return "\n".join(out)


class SphinxRoleNormalizer(Extension):
    """Rewrite Sphinx inline roles in loaded docstrings to Markdown inline code.

    Griffe fires ``on_package`` for the root package and ``on_object`` for
    every nested member, but never ``on_object`` for the root itself, so both
    hooks run the same normalization.
    """

    def on_package(self, *, pkg: Module, loader: GriffeLoader, **kwargs: Any) -> None:
        self._normalize(pkg)

    def on_object(self, *, obj: Object, loader: GriffeLoader, **kwargs: Any) -> None:
        self._normalize(obj)

    def _normalize(self, obj: Object) -> None:
        docstring = obj.docstring
        if docstring is None:
            return
        docstring.value = normalize_docstring(docstring.value)
        # ``Docstring.parsed`` is a cached_property over ``value``: drop it so
        # an extension that ran earlier cannot leave stale sections behind.
        docstring.__dict__.pop("parsed", None)
