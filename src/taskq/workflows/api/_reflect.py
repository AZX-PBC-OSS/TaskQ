"""Identity-keyed memoization for the per-callable reflection reads.

A body's own source, its resolved type hints, its runtime signature and its
code-version hash are answers about the FUNCTION OBJECT, and the claim path
asks for them again on every step claim, every argument coercion and every
cache-address computation. This is the one home for those memos.

Function objects own their entries, so a cached value may refer back through
a defining class without rooting a collectable class/function cycle. Other
callables use a weak identity table: a body defined per test, inside a
closure, or by an ``exec``'d fence is collected with the graph that referenced
it. Author-defined equality never aliases two bodies. A callable the runtime
cannot weak-reference (a slotted callable object with no ``__weakref__``) is
computed each time and never stored — slower, never wrong, and bounded.
"""

from __future__ import annotations

import weakref
from collections.abc import Callable
from dataclasses import dataclass
from itertools import count
from types import FunctionType
from typing import cast

__all__ = ["CallableMemo"]


@dataclass(frozen=True, slots=True)
class _FunctionEntry[T]:
    """A function-owned value; the owner check survives ``functools.wraps``."""

    owner: weakref.ref[FunctionType]
    value: T


_memo_ids = count()


class CallableMemo[T]:
    """One memo table keyed by callable identity."""

    __slots__ = ("_attribute", "_entries")

    def __init__(self) -> None:
        self._attribute = f"_taskq_callable_memo_{next(_memo_ids)}"
        self._entries: dict[int, tuple[weakref.ref[object], T]] = {}

    def get(self, fn: object, compute: Callable[[], T]) -> T:
        """The answer for *fn*, computed once per identity.

        The cached answer is returned as-is: a caller that needs to mutate
        one (a dict of hints, say) takes its own copy.
        """
        if isinstance(fn, FunctionType):
            # Resolved hints can own their function through a defining class.
            # Function-owned entries keep that cycle collectable; wraps may
            # copy __dict__, so identity is verified rather than inherited.
            local = fn.__dict__.get(self._attribute)
            if isinstance(local, _FunctionEntry) and local.owner() is fn:
                return cast("T", local.value)
            value = compute()
            fn.__dict__[self._attribute] = _FunctionEntry(weakref.ref(fn), value)
            return value

        key = id(fn)
        entry = self._entries.get(key)
        if entry is not None and entry[0]() is fn:
            return entry[1]
        value = compute()

        def forget(reference: weakref.ref[object]) -> None:
            current = self._entries.get(key)
            if current is not None and current[0] is reference:
                self._entries.pop(key, None)

        try:
            reference = weakref.ref(fn, forget)
        except TypeError:  # a non-weakrefable callable is deliberately not cached
            return value
        self._entries[key] = (reference, value)
        return value
