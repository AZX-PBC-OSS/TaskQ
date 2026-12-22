"""Workflow step address parsing for run review.

A :class:`StepTarget` names one reviewable step row by its positional
``step_key`` and, when applicable, either a map child's index or a loop
iteration. The parser is the trust boundary for path-derived targets: invalid
identities are refused before any SQL bind, while derived engine keys (a map
child's ``<source>.item`` or a typed route's ``<source>.item:<tag>``) remain
addressable.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, cast

from taskq.constants import BIGINT_MAX

__all__ = ["StepOverride", "StepTarget", "StepTargetLike"]

_FLOW_ROOT_STEP_KEY: Final[str] = "__flow__"
_MAX_TARGET_INDEX: Final[int] = BIGINT_MAX


def _validate_index(value: object, *, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int, got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"{what} must be non-negative, got {value}")
    if value > _MAX_TARGET_INDEX:
        raise ValueError(f"{what} must be at most {_MAX_TARGET_INDEX}, got {value}")
    return value


def _validate_step_key(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"step_key must be a str, got {type(value).__name__}")
    if not value:
        raise ValueError("step_key must be non-empty")
    if "\x00" in value:
        raise ValueError("step_key must not contain NUL bytes")
    if value == _FLOW_ROOT_STEP_KEY:
        raise ValueError(
            "step_key must not be '__flow__': that marker names the run root, not a reviewable step"
        )
    if any(ch in "/?#%\"'" or ord(ch) < 0x20 or ch == "\x7f" for ch in value):
        raise ValueError(
            f"step_key {value!r} contains a forbidden character; a step key is a "
            "URL path segment and Mermaid label (letters, digits, '-', '_', ':', '.')"
        )
    if value != value.strip():
        raise ValueError(f"step_key {value!r} must not carry leading/trailing whitespace")
    return value


@dataclass(frozen=True, slots=True)
class StepTarget:
    """One step row address inside a workflow run.

    ``map_index`` names a map child row; ``iteration`` names one loop
    iteration's decision history and ledger record. The two cannot be combined
    because the engine never creates a map child inside a loop iteration, and
    an ambiguous address would resolve the wrong row.
    """

    step_key: str
    map_index: int | None = None
    iteration: int | None = None

    def __post_init__(self) -> None:
        _validate_step_key(self.step_key)
        if self.map_index is not None:
            _validate_index(self.map_index, what="map_index")
        if self.iteration is not None:
            _validate_index(self.iteration, what="iteration")
        if self.map_index is not None and self.iteration is not None:
            raise ValueError("StepTarget cannot carry both map_index and iteration")

    @classmethod
    def parse(
        cls,
        raw: str | tuple[str, int] | StepTarget,
        *,
        iteration: int | None = None,
    ) -> StepTarget:
        """Normalize a user-supplied target into a validated :class:`StepTarget`.

        ``raw`` may be a step key string, a ``(step_key, map_index)`` tuple, or
        an already-built target. ``iteration`` may be supplied alongside a
        string or tuple, but never with a target that already carries one or
        with a tuple's map index.
        """
        if isinstance(raw, StepTarget):
            if iteration is None:
                return raw
            if raw.iteration is not None:
                raise ValueError("iteration was supplied both on the StepTarget and as iteration=")
            return cls(
                step_key=raw.step_key,
                map_index=raw.map_index,
                iteration=_validate_index(iteration, what="iteration"),
            )
        if isinstance(raw, str):
            return cls(
                step_key=raw,
                iteration=None
                if iteration is None
                else _validate_index(iteration, what="iteration"),
            )
        if type(raw) is not tuple:
            raise TypeError(
                "raw target must be a str, a (str, int) tuple, or a StepTarget, "
                f"got {type(raw).__name__}"
            )
        if len(raw) != 2:
            raise ValueError(f"tuple target must be (step_key, map_index), got length {len(raw)}")
        raw_tuple: tuple[object, ...] = raw
        step_key = _validate_step_key(raw_tuple[0])
        map_index = _validate_index(raw_tuple[1], what="map_index")
        return cls(
            step_key=step_key,
            map_index=map_index,
            iteration=None if iteration is None else _validate_index(iteration, what="iteration"),
        )


type StepTargetLike = str | tuple[str, int] | StepTarget
"""A step target accepted by the review and fork doors: a step key, a ``(step_key, map_index)`` tuple, or a ``StepTarget``."""


@dataclass(frozen=True, slots=True)
class StepOverride:
    """One overridden step result for :meth:`fork_run`.

    ``target`` names a declared step or derived fan-out join; ``value`` is the
    replacement result, validated against the node's declared return type before any write.
    """

    target: StepTarget
    value: object

    def __post_init__(self) -> None:
        raw = cast("object", self.target)
        if isinstance(raw, StepTarget):
            return
        object.__setattr__(self, "target", StepTarget.parse(cast("StepTargetLike", raw)))
