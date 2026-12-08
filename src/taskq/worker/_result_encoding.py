"""Shared persisted-result JSON encoding with size-cap enforcement.

Leaf module on the ``taskq._json`` / ``taskq.constants`` / ``taskq.exceptions``
/ ``pydantic`` tier (zero ``asyncpg`` transitive imports) so both in-process
consumer execution (:mod:`taskq.worker._consumer`) and isolated child workers
(:mod:`taskq.worker._isolate_child`) produce byte-identical result bytes and
identical :class:`~taskq.exceptions.ResultTooLarge` boundaries.
"""

from __future__ import annotations

from pydantic import BaseModel

from taskq._json import dumps as _json_dumps
from taskq.constants import MAX_RESULT_BYTES
from taskq.exceptions import ResultTooLarge

__all__ = ["encode_result"]


def encode_result(result: object, max_bytes: int = MAX_RESULT_BYTES) -> bytes | None:
    """Serialize an actor return value to orjson bytes exactly once.

    ``BaseModel`` results are dumped via ``model_dump(mode="json")``;
    ``dict`` results are dumped as-is (the actor contract guarantees
    ``dict[str, object]``); all other types return ``None`` (no result
    stored).  Raises :class:`~taskq.exceptions.ResultTooLarge` (non-retryable,
    a re-run returns the same oversized value) when the serialized size
    exceeds *max_bytes*, which callers take from
    ``WorkerSettings.result_max_bytes`` and which defaults to
    :data:`~taskq.constants.MAX_RESULT_BYTES`.

    The returned bytes are the result's only serialization: they reach the
    backend as the ``result_bytes`` terminal-write parameter, which binds
    them decoded and stores ``len`` as ``result_size_bytes`` without
    serializing again.  The NUL guard deliberately does not run here, it
    stays at the terminal write (the single consumption point), so a
    recording backend observes the exact bytes.
    """
    storable: object
    if isinstance(result, BaseModel):
        storable = result.model_dump(mode="json")
    elif isinstance(result, dict):
        storable = result  # pyright: ignore[reportUnknownVariableType]  # Why: callers pass object-typed actor return values; isinstance narrows to dict[Unknown, Unknown]. At runtime the actor contract guarantees dict[str, object]; orjson rejects non-str keys.
    else:
        return None
    data = _json_dumps(storable)
    if len(data) > max_bytes:
        raise ResultTooLarge(f"result size {len(data)} bytes exceeds {max_bytes} byte cap")
    return data
