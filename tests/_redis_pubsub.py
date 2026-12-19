"""Deterministic Redis pub/sub subscription helper for live-broker tests.

``redis.asyncio`` ``PubSub.subscribe()`` writes ``SUBSCRIBE`` to the socket
without reading the server reply, so awaiting it returns before Redis has
registered the subscription. Tests that publish or pause on another
connection immediately afterward race the server unless they drain the
``subscribe`` confirmation frame first.
"""

from __future__ import annotations

import asyncio
from typing import Any, Protocol

__all__ = ["await_subscribed"]


class _AsyncPubSub(Protocol):
    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = ...,
        timeout: float = ...,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message signature.
    ) -> dict[str, Any] | None: ...


async def await_subscribed(
    pubsub: _AsyncPubSub,
    *,
    count: int = 1,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: explicit per-call deadline passed into asyncio.timeout() around subscription confirmation.
) -> None:
    """Wait until Redis confirms *count* ``subscribe`` frames on *pubsub*.

    ``redis-py`` sends ``SUBSCRIBE`` without parsing the server reply, so
    callers must drain the ``subscribe`` acknowledgment frame before
    publishing or pausing on another connection.
    """
    if count < 1:
        raise ValueError(f"count must be >= 1, got {count}")
    confirmed = 0
    async with asyncio.timeout(timeout):
        while confirmed < count:
            message = await pubsub.get_message(
                ignore_subscribe_messages=False,
                timeout=1.0,
            )
            if message is not None and message.get("type") == "subscribe":
                confirmed += 1
