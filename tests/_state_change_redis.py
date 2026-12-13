"""A Redis client double recording every published state-change event.

``_publish_state_change_event`` pipelines its two PUBLISH commands and
swallows any exception, so a stub missing ``pipeline`` would look like a
silent success. This one supplies both surfaces, and keeps every published
``(channel, payload)`` pair so a test can assert exactly which events a
consumer path announced.
"""

from __future__ import annotations

from types import TracebackType
from typing import Self

__all__ = ["RecordingStateChangeRedis"]


class RecordingStateChangeRedis:
    """redis.asyncio.Redis stand-in recording every published event."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    class _Pipe:
        def __init__(self, owner: RecordingStateChangeRedis) -> None:
            self._owner = owner

        async def __aenter__(self) -> Self:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            return None

        def publish(self, channel: str, payload: str) -> None:
            self._owner.published.append((channel, payload))

        async def execute(self) -> list[int]:
            return [1, 1]

    def pipeline(self, transaction: bool = True) -> RecordingStateChangeRedis._Pipe:
        return self._Pipe(self)

    async def publish(self, channel: str, payload: str) -> int:
        self.published.append((channel, payload))
        return 1
