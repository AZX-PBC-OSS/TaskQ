"""Shared fixtures for the actor-default resolution tests.

Every enqueue arm resolves an actor's priority and tags from the capacity
snapshot, and the tests that prove it need the same two things: a client built
through the real ``TASKQ_ACTOR_DEFAULTS`` settings path, and a backend that can
report how many folded ``actor_config`` reads the snapshot performed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from taskq.backend._protocol import ActorSnapshot
from taskq.client._jobs import JobsClient
from taskq.settings import TaskQSettings
from taskq.testing.in_memory import InMemoryBackend

if TYPE_CHECKING:
    from taskq.backend.clock import Clock


def stored_defaults_settings() -> TaskQSettings:
    """The shipped ``TASKQ_ACTOR_DEFAULTS=stored`` mode, loaded as an operator would.

    Loaded through the real settings model so the tests exercise the same
    wiring ``TaskQ(settings={...})``, ``TaskQ(settings=loaded_settings)``, and
    the environment use.
    """
    return TaskQSettings.load_from_dict({"TASKQ_ACTOR_DEFAULTS": "stored"})


def stored_defaults_client(backend: InMemoryBackend, clock: Clock) -> JobsClient:
    """A client resolving stored ``actor_config`` defaults over *backend*."""
    return JobsClient(backend=backend, clock=clock, settings=stored_defaults_settings())


class SnapshotCountingBackend(InMemoryBackend):
    """An in-memory backend that counts folded ``actor_config`` reads.

    Counting the reads is how the batch arms' fail-at-the-door contract is
    asserted: invalid input must refuse before the snapshot resolution pays a
    backend read, and the lazy streaming arms spend exactly one read per call.
    """

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock)
        self.snapshot_reads = 0

    async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
        self.snapshot_reads += 1
        return await super().get_actor_snapshots()
