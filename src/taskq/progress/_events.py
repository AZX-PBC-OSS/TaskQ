"""ProgressEvent wire-format model for Redis pubsub fanout."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

__all__ = ["ProgressEvent"]


class ProgressEvent(BaseModel):
    """Point-in-time progress snapshot published to Redis for SSE/stream fanout.

    Covers both ``kind="progress"`` (incremental update) and
    ``kind="state_change"`` (terminal or status transition) events.  The
    ``exclude_none=True`` flag on :meth:`model_dump_json` suppresses null
    fields so the JSON payload stays compact on the wire.

    ``parent_id`` and ``root_job_id`` are the publishing job's fan-out
    lineage. ``parent_id`` is ``None`` for standalone and root jobs.
    ``root_job_id`` is also ``None`` for those jobs and for a legacy child
    whose root predates the stamp, so ``exclude_none=True`` keeps a
    standalone event's JSON byte-identical to the schema before the lineage
    existed. A subscriber filters a tree by ``root_job_id``; the immediate
    ``parent_id`` lets it place a descendant without a database read.
    """

    model_config = ConfigDict(frozen=True)

    v: int = 1
    kind: Literal["progress", "state_change"]
    job_id: UUID
    parent_id: UUID | None = None
    root_job_id: UUID | None = None
    actor: str
    ts: datetime
    seq: int
    status: str
    step: int | None = None
    percent: float | None = None
    detail: str | None = None
    data: dict[str, object] | None = None
    terminal: bool = False
