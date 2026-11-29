"""A cancel-path ``JobContext`` with a minimal payload and a null enqueuer.

Three cancel-watch suites (the post-tx contract test and the two
cross-worker abandon/fencing attacks) grew identical copies of
``_StubPayload`` and ``_make_ctx``; this module is their single source.
The context is shaped for the cancel ladder's seams: a real bound logger
(``bind_job_context``) so job-scoped log assertions see the envelope, and
a ``SubJobEnqueuer`` stubbed to ``None`` on every dependency, because the
cancel path must never actually enqueue a sub-job for these scenarios.

It also owns :class:`PollRow`, the poll projection's row fake, generated
from the projection's own column declaration so the double cannot drift
from the statement it stands in for.
"""

from __future__ import annotations

from uuid import UUID

import structlog
from pydantic import BaseModel

from taskq.backend._sql import CANCEL_RECORD_ALIASES
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.obs import bind_job_context

__all__ = ["PollRow", "StubPayload", "make_ctx"]


class PollRow(dict[str, object]):
    """A row as ``POLL_CANCEL_FLAGS_SQL`` / ``READ_CANCEL_RECORD_SQL`` return it.

    The cancel-record columns are generated from the statements' own field
    declaration (``taskq.backend._sql.CANCEL_RECORD_FIELDS``), so a column
    added to the projection is present here without a hand edit — a dict
    subclass, so ``row["id"]``/``row[alias]`` read like asyncpg ``Record``s.
    """

    def __init__(self, *, id: object, cancel_phase: object, **extra: object) -> None:
        super().__init__(
            id=id,
            cancel_phase=cancel_phase,
            **{alias: extra.pop(alias, None) for alias in CANCEL_RECORD_ALIASES},
            **extra,
        )


class StubPayload(BaseModel):
    """Minimal payload for a cancel-path JobContext."""


def make_ctx(
    job_id: UUID,
    worker_id: UUID,
    *,
    attempt: int = 1,
    claim_epoch: int = 0,
) -> JobContext[BaseModel]:
    return JobContext(
        job_id=job_id,
        actor="test_actor",
        queue="default",
        attempt=attempt,
        claim_epoch=claim_epoch,
        worker_id=worker_id,
        payload=StubPayload(),
        jobs=SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=None),
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=job_id,
            actor="test_actor",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
