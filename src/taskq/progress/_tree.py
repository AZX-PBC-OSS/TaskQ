"""Envelope admission rules for a root-tree progress stream.

One root-tree stream reads two Redis channels: the root job's own per-job
channel and the tree channel every descendant publishes to. Both the Python
client transport (:mod:`taskq.client._transport`) and the HTTP SSE bridge
(:mod:`taskq.web.progress`) apply the same three rules to the envelopes those
channels deliver, so they live here once:

- **A cross-root envelope is dropped.** A channel carries one tree, but an
  envelope whose job id is neither the root's nor marked with the root as its
  ancestor belongs to another tree (a forged or stale lineage marker) and must
  never be delivered or tracked.
- **``(seq, status)`` duplicates are dropped per job.** ``seq`` is the job's
  total event order, so a lower ``seq`` is stale and an equal ``seq`` with the
  same status is a repeat. An equal ``seq`` with a *changed* status is a real
  transition (a terminal write that did not advance the counter) and is
  delivered.
- **A tree wider than :data:`MAX_TRACKED_TREE_JOBS` fails closed.** The
  per-job dedup state is the stream's bounded memory; past the bound the stream
  raises :class:`~taskq.exceptions.ProgressTreeTooLargeError` instead of
  evicting an earlier job id, because eviction would re-deliver that job's
  later events as new and defeat the dedup bound.
"""

from enum import StrEnum
from typing import Final
from uuid import UUID

from taskq._ids import canonical_job_id
from taskq.exceptions import ProgressTreeTooLargeError

__all__ = [
    "MAX_DRAINED_TREE_FRAMES",
    "MAX_TRACKED_TREE_JOBS",
    "RootTreeTracker",
    "TreeEnvelopeVerdict",
]

MAX_TRACKED_TREE_JOBS: Final[int] = 4096
"""Distinct jobs one root-tree stream tracks before it fails closed.

Four thousand entries of ``(job id text, (int, str))`` is a bounded, small
amount of dedup state (well under a few megabytes), wide enough for real
fan-out - a root that enqueues a couple of thousand sub-jobs - and small
enough that a runaway tree cannot grow a single stream's memory without bound.
It is a cap on tracked *jobs*, not on events: one job's events cost nothing
more however many arrive.
"""

MAX_DRAINED_TREE_FRAMES: Final[int] = MAX_TRACKED_TREE_JOBS
"""Maximum buffered pub/sub frames drained non-blockingly before tree closure.

When PostgreSQL proves a root tree at rest, descendant frames committed right
before that check (or between subscribe and the opening read) can still sit in
the pub/sub buffer behind the root's frame. Both pumps drain ready frames
without waiting for a future publish, capped here so a continuously speaking
channel can never starve stream closure.
"""


class TreeEnvelopeVerdict(StrEnum):
    """What a root-tree stream should do with one envelope."""

    DELIVER = "deliver"
    """The envelope is the tree's and is newer than the job's last delivered event."""
    DUPLICATE = "duplicate"
    """The envelope repeats (or predates) a state already delivered for that job."""
    NOT_IN_TREE = "not_in_tree"
    """The envelope belongs to another tree and must be dropped, not tracked."""


class RootTreeTracker:
    """Admission state for one root-tree stream's envelopes.

    One instance per stream. :meth:`admit` is the only way to record state, so
    every stream that uses it applies the same cross-root, dedup and bound
    rules; nothing else reads or writes ``(last_seq, last_status)``.

    Ids are compared as their canonical text form, which is exactly what
    :class:`~taskq.progress.ProgressEvent` publishes on the wire, so a
    :class:`~uuid.UUID` and the lowercase hyphenated string a raw JSON envelope
    carries name the same job. A marker in another UUID rendering is not
    treated as lineage, on either the client or the SSE path.
    """

    __slots__ = ("_root_job_id", "_root_text", "_seen_state")

    def __init__(self, root_job_id: UUID) -> None:
        canonical_root = (
            UUID(bytes=root_job_id.bytes) if type(root_job_id) is not UUID else root_job_id
        )
        self._root_job_id = canonical_root
        self._root_text = str(canonical_root)
        self._seen_state: dict[str, tuple[int, str]] = {}

    def admit(
        self,
        *,
        job_id: UUID | str,
        root_job_id: UUID | str | None,
        seq: int,
        status: str,
    ) -> TreeEnvelopeVerdict:
        """Record one envelope and answer what the stream should do with it.

        *root_job_id* is the envelope's own lineage marker (``None`` when the
        publisher carried none), never the stream's root: the stream's root is
        this tracker's. String ids must be canonical lowercase 36-character
        RFC 4122 UUIDs; any other rendering is refused as ``NOT_IN_TREE``.
        Raises :class:`~taskq.exceptions.ProgressTreeTooLargeError` when the
        envelope introduces a job past :data:`MAX_TRACKED_TREE_JOBS`.
        """
        if isinstance(job_id, str):
            if canonical_job_id(job_id) is None:
                return TreeEnvelopeVerdict.NOT_IN_TREE
            job = job_id
        else:
            job = str(job_id)

        if isinstance(root_job_id, str):
            root_text = root_job_id if canonical_job_id(root_job_id) is not None else None
        elif root_job_id is not None:
            root_text = str(root_job_id)
        else:
            root_text = None

        if job != self._root_text and root_text != self._root_text:
            return TreeEnvelopeVerdict.NOT_IN_TREE
        previous = self._seen_state.get(job)
        if previous is not None:
            last_seq, last_status = previous
            if seq < last_seq or (seq == last_seq and status == last_status):
                return TreeEnvelopeVerdict.DUPLICATE
        elif len(self._seen_state) >= MAX_TRACKED_TREE_JOBS:
            raise ProgressTreeTooLargeError(
                self._root_job_id, limit=MAX_TRACKED_TREE_JOBS, tracked=len(self._seen_state)
            )
        self._seen_state[job] = (seq, status)
        return TreeEnvelopeVerdict.DELIVER
