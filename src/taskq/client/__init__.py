"""TaskQ client, the public surface for enqueuing, querying, and
cancelling jobs, plus actor management (listing, capacity tuning,
deregistration).

Re-exports :class:`JobsClient`, :class:`ActorsClient`, :class:`JobHandle`,
:class:`NotFinished`, :class:`TaskQ`, :class:`JobEvent`, the
:class:`TaskQClient` structural type, :func:`parent_tags` parent-context
context manager, and :func:`worst_case_client_close_timeout` for sizing a
host's lifespan around ``TaskQ.close()``.
Import from ``taskq.client`` (or from ``taskq``, which re-exports the client
and type names; the close-bound helper is not on the top-level package).
"""

from taskq._close import worst_case_client_close_timeout
from taskq.client._actors import ActorsClient
from taskq.client._enqueuer import SubJobEnqueuer, parent_tags
from taskq.client._handle import JobHandle, NotFinished
from taskq.client._jobs import JobsClient
from taskq.client._protocol import TaskQClient
from taskq.client._taskq import JobEvent, TaskQ
from taskq.types import (
    BackpressureSnapshot,
    BulkCancelResult,
    CancelResult,
    QueueBackpressure,
)

__all__ = [
    "ActorsClient",
    "BackpressureSnapshot",
    "BulkCancelResult",
    "CancelResult",
    "JobEvent",
    "JobHandle",
    "JobsClient",
    "NotFinished",
    "QueueBackpressure",
    "SubJobEnqueuer",
    "TaskQ",
    "TaskQClient",
    "parent_tags",
    "worst_case_client_close_timeout",
]
